// Scheduler plugin oracle: run the real in-tree scheduler plugins
// (pkg/scheduler/framework/plugins/...) over controlled node and pod state and
// record, per node, what each extension point answers: PreFilter result, Filter
// status (code + reasons), PreScore status, raw Score and NormalizeScore
// output. Plugins are driven the way runtime.RunFilterPlugins / RunScorePlugins
// drive them (a PreFilter or PreScore Skip skips the coupled Filter / Score).
// Feature gates are the release-1.35 defaults.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"sort"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	v1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/informers"
	coreinformers "k8s.io/client-go/informers/core/v1"
	clientset "k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/fake"
	toolscache "k8s.io/client-go/tools/cache"
	"k8s.io/klog/v2"
	utilfeature "k8s.io/apiserver/pkg/util/feature"
	fwk "k8s.io/kube-scheduler/framework"
	"k8s.io/kubernetes/pkg/scheduler/apis/config"
	"k8s.io/kubernetes/pkg/scheduler/backend/cache"
	"k8s.io/kubernetes/pkg/scheduler/framework"
	"k8s.io/kubernetes/pkg/scheduler/framework/plugins/imagelocality"
	"k8s.io/kubernetes/pkg/scheduler/framework/plugins/interpodaffinity"
	"k8s.io/kubernetes/pkg/scheduler/framework/plugins/podtopologyspread"
	"k8s.io/kubernetes/pkg/scheduler/framework/plugins/volumerestrictions"
	"k8s.io/kubernetes/pkg/scheduler/framework/plugins/volumezone"
	plugintesting "k8s.io/kubernetes/pkg/scheduler/framework/plugins/testing"
	schedruntime "k8s.io/kubernetes/pkg/scheduler/framework/runtime"
	schedmetrics "k8s.io/kubernetes/pkg/scheduler/metrics"
	plfeature "k8s.io/kubernetes/pkg/scheduler/framework/plugins/feature"
	"k8s.io/kubernetes/pkg/scheduler/framework/plugins/nodeaffinity"
	"k8s.io/kubernetes/pkg/scheduler/framework/plugins/nodename"
	"k8s.io/kubernetes/pkg/scheduler/framework/plugins/nodeports"
	"k8s.io/kubernetes/pkg/scheduler/framework/plugins/noderesources"
	"k8s.io/kubernetes/pkg/scheduler/framework/plugins/nodeunschedulable"
	"k8s.io/kubernetes/pkg/scheduler/framework/plugins/nodevolumelimits"
	"k8s.io/kubernetes/pkg/scheduler/framework/plugins/volumebinding"
	"k8s.io/kubernetes/pkg/scheduler/framework/plugins/tainttoleration"
)

// recordingInformer keeps the HasSynced of every handler added to it.
type recordingInformer struct {
	toolscache.SharedIndexInformer
	synced *[]toolscache.InformerSynced
}

func (r recordingInformer) AddEventHandler(h toolscache.ResourceEventHandler) (toolscache.ResourceEventHandlerRegistration, error) {
	reg, err := r.SharedIndexInformer.AddEventHandler(h)
	if err == nil {
		*r.synced = append(*r.synced, reg.HasSynced)
	}
	return reg, err
}

type Case struct {
	ID     string          `json:"id"`
	Plugin string          `json:"plugin"`
	Pod    json.RawMessage `json:"pod"`
	Nodes  []v1.Node       `json:"nodes"`
	Pods   []v1.Pod        `json:"pods"`
	Args   json.RawMessage `json:"args"`
	// Namespaces known to the informer factory (InterPodAffinity's
	// namespaceSelector resolution).
	Namespaces []v1.Namespace `json:"namespaces"`
	// Objects the informer factory holds for PodTopologySpread's default
	// selector (helper.DefaultSelector): Services, ReplicationControllers,
	// ReplicaSets and StatefulSets.
	Services               []v1.Service               `json:"services"`
	ReplicationControllers []v1.ReplicationController `json:"replicationControllers"`
	ReplicaSets            []appsv1.ReplicaSet        `json:"replicaSets"`
	StatefulSets           []appsv1.StatefulSet       `json:"statefulSets"`
	// PersistentVolumeClaims in the PVC lister (VolumeRestrictions).
	PVCs []v1.PersistentVolumeClaim `json:"pvcs"`
	// PersistentVolumes and StorageClasses (VolumeZone).
	// Mutate is applied between PreFilter and Filter through the plugin's
	// PreFilterExtensions (preemption's what-if passes): add or remove Pod on
	// the node it is bound to, updating the NodeInfo as well.
	Mutate []Mutation `json:"mutate"`
	PVs            []v1.PersistentVolume   `json:"pvs"`
	StorageClasses []storagev1.StorageClass `json:"storageClasses"`
	// CSINodes, CSIDrivers, CSIStorageCapacities and VolumeAttachments
	// (NodeVolumeLimits, VolumeBinding).
	CSINodes             []storagev1.CSINode             `json:"csiNodes"`
	CSIDrivers           []storagev1.CSIDriver           `json:"csiDrivers"`
	CSIStorageCapacities []storagev1.CSIStorageCapacity `json:"csiStorageCapacities"`
	VolumeAttachments    []storagev1.VolumeAttachment    `json:"volumeAttachments"`
}

type Mutation struct {
	Op  string `json:"op"`
	Pod v1.Pod `json:"pod"`
}

type St struct {
	Code    string   `json:"code"`
	Reasons []string `json:"reasons,omitempty"`
}

type NodeOut struct {
	Name       string `json:"name"`
	Filter     *St    `json:"filter,omitempty"`
	Score      *int64 `json:"score,omitempty"`
	Normalized *int64 `json:"normalized,omitempty"`
}

type Out struct {
	ID            string    `json:"id"`
	PreFilter     *St       `json:"preFilter,omitempty"`
	PreFilterNode []string  `json:"preFilterNodes,omitempty"`
	PreFilterAll  bool      `json:"preFilterAllNodes,omitempty"`
	Mutations     []*St     `json:"mutations,omitempty"`
	PreScore      *St       `json:"preScore,omitempty"`
	NormalizeSt   *St       `json:"normalizeStatus,omitempty"`
	Nodes         []NodeOut `json:"nodes"`
	Error         string    `json:"error,omitempty"`
}

func st(s *fwk.Status) *St {
	r := &St{Code: s.Code().String()}
	if s != nil {
		r.Reasons = s.Reasons()
	}
	return r
}

func newPlugin(c Case, fts plfeature.Features) (fwk.Plugin, error) {
	ctx := context.Background()
	var args runtime.Object
	switch c.Plugin {
	case "NodeUnschedulable":
		return nodeunschedulable.New(ctx, nil, nil, fts)
	case "NodeName":
		return nodename.New(ctx, nil, nil, fts)
	case "TaintToleration":
		return tainttoleration.New(ctx, nil, nil, fts)
	case "NodePorts":
		return nodeports.New(ctx, nil, nil, fts)
	case "NodeAffinity":
		a := &config.NodeAffinityArgs{}
		if len(c.Args) > 0 {
			var in struct {
				AddedAffinity *v1.NodeAffinity `json:"addedAffinity"`
			}
			if err := json.Unmarshal(c.Args, &in); err != nil {
				return nil, err
			}
			a.AddedAffinity = in.AddedAffinity
		}
		args = a
		return nodeaffinity.New(ctx, args, nil, fts)
	case "NodeResourcesFit":
		var in struct {
			Strategy string `json:"strategy"`
		}
		if len(c.Args) > 0 {
			if err := json.Unmarshal(c.Args, &in); err != nil {
				return nil, err
			}
		}
		if in.Strategy == "" {
			in.Strategy = string(config.LeastAllocated)
		}
		a := &config.NodeResourcesFitArgs{ScoringStrategy: &config.ScoringStrategy{
			Type:      config.ScoringStrategyType(in.Strategy),
			Resources: []config.ResourceSpec{{Name: "cpu", Weight: 1}, {Name: "memory", Weight: 1}},
		}}
		return noderesources.NewFit(ctx, a, nil, fts)
	case "NodeResourcesBalancedAllocation":
		a := &config.NodeResourcesBalancedAllocationArgs{Resources: []config.ResourceSpec{{Name: "cpu", Weight: 1}, {Name: "memory", Weight: 1}}}
		return noderesources.NewBalancedAllocation(ctx, a, nil, fts)
	}
	return nil, fmt.Errorf("unknown plugin %s", c.Plugin)
}

// newHandlePlugin builds the plugins that need a framework handle (a snapshot
// shared lister and an informer factory), the way plugintesting does.
func newHandlePlugin(c Case, fts plfeature.Features, snapshot *cache.Snapshot) (fwk.Plugin, bool, error) {
	ctx := context.Background()
	t := &testing.T{}
	var objs []runtime.Object
	for i := range c.Namespaces {
		objs = append(objs, &c.Namespaces[i])
	}
	for i := range c.Services {
		objs = append(objs, &c.Services[i])
	}
	for i := range c.ReplicationControllers {
		objs = append(objs, &c.ReplicationControllers[i])
	}
	for i := range c.ReplicaSets {
		objs = append(objs, &c.ReplicaSets[i])
	}
	for i := range c.StatefulSets {
		objs = append(objs, &c.StatefulSets[i])
	}
	for i := range c.PVCs {
		objs = append(objs, &c.PVCs[i])
	}
	for i := range c.PVs {
		objs = append(objs, &c.PVs[i])
	}
	for i := range c.StorageClasses {
		objs = append(objs, &c.StorageClasses[i])
	}
	for i := range c.CSINodes {
		objs = append(objs, &c.CSINodes[i])
	}
	for i := range c.CSIDrivers {
		objs = append(objs, &c.CSIDrivers[i])
	}
	for i := range c.CSIStorageCapacities {
		objs = append(objs, &c.CSIStorageCapacities[i])
	}
	for i := range c.VolumeAttachments {
		objs = append(objs, &c.VolumeAttachments[i])
	}
	switch c.Plugin {
	case "NodeVolumeLimits", "VolumeBinding":
		// Not plugintesting.SetupPluginWithInformers: CSILimits also needs
		// the framework's CSIManager and VolumeBinding its clientset.
		client := fake.NewClientset(objs...)
		factory := informers.NewSharedInformerFactory(client, 0)
		// VolumeBinding's PV/PVC assume caches fill from event handlers, which
		// factory.WaitForCacheSync does not wait for: record every handler
		// registration so that each one can be waited for below.
		var handlersSynced []toolscache.InformerSynced
		record := func(obj runtime.Object, newInformer func(clientset.Interface, time.Duration, toolscache.Indexers) toolscache.SharedIndexInformer) {
			factory.InformerFor(obj, func(c clientset.Interface, resync time.Duration) toolscache.SharedIndexInformer {
				indexers := toolscache.Indexers{toolscache.NamespaceIndex: toolscache.MetaNamespaceIndexFunc}
				return recordingInformer{newInformer(c, resync, indexers), &handlersSynced}
			})
		}
		record(&v1.PersistentVolume{}, coreinformers.NewPersistentVolumeInformer)
		record(&v1.PersistentVolumeClaim{}, func(c clientset.Interface, resync time.Duration, indexers toolscache.Indexers) toolscache.SharedIndexInformer {
			return coreinformers.NewPersistentVolumeClaimInformer(c, metav1.NamespaceAll, resync, indexers)
		})
		fh, err := schedruntime.NewFramework(ctx, nil, nil,
			schedruntime.WithSnapshotSharedLister(snapshot),
			schedruntime.WithClientSet(client),
			schedruntime.WithInformerFactory(factory),
			schedruntime.WithSharedCSIManager(nodevolumelimits.NewCSIManager(factory.Storage().V1().CSINodes().Lister())))
		if err != nil {
			return nil, true, err
		}
		var pl fwk.Plugin
		if c.Plugin == "VolumeBinding" {
			pl, err = schedruntime.FactoryAdapter(fts, volumebinding.New)(ctx, &config.VolumeBindingArgs{BindTimeoutSeconds: 600}, fh)
		} else {
			pl, err = schedruntime.FactoryAdapter(fts, nodevolumelimits.NewCSI)(ctx, nil, fh)
		}
		if err != nil {
			return nil, true, err
		}
		factory.Start(ctx.Done())
		factory.WaitForCacheSync(ctx.Done())
		if !toolscache.WaitForCacheSync(ctx.Done(), handlersSynced...) {
			return nil, true, fmt.Errorf("event handlers did not sync")
		}
		return pl, true, nil
	case "ImageLocality":
		return plugintesting.SetupPluginWithInformers(ctx, t, func(ctx context.Context, a runtime.Object, h fwk.Handle) (fwk.Plugin, error) {
			return imagelocality.New(ctx, a, h)
		}, nil, snapshot, objs), true, nil
	case "InterPodAffinity":
		a := &config.InterPodAffinityArgs{HardPodAffinityWeight: 1}
		if len(c.Args) > 0 {
			var in struct {
				Hard    *int32 `json:"hardPodAffinityWeight"`
				Ignore  bool   `json:"ignorePreferredTermsOfExistingPods"`
			}
			if err := json.Unmarshal(c.Args, &in); err != nil {
				return nil, true, err
			}
			if in.Hard != nil {
				a.HardPodAffinityWeight = *in.Hard
			}
			a.IgnorePreferredTermsOfExistingPods = in.Ignore
		}
		return plugintesting.SetupPluginWithInformers(ctx, t, schedruntime.FactoryAdapter(fts, interpodaffinity.New), a, snapshot, objs), true, nil
	case "VolumeRestrictions":
		return plugintesting.SetupPluginWithInformers(ctx, t, schedruntime.FactoryAdapter(fts, volumerestrictions.New), nil, snapshot, objs), true, nil
	case "VolumeZone":
		return plugintesting.SetupPluginWithInformers(ctx, t, schedruntime.FactoryAdapter(fts, volumezone.New), nil, snapshot, objs), true, nil
	case "PodTopologySpread":
		a := &config.PodTopologySpreadArgs{DefaultingType: config.ListDefaulting}
		if len(c.Args) > 0 {
			var in struct {
				Defaulting  string                    `json:"defaultingType"`
				Constraints []v1.TopologySpreadConstraint `json:"defaultConstraints"`
			}
			if err := json.Unmarshal(c.Args, &in); err != nil {
				return nil, true, err
			}
			if in.Defaulting != "" {
				a.DefaultingType = config.PodTopologySpreadConstraintsDefaulting(in.Defaulting)
			}
			a.DefaultConstraints = in.Constraints
		}
		return plugintesting.SetupPluginWithInformers(ctx, t, schedruntime.FactoryAdapter(fts, podtopologyspread.New), a, snapshot, objs), true, nil
	}
	return nil, false, nil
}

func run(c Case, fts plfeature.Features) Out {
	o := Out{ID: c.ID, Nodes: []NodeOut{}}
	var pod v1.Pod
	if err := json.Unmarshal(c.Pod, &pod); err != nil {
		o.Error = "pod: " + err.Error()
		return o
	}
	var pl fwk.Plugin
	var infos []fwk.NodeInfo
	var podPtrs []*v1.Pod
	for i := range c.Pods {
		podPtrs = append(podPtrs, &c.Pods[i])
	}
	var nodePtrs []*v1.Node
	for i := range c.Nodes {
		nodePtrs = append(nodePtrs, &c.Nodes[i])
	}
	snapshot := cache.NewSnapshot(podPtrs, nodePtrs)
	hp, isHandle, herr := newHandlePlugin(c, fts, snapshot)
	if herr != nil {
		o.Error = "new: " + herr.Error()
		return o
	}
	if isHandle {
		pl = hp
		all, err := snapshot.NodeInfos().List()
		if err != nil {
			o.Error = "snapshot: " + err.Error()
			return o
		}
		// Report in the case's node order.
		byName := map[string]fwk.NodeInfo{}
		for _, ni := range all {
			if ni.Node() == nil {
				continue
			}
			byName[ni.Node().Name] = ni
		}
		for i := range c.Nodes {
			infos = append(infos, byName[c.Nodes[i].Name])
		}
	} else {
		var err error
		pl, err = newPlugin(c, fts)
		if err != nil {
			o.Error = "new: " + err.Error()
			return o
		}
	}
	for i := range c.Nodes {
		if isHandle {
			break
		}
		var on []*v1.Pod
		for j := range c.Pods {
			if c.Pods[j].Spec.NodeName == c.Nodes[i].Name {
				on = append(on, &c.Pods[j])
			}
		}
		ni := framework.NewNodeInfo(on...)
		ni.SetNode(&c.Nodes[i])
		infos = append(infos, ni)
	}
	ctx := context.Background()
	state := framework.NewCycleState()
	skipFilter, skipScore := false, false
	if p, ok := pl.(fwk.PreFilterPlugin); ok {
		res, s := p.PreFilter(ctx, state, &pod, infos)
		o.PreFilter = st(s)
		if s.IsSkip() {
			skipFilter = true
		} else {
			o.PreFilterAll = res.AllNodes()
			if !res.AllNodes() {
				o.PreFilterNode = res.NodeNames.UnsortedList()
				sort.Strings(o.PreFilterNode)
			}
		}
		if !s.IsSuccess() && !s.IsSkip() {
			skipFilter = true
		}
	}
	if len(c.Mutate) > 0 && !skipFilter {
		p, _ := pl.(fwk.PreFilterPlugin)
		var ext fwk.PreFilterExtensions
		if p != nil {
			ext = p.PreFilterExtensions()
		}
		for i := range c.Mutate {
			m := &c.Mutate[i]
			var target fwk.NodeInfo
			for _, ni := range infos {
				if ni.Node().Name == m.Pod.Spec.NodeName {
					target = ni
				}
			}
			if target == nil || ext == nil {
				o.Mutations = append(o.Mutations, nil)
				continue
			}
			pi, _ := framework.NewPodInfo(&m.Pod)
			var s *fwk.Status
			if m.Op == "remove" {
				if err := target.RemovePod(klog.Background(), &m.Pod); err != nil {
					o.Error = "remove: " + err.Error()
					return o
				}
				s = ext.RemovePod(ctx, state, &pod, pi, target)
			} else {
				target.AddPodInfo(pi)
				s = ext.AddPod(ctx, state, &pod, pi, target)
			}
			o.Mutations = append(o.Mutations, st(s))
		}
	}
	nodeOut := make([]NodeOut, len(infos))
	for i, ni := range infos {
		nodeOut[i].Name = ni.Node().Name
		if f, ok := pl.(fwk.FilterPlugin); ok && !skipFilter {
			nodeOut[i].Filter = st(f.Filter(ctx, state, &pod, ni))
		}
	}
	if p, ok := pl.(fwk.PreScorePlugin); ok {
		s := p.PreScore(ctx, state, &pod, infos)
		o.PreScore = st(s)
		if s.IsSkip() || !s.IsSuccess() {
			skipScore = true
		}
	}
	if sp, ok := pl.(fwk.ScorePlugin); ok && !skipScore {
		var list fwk.NodeScoreList
		for i, ni := range infos {
			sc, s := sp.Score(ctx, state, &pod, ni)
			if !s.IsSuccess() {
				o.Error = "score: " + s.Message()
				return o
			}
			v := sc
			nodeOut[i].Score = &v
			list = append(list, fwk.NodeScore{Name: ni.Node().Name, Score: sc})
		}
		if ext := sp.ScoreExtensions(); ext != nil {
			s := ext.NormalizeScore(ctx, state, &pod, list)
			o.NormalizeSt = st(s)
			for i := range list {
				v := list[i].Score
				nodeOut[i].Normalized = &v
			}
		}
	}
	o.Nodes = nodeOut
	return o
}

func main() {
	schedmetrics.Register()
	b, err := os.ReadFile(os.Args[1])
	if err != nil {
		panic(err)
	}
	var cases []Case
	if err := json.Unmarshal(b, &cases); err != nil {
		panic(err)
	}
	fts := plfeature.NewSchedulerFeaturesFromGates(utilfeature.DefaultFeatureGate)
	out := make([]Out, 0, len(cases))
	for _, c := range cases {
		out = append(out, run(c, fts))
	}
	e := json.NewEncoder(os.Stdout)
	e.SetIndent("", " ")
	if err := e.Encode(out); err != nil {
		panic(err)
	}
}
