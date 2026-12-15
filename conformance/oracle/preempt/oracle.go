// Preemption oracle: run the real DefaultPreemption plugin's dry run
// (Evaluator.DryRunPreemption -> SelectVictimsOnNode on every node) and
// Evaluator.SelectCandidate (pickOneNodeForPreemption) over controlled node,
// pod and PodDisruptionBudget state, with NodeResourcesFit and NodePorts as
// the Filter plugins. Per node: the victims in order, the PDB-violation count
// or the failing status; plus the chosen node and PodEligibleToPreemptOthers.
// Cases must not tie through every score function (upstream then picks by Go
// map order).
package main

import (
	"context"
	"encoding/json"
	"os"

	v1 "k8s.io/api/core/v1"
	policy "k8s.io/api/policy/v1"
	"k8s.io/client-go/informers"
	clientsetfake "k8s.io/client-go/kubernetes/fake"
	"k8s.io/klog/v2"
	fwk "k8s.io/kube-scheduler/framework"
	kubeschedulerconfigv1 "k8s.io/kube-scheduler/config/v1"
	configv1 "k8s.io/kubernetes/pkg/scheduler/apis/config/v1"
	"k8s.io/kubernetes/pkg/scheduler/apis/config"
	internalcache "k8s.io/kubernetes/pkg/scheduler/backend/cache"
	internalqueue "k8s.io/kubernetes/pkg/scheduler/backend/queue"
	"k8s.io/kubernetes/pkg/scheduler/framework"
	"k8s.io/kubernetes/pkg/scheduler/framework/plugins/defaultbinder"
	"k8s.io/kubernetes/pkg/scheduler/framework/plugins/defaultpreemption"
	"k8s.io/kubernetes/pkg/scheduler/framework/plugins/feature"
	"k8s.io/kubernetes/pkg/scheduler/framework/plugins/nodeports"
	"k8s.io/kubernetes/pkg/scheduler/framework/plugins/noderesources"
	"k8s.io/kubernetes/pkg/scheduler/framework/plugins/queuesort"
	frameworkruntime "k8s.io/kubernetes/pkg/scheduler/framework/runtime"
	schedmetrics "k8s.io/kubernetes/pkg/scheduler/metrics"
	tf "k8s.io/kubernetes/pkg/scheduler/testing/framework"
)

type Case struct {
	ID    string                       `json:"id"`
	Pod   v1.Pod                       `json:"pod"`
	Nodes []v1.Node                    `json:"nodes"`
	Pods  []v1.Pod                     `json:"pods"`
	PDBs  []policy.PodDisruptionBudget `json:"pdbs"`
	// NominatedNodeStatus is the Filter code of the pod's nominated node
	// (PodEligibleToPreemptOthers' argument).
	NominatedCode string `json:"nominatedCode"`
}

type St struct {
	Code    string   `json:"code"`
	Reasons []string `json:"reasons,omitempty"`
}

type NodeOut struct {
	Name       string   `json:"name"`
	Victims    []string `json:"victims,omitempty"`
	NumPDB     int64    `json:"numPDBViolations,omitempty"`
	Status     *St      `json:"status,omitempty"`
	Candidate  bool     `json:"candidate"`
}

type Out struct {
	ID          string    `json:"id"`
	Nodes       []NodeOut `json:"nodes"`
	Selected    string    `json:"selected,omitempty"`
	Eligible    bool      `json:"eligible"`
	EligibleWhy string    `json:"eligibleReason,omitempty"`
	Error       string    `json:"error,omitempty"`
}

func run(c Case) Out {
	o := Out{ID: c.ID, Nodes: []NodeOut{}}
	var podPtrs []*v1.Pod
	for i := range c.Pods {
		podPtrs = append(podPtrs, &c.Pods[i])
	}
	var nodes []*v1.Node
	for i := range c.Nodes {
		nodes = append(nodes, &c.Nodes[i])
	}
	var pdbs []*policy.PodDisruptionBudget
	for i := range c.PDBs {
		pdbs = append(pdbs, &c.PDBs[i])
	}
	cs := clientsetfake.NewClientset(&c.Pod)
	informerFactory := informers.NewSharedInformerFactory(cs, 0)
	snapshot := internalcache.NewSnapshot(podPtrs, nodes)
	logger := klog.Background()
	ctx, cancel := context.WithCancel(klog.NewContext(context.Background(), logger))
	defer cancel()
	fts := feature.Features{}
	f, err := tf.NewFramework(ctx, []tf.RegisterPluginFunc{
		tf.RegisterPluginAsExtensions(noderesources.Name, frameworkruntime.FactoryAdapter(fts, noderesources.NewFit), "Filter", "PreFilter"),
		tf.RegisterPluginAsExtensions(nodeports.Name, frameworkruntime.FactoryAdapter(fts, nodeports.New), "Filter", "PreFilter"),
		tf.RegisterQueueSortPlugin(queuesort.Name, queuesort.New),
		tf.RegisterBindPlugin(defaultbinder.Name, defaultbinder.New),
	}, "",
		frameworkruntime.WithPodNominator(internalqueue.NewSchedulingQueue(nil, informerFactory)),
		frameworkruntime.WithSnapshotSharedLister(snapshot),
		frameworkruntime.WithInformerFactory(informerFactory),
		frameworkruntime.WithLogger(logger),
	)
	if err != nil {
		o.Error = "framework: " + err.Error()
		return o
	}
	infos, err := f.SnapshotSharedLister().NodeInfos().List()
	if err != nil {
		o.Error = "list: " + err.Error()
		return o
	}
	state := framework.NewCycleState()
	if _, s, _ := f.RunPreFilterPlugins(ctx, state, &c.Pod); !s.IsSuccess() {
		o.Error = "prefilter: " + s.Message()
		return o
	}
	v1a := &kubeschedulerconfigv1.DefaultPreemptionArgs{}
	configv1.SetDefaults_DefaultPreemptionArgs(v1a)
	dpa := &config.DefaultPreemptionArgs{}
	if err := configv1.Convert_v1_DefaultPreemptionArgs_To_config_DefaultPreemptionArgs(v1a, dpa, nil); err != nil {
		o.Error = "args: " + err.Error()
		return o
	}
	pl, err := defaultpreemption.New(ctx, dpa, f, fts)
	if err != nil {
		o.Error = "new: " + err.Error()
		return o
	}
	cands, statuses, _ := pl.Evaluator.DryRunPreemption(ctx, state, &c.Pod, infos, pdbs, 0, int32(len(infos)))
	byNode := map[string]NodeOut{}
	for _, cd := range cands {
		n := NodeOut{Name: cd.Name(), Candidate: true, NumPDB: cd.Victims().NumPDBViolations}
		for _, p := range cd.Victims().Pods {
			n.Victims = append(n.Victims, p.Namespace+"/"+p.Name)
		}
		byNode[cd.Name()] = n
	}
	for _, ni := range infos {
		name := ni.Node().Name
		if _, ok := byNode[name]; !ok {
			s := statuses.Get(name)
			byNode[name] = NodeOut{Name: name, Status: &St{Code: s.Code().String(), Reasons: s.Reasons()}}
		}
	}
	for i := range c.Nodes {
		o.Nodes = append(o.Nodes, byNode[c.Nodes[i].Name])
	}
	if sel := pl.Evaluator.SelectCandidate(ctx, cands); sel != nil {
		o.Selected = sel.Name()
	}
	nominated := fwk.NewStatus(fwk.Success)
	switch c.NominatedCode {
	case "UnschedulableAndUnresolvable":
		nominated = fwk.NewStatus(fwk.UnschedulableAndUnresolvable)
	case "Unschedulable":
		nominated = fwk.NewStatus(fwk.Unschedulable)
	}
	o.Eligible, o.EligibleWhy = pl.PodEligibleToPreemptOthers(ctx, &c.Pod, nominated)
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
	out := make([]Out, 0, len(cases))
	for _, c := range cases {
		out = append(out, run(c))
	}
	e := json.NewEncoder(os.Stdout)
	e.SetIndent("", " ")
	if err := e.Encode(out); err != nil {
		panic(err)
	}
}
