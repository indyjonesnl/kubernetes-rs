// Allocation-manager oracle: drives the REAL upstream
// pkg/kubelet/allocation manager, status manager resize conditions and
// pkg/kubelet/events resize messages with the cases in cases.json.
package main

import (
	"encoding/json"
	"fmt"
	"os"
	"sort"
	"strings"
	"time"

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/sets"
	utilfeature "k8s.io/apiserver/pkg/util/feature"
	"k8s.io/client-go/tools/record"
	"k8s.io/component-base/featuregate"
	"k8s.io/kubernetes/pkg/features"
	"k8s.io/kubernetes/pkg/kubelet/allocation"
	"k8s.io/kubernetes/pkg/kubelet/cm"
	"k8s.io/kubernetes/pkg/kubelet/config"
	containertest "k8s.io/kubernetes/pkg/kubelet/container/testing"
	"k8s.io/kubernetes/pkg/kubelet/events"
	"k8s.io/kubernetes/pkg/kubelet/lifecycle"
	kubepod "k8s.io/kubernetes/pkg/kubelet/pod"
	"k8s.io/kubernetes/pkg/kubelet/status"
	statustest "k8s.io/kubernetes/pkg/kubelet/status/testing"
	kubetypes "k8s.io/kubernetes/pkg/kubelet/types"
	kubeletutil "k8s.io/kubernetes/pkg/kubelet/util"
)

type Gates struct {
	IPPVS           bool `json:"ippvs"`
	PLR             bool `json:"plr"`
	ExclusiveCPUs   bool `json:"exclusive_cpus"`
	ExclusiveMemory bool `json:"exclusive_memory"`
}

type PodCase struct {
	Pod          v1.Pod  `json:"pod"`
	Allocated    *v1.Pod `json:"allocated"`
	NoAllocation bool    `json:"no_allocation"`
}

type Case struct {
	ID   string `json:"id"`
	Kind string `json:"kind"`

	// scenario
	Gates              Gates             `json:"gates"`
	Allocatable        map[string]string `json:"allocatable"`
	CPUPolicy          string            `json:"cpu_policy"`
	MemoryPolicy       string            `json:"memory_policy"`
	Swap               map[string]string `json:"swap"`
	CPUAdmitLimitMilli int64             `json:"cpu_admit_limit_milli"`
	Pods               []PodCase         `json:"pods"`
	PendingOrder       []string          `json:"pending_order"`
	Push               []string          `json:"push"`
	Retry              bool              `json:"retry"`

	// lifecycle
	Steps []Step `json:"steps"`

	// conditions
	Ops []Op `json:"ops"`

	// event_msgs
	Pod        *v1.Pod `json:"pod"`
	Generation int64   `json:"generation"`
	Reason     string  `json:"reason"`
	Message    string  `json:"message"`
}

type Step struct {
	Op        string   `json:"op"`
	UID       string   `json:"uid"`
	Ready     bool     `json:"ready"`
	Pod       *v1.Pod  `json:"pod"`
	Active    []string `json:"active"`
	Remaining []string `json:"remaining"`
}

type Op struct {
	Op      string   `json:"op"`
	UID     string   `json:"uid"`
	Reason  string   `json:"reason"`
	Message string   `json:"message"`
	Gen     int64    `json:"gen"`
	Pods    []v1.Pod `json:"pods"`
}

type Cond struct {
	Type               string `json:"type"`
	Status             string `json:"status"`
	Reason             string `json:"reason"`
	Message            string `json:"message"`
	ObservedGeneration int64  `json:"observed_generation"`
}

type Res struct {
	Requests map[string]string `json:"requests"`
	Limits   map[string]string `json:"limits"`
}

type Summary struct {
	Containers map[string]Res `json:"containers"`
	PodLevel   *Res           `json:"pod_level"`
}

func rl(l v1.ResourceList) map[string]string {
	out := map[string]string{}
	for k, v := range l {
		out[string(k)] = v.String()
	}
	return out
}

func res(r v1.ResourceRequirements) Res {
	return Res{Requests: rl(r.Requests), Limits: rl(r.Limits)}
}

func summarize(p *v1.Pod) Summary {
	s := Summary{Containers: map[string]Res{}}
	for _, c := range p.Spec.Containers {
		s.Containers[c.Name] = res(c.Resources)
	}
	for _, c := range p.Spec.InitContainers {
		s.Containers[c.Name] = res(c.Resources)
	}
	if p.Spec.Resources != nil {
		r := res(*p.Spec.Resources)
		s.PodLevel = &r
	}
	return s
}

func conds(cs []*v1.PodCondition) []Cond {
	out := []Cond{}
	for _, c := range cs {
		out = append(out, Cond{string(c.Type), string(c.Status), c.Reason, c.Message, c.ObservedGeneration})
	}
	return out
}

func setGates(g Gates) {
	m := map[string]bool{
		string(features.InPlacePodVerticalScaling):                true, // GA in 1.35: locked on, cannot be disabled
		string(features.NodeDeclaredFeatures):                     true,
		string(features.PodLevelResources):                        g.PLR,
		string(features.InPlacePodLevelResourcesVerticalScaling):  g.PLR,
		string(features.InPlacePodVerticalScalingExclusiveCPUs):   g.ExclusiveCPUs,
		string(features.InPlacePodVerticalScalingExclusiveMemory): g.ExclusiveMemory,
	}
	if err := utilfeature.DefaultFeatureGate.(featuregate.MutableFeatureGate).SetFromMap(m); err != nil {
		panic(err)
	}
}

type cpuLimitHandler struct{ limit int64 }

func (h cpuLimitHandler) Admit(a *lifecycle.PodAdmitAttributes) lifecycle.PodAdmitResult {
	total := int64(0)
	for _, p := range append([]*v1.Pod{a.Pod}, a.OtherPods...) {
		for _, c := range p.Spec.Containers {
			total += c.Resources.Requests.Cpu().MilliValue()
		}
	}
	if total > h.limit {
		return lifecycle.PodAdmitResult{Admit: false, Reason: "OutOfcpu", Message: fmt.Sprintf("total cpu %d > %d", total, h.limit)}
	}
	return lifecycle.PodAdmitResult{Admit: true}
}

func newStatus() status.Manager {
	return status.NewManager(nil, kubepod.NewBasicPodManager(), &statustest.FakePodDeletionSafetyProvider{}, kubeletutil.NewPodStartupLatencyTracker())
}

func runScenario(c Case) map[string]any {
	setGates(c.Gates)
	sm := newStatus()
	byUID := map[types.UID]*v1.Pod{}
	var active []*v1.Pod
	for i := range c.Pods {
		p := c.Pods[i].Pod.DeepCopy()
		byUID[p.UID] = p
		active = append(active, p)
	}
	var triggers []string
	alloc := v1.ResourceList{}
	for k, v := range c.Allocatable {
		alloc[v1.ResourceName(k)] = resource.MustParse(v)
	}
	rec := record.NewFakeRecorder(1000)
	nc := cm.NodeConfig{}
	nc.CPUManagerPolicy = c.CPUPolicy
	nc.MemoryManagerPolicy = c.MemoryPolicy
	mgr := allocation.NewInMemoryManager(nc, alloc, sm,
		func(p *v1.Pod) { triggers = append(triggers, string(p.UID)) },
		func() []*v1.Pod { return active },
		func(uid types.UID) (*v1.Pod, bool) { p, ok := byUID[uid]; return p, ok },
		config.NewSourcesReady(func(_ sets.Set[string]) bool { return true }),
		rec)
	swap := map[string]kubetypes.SwapBehavior{}
	for k, v := range c.Swap {
		swap[k] = kubetypes.SwapBehavior(v)
	}
	mgr.SetContainerRuntime(&containertest.FakeRuntime{SwapBehavior: swap})
	if c.CPUAdmitLimitMilli > 0 {
		mgr.AddPodAdmitHandlers(lifecycle.PodAdmitHandlers{cpuLimitHandler{c.CPUAdmitLimitMilli}})
	}
	for _, pc := range c.Pods {
		if pc.NoAllocation {
			continue
		}
		a := &pc.Pod
		if pc.Allocated != nil {
			a = pc.Allocated
		}
		if err := mgr.SetAllocatedResources(a); err != nil {
			panic(err)
		}
	}
	before := map[string]any{}
	for _, p := range active {
		out, updated := mgr.UpdatePodFromAllocation(p)
		before[string(p.UID)] = map[string]any{"updated": updated, "resources": summarize(out)}
	}
	for _, uid := range c.PendingOrder {
		p := byUID[types.UID(uid)]
		sm.SetPodResizePendingCondition(p.UID, v1.PodReasonDeferred, "pending", p.Generation)
		time.Sleep(3 * time.Millisecond)
	}
	for _, uid := range c.Push {
		mgr.PushPendingResize(types.UID(uid))
	}
	hasPendingBefore := mgr.HasPendingResizes()
	if c.Retry {
		mgr.RetryPendingResizes(allocation.TriggerReasonPodUpdated)
	}
	evs := []map[string]string{}
	for done := false; !done; {
		select {
		case e := <-rec.Events:
			parts := strings.SplitN(e, " ", 3)
			evs = append(evs, map[string]string{"type": parts[0], "reason": parts[1], "message": parts[2]})
		default:
			done = true
		}
	}
	after := map[string]any{}
	for _, p := range active {
		ac := map[string]Res{}
		for _, ctr := range append(append([]v1.Container{}, p.Spec.Containers...), p.Spec.InitContainers...) {
			if r, ok := mgr.GetContainerResourceAllocation(p.UID, ctr.Name); ok {
				ac[ctr.Name] = res(r)
			}
		}
		var pl *Res
		plFound := false
		if r, ok := mgr.GetPodLevelResourceAllocation(p.UID); ok {
			plFound = true
			if r != nil {
				x := res(*r)
				pl = &x
			}
		}
		after[string(p.UID)] = map[string]any{
			"conditions":      conds(sm.GetPodResizeConditions(p.UID)),
			"allocated":       ac,
			"pod_level":       pl,
			"pod_level_found": plFound,
			"deferred":        sm.IsPodResizeDeferred(p.UID),
			"infeasible":      sm.IsPodResizeInfeasible(p.UID),
		}
	}
	if triggers == nil {
		triggers = []string{}
	}
	return map[string]any{
		"before": before, "has_pending_after_push": hasPendingBefore,
		"triggers": triggers, "events": evs, "after": after,
		"has_pending_after": mgr.HasPendingResizes(),
	}
}

// runLifecycle drives one manager through a sequence of steps, snapshotting
// after each: RetryPendingResizes gating on source readiness, retention of
// deferred resizes, removal of infeasible/vanished pods from the queue,
// AddPod admission, RemovePod/RemoveOrphanedPods.
func runLifecycle(c Case) map[string]any {
	setGates(c.Gates)
	sm := newStatus()
	byUID := map[types.UID]*v1.Pod{}
	known := map[string]*v1.Pod{} // every pod ever seen, latest spec
	var active []*v1.Pod
	setWorld := func(p *v1.Pod) {
		byUID[p.UID] = p
		known[string(p.UID)] = p
		for i := range active {
			if active[i].UID == p.UID {
				active[i] = p
				return
			}
		}
		active = append(active, p)
	}
	for i := range c.Pods {
		setWorld(c.Pods[i].Pod.DeepCopy())
	}
	ready := true
	var triggers []string
	alloc := v1.ResourceList{}
	for k, v := range c.Allocatable {
		alloc[v1.ResourceName(k)] = resource.MustParse(v)
	}
	rec := record.NewFakeRecorder(1000)
	nc := cm.NodeConfig{}
	nc.CPUManagerPolicy = c.CPUPolicy
	nc.MemoryManagerPolicy = c.MemoryPolicy
	mgr := allocation.NewInMemoryManager(nc, alloc, sm,
		func(p *v1.Pod) { triggers = append(triggers, string(p.UID)) },
		func() []*v1.Pod { return active },
		func(uid types.UID) (*v1.Pod, bool) { p, ok := byUID[uid]; return p, ok },
		config.NewSourcesReady(func(_ sets.Set[string]) bool { return ready }),
		rec)
	mgr.SetContainerRuntime(&containertest.FakeRuntime{SwapBehavior: map[string]kubetypes.SwapBehavior{}})
	if c.CPUAdmitLimitMilli > 0 {
		mgr.AddPodAdmitHandlers(lifecycle.PodAdmitHandlers{cpuLimitHandler{c.CPUAdmitLimitMilli}})
	}
	for _, pc := range c.Pods {
		a := &pc.Pod
		if pc.Allocated != nil {
			a = pc.Allocated
		}
		if err := mgr.SetAllocatedResources(a); err != nil {
			panic(err)
		}
	}
	for _, uid := range c.PendingOrder {
		p := byUID[types.UID(uid)]
		sm.SetPodResizePendingCondition(p.UID, v1.PodReasonDeferred, "pending", p.Generation)
		time.Sleep(3 * time.Millisecond)
	}
	snapshot := func() map[string]any {
		out := map[string]any{}
		for uid, p := range known {
			u := types.UID(uid)
			ac := map[string]Res{}
			for _, ctr := range append(append([]v1.Container{}, p.Spec.Containers...), p.Spec.InitContainers...) {
				if r, ok := mgr.GetContainerResourceAllocation(u, ctr.Name); ok {
					ac[ctr.Name] = res(r)
				}
			}
			var pl *Res
			plFound := false
			if r, ok := mgr.GetPodLevelResourceAllocation(u); ok {
				plFound = true
				if r != nil {
					x := res(*r)
					pl = &x
				}
			}
			out[uid] = map[string]any{
				"conditions": conds(sm.GetPodResizeConditions(u)), "allocated": ac,
				"pod_level": pl, "pod_level_found": plFound,
				"deferred": sm.IsPodResizeDeferred(u), "infeasible": sm.IsPodResizeInfeasible(u),
			}
		}
		return out
	}
	drain := func() []map[string]string {
		evs := []map[string]string{}
		for done := false; !done; {
			select {
			case e := <-rec.Events:
				parts := strings.SplitN(e, " ", 3)
				evs = append(evs, map[string]string{"type": parts[0], "reason": parts[1], "message": parts[2]})
			default:
				done = true
			}
		}
		return evs
	}
	steps := []any{}
	for _, st := range c.Steps {
		triggers = nil
		extra := map[string]any{}
		switch st.Op {
		case "set_ready":
			ready = st.Ready
		case "push":
			mgr.PushPendingResize(types.UID(st.UID))
		case "retry":
			mgr.RetryPendingResizes(allocation.TriggerReasonPodUpdated)
		case "set_pod":
			setWorld(st.Pod.DeepCopy())
		case "set_allocated":
			if err := mgr.SetAllocatedResources(st.Pod); err != nil {
				panic(err)
			}
		case "drop_pod": // the kubelet no longer knows the pod; allocation untouched
			delete(byUID, types.UID(st.UID))
			for i := range active {
				if string(active[i].UID) == st.UID {
					active = append(active[:i], active[i+1:]...)
					break
				}
			}
		case "remove_pod":
			mgr.RemovePod(types.UID(st.UID))
		case "remove_orphaned":
			rem := sets.New[types.UID]()
			for _, u := range st.Remaining {
				rem.Insert(types.UID(u))
			}
			mgr.RemoveOrphanedPods(rem)
		case "add_pod":
			var act []*v1.Pod
			for _, u := range st.Active {
				if p, ok := byUID[types.UID(u)]; ok {
					act = append(act, p)
				}
			}
			p := st.Pod.DeepCopy()
			ok, reason, msg := mgr.AddPod(act, p)
			extra["admit"] = map[string]any{"ok": ok, "reason": reason, "message": msg}
			if ok {
				setWorld(p)
			} else {
				known[string(p.UID)] = p
			}
		default:
			panic("bad step " + st.Op)
		}
		if triggers == nil {
			triggers = []string{}
		}
		steps = append(steps, map[string]any{
			"op": st.Op, "extra": extra, "triggers": triggers, "events": drain(),
			"has_pending": mgr.HasPendingResizes(), "pods": snapshot(),
		})
	}
	return map[string]any{"steps": steps}
}

// transition classifies a condition's lastTransitionTime relative to the previous step.
func tr(prev, cur *v1.PodCondition) string {
	switch {
	case cur == nil:
		return "none"
	case prev == nil || !prev.LastTransitionTime.Equal(&cur.LastTransitionTime):
		return "new"
	}
	return "same"
}

func find(cs []*v1.PodCondition, t v1.PodConditionType) *v1.PodCondition {
	for _, c := range cs {
		if c.Type == t {
			c := *c
			return &c
		}
	}
	return nil
}

func runConditions(c Case) map[string]any {
	setGates(Gates{IPPVS: true})
	sm := newStatus()
	steps := []map[string]any{}
	uids := map[types.UID]bool{}
	for _, op := range c.Ops {
		uid := types.UID(op.UID)
		uids[uid] = true
		prevP := find(sm.GetPodResizeConditions(uid), v1.PodResizePending)
		prevI := find(sm.GetPodResizeConditions(uid), v1.PodResizeInProgress)
		time.Sleep(3 * time.Millisecond)
		ret := []any{}
		switch op.Op {
		case "set_pending":
			ret = append(ret, sm.SetPodResizePendingCondition(uid, op.Reason, op.Message, op.Gen))
		case "set_in_progress":
			g, ch := sm.SetPodResizeInProgressCondition(uid, op.Reason, op.Message, op.Gen)
			ret = append(ret, g, ch)
		case "clear_pending":
			sm.ClearPodResizePendingCondition(uid)
		case "clear_in_progress":
			g, ok := sm.ClearPodResizeInProgressCondition(uid)
			ret = append(ret, g, ok)
		case "backfill":
			var pods []*v1.Pod
			for i := range op.Pods {
				pods = append(pods, &op.Pods[i])
				uids[op.Pods[i].UID] = true
			}
			sm.BackfillPodResizeConditions(pods)
		default:
			panic("bad op " + op.Op)
		}
		cs := sm.GetPodResizeConditions(uid)
		steps = append(steps, map[string]any{
			"ret": ret, "conditions": conds(cs),
			"pending_transition":     tr(prevP, find(cs, v1.PodResizePending)),
			"in_progress_transition": tr(prevI, find(cs, v1.PodResizeInProgress)),
			"deferred":               sm.IsPodResizeDeferred(uid),
			"infeasible":             sm.IsPodResizeInfeasible(uid),
		})
	}
	final := map[string]any{}
	var ids []string
	for u := range uids {
		ids = append(ids, string(u))
	}
	sort.Strings(ids)
	for _, u := range ids {
		final[u] = conds(sm.GetPodResizeConditions(types.UID(u)))
	}
	return map[string]any{"steps": steps, "final": final}
}

func runEventMsgs(c Case) map[string]any {
	return map[string]any{
		"completed": events.PodResizeCompletedMsg(c.Pod, c.Generation),
		"started":   events.PodResizeStartedMsg(c.Pod, c.Generation),
		"error":     events.PodResizeErrorMsg(c.Pod, c.Generation, c.Message),
		"pending":   events.PodResizePendingMsg(c.Pod, c.Reason, c.Message, c.Generation),
	}
}

func main() {
	var cases []Case
	b, err := os.ReadFile(os.Args[1])
	if err != nil {
		panic(err)
	}
	if err := json.Unmarshal(b, &cases); err != nil {
		panic(err)
	}
	out := map[string]any{}
	for _, c := range cases {
		switch c.Kind {
		case "scenario":
			out[c.ID] = runScenario(c)
		case "lifecycle":
			out[c.ID] = runLifecycle(c)
		case "conditions":
			out[c.ID] = runConditions(c)
		case "event_msgs":
			out[c.ID] = runEventMsgs(c)
		default:
			panic("bad kind " + c.Kind)
		}
	}
	enc := json.NewEncoder(os.Stdout)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(out); err != nil {
		panic(err)
	}
}
