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

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"
	utilfeature "k8s.io/apiserver/pkg/util/feature"
	fwk "k8s.io/kube-scheduler/framework"
	"k8s.io/kubernetes/pkg/scheduler/apis/config"
	"k8s.io/kubernetes/pkg/scheduler/framework"
	plfeature "k8s.io/kubernetes/pkg/scheduler/framework/plugins/feature"
	"k8s.io/kubernetes/pkg/scheduler/framework/plugins/nodeaffinity"
	"k8s.io/kubernetes/pkg/scheduler/framework/plugins/nodename"
	"k8s.io/kubernetes/pkg/scheduler/framework/plugins/nodeports"
	"k8s.io/kubernetes/pkg/scheduler/framework/plugins/noderesources"
	"k8s.io/kubernetes/pkg/scheduler/framework/plugins/nodeunschedulable"
	"k8s.io/kubernetes/pkg/scheduler/framework/plugins/tainttoleration"
)

type Case struct {
	ID     string          `json:"id"`
	Plugin string          `json:"plugin"`
	Pod    json.RawMessage `json:"pod"`
	Nodes  []v1.Node       `json:"nodes"`
	Pods   []v1.Pod        `json:"pods"`
	Args   json.RawMessage `json:"args"`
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

func run(c Case, fts plfeature.Features) Out {
	o := Out{ID: c.ID, Nodes: []NodeOut{}}
	pl, err := newPlugin(c, fts)
	if err != nil {
		o.Error = "new: " + err.Error()
		return o
	}
	var pod v1.Pod
	if err := json.Unmarshal(c.Pod, &pod); err != nil {
		o.Error = "pod: " + err.Error()
		return o
	}
	infos := make([]fwk.NodeInfo, 0, len(c.Nodes))
	for i := range c.Nodes {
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
