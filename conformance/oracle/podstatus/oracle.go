// Pod-status merge oracle: the part of upstream generateAPIPodStatus
// (pkg/kubelet/kubelet_pods.go:1889-2000, release-1.35) that does not need a
// runtime: the three-way phase merge, reason/message preservation, the
// ShouldEvict override, the terminal-phase guard, preservation of conditions
// not owned by the kubelet, the resize conditions from the status manager,
// DisruptionTarget carry-over and PodScheduled. The function is unexported and
// takes a *Kubelet, so the body is copied below with the statusManager,
// probeManager and condition generators replaced by case inputs
// (statusManager.GetPodStatus -> not found, so oldPodStatus = pod.Status, as
// in the Rust kubelet which has no status-manager cache; resize conditions and
// the generated kubelet conditions are supplied). kubetypes.PodConditionByKubelet,
// podutil.CalculatePodConditionObservedGeneration, podutil.GetPodConditionFromList
// and utilpod.ReplaceOrAppendPodCondition are the real functions.
package main

import (
	"encoding/json"
	"os"

	v1 "k8s.io/api/core/v1"
	podutil "k8s.io/kubernetes/pkg/api/v1/pod"
	kubetypes "k8s.io/kubernetes/pkg/kubelet/types"
	utilpod "k8s.io/kubernetes/pkg/util/pod"
)

type Evict struct {
	Evict   bool   `json:"evict"`
	Reason  string `json:"reason"`
	Message string `json:"message"`
}

type Case struct {
	ID                  string            `json:"id"`
	Pod                 v1.Pod            `json:"pod"`
	PodIsTerminal       bool              `json:"pod_is_terminal"`
	GeneratedPhase      v1.PodPhase       `json:"generated_phase"`
	Evict               *Evict            `json:"evict"`
	ResizeConditions    []v1.PodCondition `json:"resize_conditions"`
	GeneratedConditions []v1.PodCondition `json:"generated_conditions"`
}

type Out struct {
	ID         string            `json:"id"`
	Phase      string            `json:"phase"`
	Reason     string            `json:"reason"`
	Message    string            `json:"message"`
	Conditions []v1.PodCondition `json:"conditions"`
}

func main() {
	raw, err := os.ReadFile(os.Args[1])
	if err != nil {
		panic(err)
	}
	var cases []Case
	if err := json.Unmarshal(raw, &cases); err != nil {
		panic(err)
	}
	outs := []Out{}
	for i := range cases {
		c := &cases[i]
		s := generate(c)
		outs = append(outs, Out{ID: c.ID, Phase: string(s.Phase), Reason: s.Reason, Message: s.Message, Conditions: s.Conditions})
	}
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", " ")
	if err := enc.Encode(outs); err != nil {
		panic(err)
	}
}

func generate(c *Case) *v1.PodStatus {
	pod := &c.Pod
	podIsTerminal := c.PodIsTerminal
	oldPodStatus := pod.Status // statusManager.GetPodStatus not found
	s := &v1.PodStatus{}
	s.Phase = c.GeneratedPhase

	// --- verbatim from generateAPIPodStatus ---
	if s.Phase != v1.PodFailed && s.Phase != v1.PodSucceeded {
		switch {
		case oldPodStatus.Phase == v1.PodFailed || oldPodStatus.Phase == v1.PodSucceeded:
			s.Phase = oldPodStatus.Phase
		case pod.Status.Phase == v1.PodFailed || pod.Status.Phase == v1.PodSucceeded:
			s.Phase = pod.Status.Phase
		}
	}

	if s.Phase == oldPodStatus.Phase {
		// preserve the reason and message which is associated with the phase
		s.Reason = oldPodStatus.Reason
		s.Message = oldPodStatus.Message
		if len(s.Reason) == 0 {
			s.Reason = pod.Status.Reason
		}
		if len(s.Message) == 0 {
			s.Message = pod.Status.Message
		}
	}

	// PodSyncHandlers ShouldEvict loop, one handler
	if c.Evict != nil && c.Evict.Evict {
		s.Phase = v1.PodFailed
		s.Reason = c.Evict.Reason
		s.Message = c.Evict.Message
	}

	// pods are not allowed to transition out of terminal phases
	if pod.Status.Phase == v1.PodFailed || pod.Status.Phase == v1.PodSucceeded {
		if s.Phase != pod.Status.Phase {
			s.Phase = pod.Status.Phase
		}
	}

	// preserve all conditions not owned by the kubelet
	s.Conditions = make([]v1.PodCondition, 0, len(pod.Status.Conditions)+1)
	for _, c := range pod.Status.Conditions {
		if !kubetypes.PodConditionByKubelet(c.Type) {
			s.Conditions = append(s.Conditions, c)
		}
	}
	// InPlacePodVerticalScaling (GA in 1.35): determinePodResizeStatus
	var resizeStatus []*v1.PodCondition
	if !podIsTerminal {
		for i := range c.ResizeConditions {
			resizeStatus = append(resizeStatus, &c.ResizeConditions[i])
		}
	}
	for _, rc := range resizeStatus {
		gen := podutil.CalculatePodConditionObservedGeneration(&oldPodStatus, pod.Generation, rc.Type)
		if gen == 0 {
			rc.ObservedGeneration = 0
		}
		s.Conditions = append(s.Conditions, *rc)
	}

	cType := v1.DisruptionTarget
	if _, condition := podutil.GetPodConditionFromList(oldPodStatus.Conditions, cType); condition != nil {
		s.Conditions = utilpod.ReplaceOrAppendPodCondition(s.Conditions, condition)
	}

	// kubelet-owned generated conditions (supplied); every status.Generate*Condition
	// stamps ObservedGeneration with CalculatePodConditionObservedGeneration
	// (pkg/kubelet/status/generate.go:55-248), then PodScheduled
	for i := range c.GeneratedConditions {
		gc := &c.GeneratedConditions[i]
		gc.ObservedGeneration = podutil.CalculatePodConditionObservedGeneration(&oldPodStatus, pod.Generation, gc.Type)
	}
	s.Conditions = append(s.Conditions, c.GeneratedConditions...)
	s.Conditions = append(s.Conditions, v1.PodCondition{
		Type:               v1.PodScheduled,
		ObservedGeneration: podutil.CalculatePodConditionObservedGeneration(&oldPodStatus, pod.Generation, v1.PodScheduled),
		Status:             v1.ConditionTrue,
	})
	return s
}
