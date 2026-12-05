// Pod condition generators oracle: the real exported functions of
// pkg/kubelet/status/generate.go (release-1.35): GenerateContainersReadyCondition,
// GeneratePodReadyCondition, GeneratePodInitializedCondition. Nothing is copied.
// GeneratePodReadyToStartContainersCondition needs a runtime PodStatus and is
// not covered here.
package main

import (
	"encoding/json"
	"os"

	v1 "k8s.io/api/core/v1"
	"k8s.io/kubernetes/pkg/kubelet/status"
)

type Case struct {
	ID                string              `json:"id"`
	Pod               v1.Pod              `json:"pod"`
	OldStatus         v1.PodStatus        `json:"old_status"`
	Conditions        []v1.PodCondition   `json:"conditions"`
	ContainerStatuses *[]v1.ContainerStatus `json:"container_statuses"`
	Phase             v1.PodPhase         `json:"phase"`
}

type Out struct {
	ID              string          `json:"id"`
	ContainersReady v1.PodCondition `json:"containers_ready"`
	Ready           v1.PodCondition `json:"ready"`
	Initialized     v1.PodCondition `json:"initialized"`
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
		var cs []v1.ContainerStatus // nil, as the kubelet passes when it has none
		if c.ContainerStatuses != nil {
			cs = *c.ContainerStatuses
			if cs == nil {
				cs = []v1.ContainerStatus{}
			}
		}
		outs = append(outs, Out{
			ID:              c.ID,
			ContainersReady: status.GenerateContainersReadyCondition(&c.Pod, &c.OldStatus, cs, c.Phase),
			Ready:           status.GeneratePodReadyCondition(&c.Pod, &c.OldStatus, c.Conditions, cs, c.Phase),
			Initialized:     status.GeneratePodInitializedCondition(&c.Pod, &c.OldStatus, cs, c.Phase),
		})
	}
	json.NewEncoder(os.Stdout).Encode(outs)
}
