// Pod-resize oracle: runs upstream computePodResizeAction
// (pkg/kubelet/kuberuntime/kuberuntime_manager.go:681, release-1.35), copied
// verbatim below because it is an unexported method on kubeGenericRuntimeManager.
// Edits: the actuated-state lookup reads a per-case map instead of
// m.actuatedState, logging is dropped, and the InPlacePodLevelResourcesVerticalScaling
// gate (Alpha, default off in 1.35) is taken as false. containerResourcesFromRequirements
// and the podActions bookkeeping types are copied from the same file.
// allocation.IsInPlacePodVerticalScalingAllowed is the real exported function.
package main

import (
	"encoding/json"
	"fmt"
	"os"

	v1 "k8s.io/api/core/v1"
	"k8s.io/kubernetes/pkg/kubelet/allocation"
)

type containerResources struct {
	MemoryLimit   int64 `json:"memoryLimit"`
	MemoryRequest int64 `json:"memoryRequest"`
	CPULimit      int64 `json:"cpuLimit"`
	CPURequest    int64 `json:"cpuRequest"`
}

type containerToUpdateInfo struct {
	Name    string             `json:"name"`
	ID      string             `json:"id"`
	Desired containerResources `json:"desired"`
	Current containerResources `json:"current"`
	idx     int
}

type containerToKillInfo struct {
	Name    string `json:"name"`
	Message string `json:"message"`
}

type podActions struct {
	InitContainersToStart []int
	ContainersToStart     []int
	ContainersToKill      map[string]containerToKillInfo
	ContainersToUpdate    map[v1.ResourceName][]containerToUpdateInfo
	UpdatePodResources    bool
}

type Case struct {
	ID            string                  `json:"id"`
	Pod           v1.Pod                  `json:"pod"`
	ContainerIdx  int                     `json:"container_idx"`
	Prior         []Case                  `json:"prior"`
	Restartable   bool                    `json:"restartable_init"`
	Running       bool                    `json:"running"`
	ContainerID   string                  `json:"container_id"`
	ActuatedFound bool                    `json:"actuated_found"`
	Actuated      v1.ResourceRequirements `json:"actuated"`
}

type Out struct {
	ID                 string                             `json:"id"`
	Keep               bool                               `json:"keep"`
	UpdatePodResources bool                               `json:"update_pod_resources"`
	InitToStart        []int                              `json:"init_containers_to_start"`
	ToStart            []int                              `json:"containers_to_start"`
	ToKill             map[string]containerToKillInfo     `json:"containers_to_kill"`
	ToUpdate           map[string][]containerToUpdateInfo `json:"containers_to_update"`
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
	for _, c := range cases {
		changes := &podActions{
			ContainersToKill:   map[string]containerToKillInfo{},
			ContainersToUpdate: map[v1.ResourceName][]containerToUpdateInfo{},
		}
		// Earlier containers of the same pod accumulate into the same podActions.
		for _, p := range c.Prior {
			computePodResizeAction(&c.Pod, p.ContainerIdx, p.Restartable, p, changes)
		}
		keep := computePodResizeAction(&c.Pod, c.ContainerIdx, c.Restartable, c, changes)
		o := Out{ID: c.ID, Keep: keep, UpdatePodResources: changes.UpdatePodResources,
			InitToStart: append([]int{}, changes.InitContainersToStart...),
			ToStart:     append([]int{}, changes.ContainersToStart...),
			ToKill:      changes.ContainersToKill,
			ToUpdate:    map[string][]containerToUpdateInfo{}}
		for k, v := range changes.ContainersToUpdate {
			o.ToUpdate[string(k)] = v
		}
		outs = append(outs, o)
	}
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", " ")
	if err := enc.Encode(outs); err != nil {
		panic(err)
	}
}

func containerResourcesFromRequirements(podRequirements, containerRequirements *v1.ResourceRequirements) containerResources {
	return containerResources{
		MemoryLimit:   containerRequirements.Limits.Memory().Value(),
		MemoryRequest: containerRequirements.Requests.Memory().Value(),
		CPULimit:      containerRequirements.Limits.Cpu().MilliValue(),
		CPURequest:    containerRequirements.Requests.Cpu().MilliValue(),
	}
}

func computePodResizeAction(pod *v1.Pod, containerIdx int, isRestartableInitContainer bool, c Case, changes *podActions) (keepContainer bool) {
	if resizable, _, _ := allocation.IsInPlacePodVerticalScalingAllowed(pod); !resizable {
		return true
	}

	var container v1.Container
	if isRestartableInitContainer {
		container = pod.Spec.InitContainers[containerIdx]
	} else {
		container = pod.Spec.Containers[containerIdx]
	}

	if !c.Running {
		return true
	}

	actuatedContainerResources := c.Actuated
	// !found: proceed with the zero-value actuated resources.
	if !c.ActuatedFound {
		actuatedContainerResources = v1.ResourceRequirements{}
	}

	desiredResources := containerResourcesFromRequirements(nil, &container.Resources)
	currentResources := containerResourcesFromRequirements(nil, &actuatedContainerResources)

	if currentResources == desiredResources {
		// No resize required.
		return true
	}

	determineContainerResize := func(rName v1.ResourceName, desiredValue, currentValue int64) (resize, restart bool) {
		if desiredValue == currentValue {
			return false, false
		}
		for _, policy := range container.ResizePolicy {
			if policy.ResourceName == rName {
				return true, policy.RestartPolicy == v1.RestartContainer
			}
		}
		// If a resource policy isn't set, the implicit default is NotRequired.
		return true, false
	}
	markContainerForUpdate := func(rName v1.ResourceName, desiredValue, currentValue int64) {
		cUpdateInfo := containerToUpdateInfo{
			Name:    container.Name,
			ID:      c.ContainerID,
			Desired: desiredResources,
			Current: currentResources,
		}
		// Order the container updates such that resource decreases are applied before increases
		switch {
		case desiredValue > currentValue: // append
			changes.ContainersToUpdate[rName] = append(changes.ContainersToUpdate[rName], cUpdateInfo)
		case desiredValue < currentValue: // prepend
			changes.ContainersToUpdate[rName] = append(changes.ContainersToUpdate[rName], containerToUpdateInfo{})
			copy(changes.ContainersToUpdate[rName][1:], changes.ContainersToUpdate[rName])
			changes.ContainersToUpdate[rName][0] = cUpdateInfo
		}
	}
	resizeMemLim, restartMemLim := determineContainerResize(v1.ResourceMemory, desiredResources.MemoryLimit, currentResources.MemoryLimit)
	resizeMemReq, restartMemReq := determineContainerResize(v1.ResourceMemory, desiredResources.MemoryRequest, currentResources.MemoryRequest)
	resizeCPULim, restartCPULim := determineContainerResize(v1.ResourceCPU, desiredResources.CPULimit, currentResources.CPULimit)
	resizeCPUReq, restartCPUReq := determineContainerResize(v1.ResourceCPU, desiredResources.CPURequest, currentResources.CPURequest)
	if restartCPULim || restartCPUReq || restartMemLim || restartMemReq {
		// resize policy requires this container to restart
		changes.ContainersToKill[c.ContainerID] = containerToKillInfo{
			Name:    container.Name,
			Message: fmt.Sprintf("Container %s resize requires restart", container.Name),
		}
		if isRestartableInitContainer {
			changes.InitContainersToStart = append(changes.InitContainersToStart, containerIdx)
		} else {
			changes.ContainersToStart = append(changes.ContainersToStart, containerIdx)
		}
		changes.UpdatePodResources = true
		return false
	} else {
		if resizeMemLim {
			markContainerForUpdate(v1.ResourceMemory, desiredResources.MemoryLimit, currentResources.MemoryLimit)
		} else if resizeMemReq {
			markContainerForUpdate(v1.ResourceMemory, desiredResources.MemoryRequest, currentResources.MemoryRequest)
		}
		if resizeCPULim {
			markContainerForUpdate(v1.ResourceCPU, desiredResources.CPULimit, currentResources.CPULimit)
		} else if resizeCPUReq {
			markContainerForUpdate(v1.ResourceCPU, desiredResources.CPURequest, currentResources.CPURequest)
		}
	}
	return true
}
