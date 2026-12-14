// Node-allocatable oracle: drives the REAL upstream nodestatus.MachineInfo
// setter (capacity, "Set Allocatable", huge pages) with a node allocatable
// reservation computed exactly as containerManagerImpl.GetNodeAllocatableReservation
// does. That method and hardEvictionReservation are unexported / need a live
// cgroup-backed container manager, so they are copied verbatim below
// (pkg/kubelet/cm/node_container_manager_linux.go:278-297, helpers.go:42-64);
// evictionapi.GetThresholdQuantity is the real exported function.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"

	cadvisorapiv1 "github.com/google/cadvisor/info/v1"
	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/kubernetes/pkg/kubelet/cadvisor"
	evictionapi "k8s.io/kubernetes/pkg/kubelet/eviction/api"
	"k8s.io/kubernetes/pkg/kubelet/nodestatus"
)

type HugePage struct {
	PageSize uint64 `json:"page_size"`
	NumPages uint64 `json:"num_pages"`
}

type Threshold struct {
	Signal   string  `json:"signal"`
	Quantity string  `json:"quantity"`
	Percent  float64 `json:"percent"`
}

type Case struct {
	ID             string            `json:"id"`
	MachineError   bool              `json:"machine_error"`
	NumCores       int               `json:"num_cores"`
	Memory         uint64            `json:"memory"`
	HugePages      []HugePage        `json:"huge_pages"`
	MaxPods        int               `json:"max_pods"`
	PodsPerCore    int               `json:"pods_per_core"`
	Ephemeral      string            `json:"ephemeral"`
	OldCapacity    map[string]string `json:"old_capacity"`
	OldAllocatable map[string]string `json:"old_allocatable"`
	SystemReserved map[string]string `json:"system_reserved"`
	KubeReserved   map[string]string `json:"kube_reserved"`
	Thresholds     []Threshold       `json:"thresholds"`
}

type Out struct {
	ID          string            `json:"id"`
	Reservation map[string]string `json:"reservation"`
	Capacity    map[string]string `json:"capacity"`
	Allocatable map[string]string `json:"allocatable"`
}

func rl(m map[string]string) v1.ResourceList {
	if m == nil {
		return nil
	}
	r := v1.ResourceList{}
	for k, v := range m {
		r[v1.ResourceName(k)] = resource.MustParse(v)
	}
	return r
}

func flat(r v1.ResourceList) map[string]string {
	o := map[string]string{}
	for k, v := range r {
		o[string(k)] = v.String()
	}
	return o
}

// copied from pkg/kubelet/cm/helpers.go:42-64
func hardEvictionReservation(thresholds []evictionapi.Threshold, capacity v1.ResourceList) v1.ResourceList {
	if len(thresholds) == 0 {
		return nil
	}
	ret := v1.ResourceList{}
	for _, threshold := range thresholds {
		if threshold.Operator != evictionapi.OpLessThan {
			continue
		}
		switch threshold.Signal {
		case evictionapi.SignalMemoryAvailable:
			memoryCapacity := capacity[v1.ResourceMemory]
			value := evictionapi.GetThresholdQuantity(threshold.Value, &memoryCapacity)
			ret[v1.ResourceMemory] = *value
		case evictionapi.SignalNodeFsAvailable:
			storageCapacity := capacity[v1.ResourceEphemeralStorage]
			value := evictionapi.GetThresholdQuantity(threshold.Value, &storageCapacity)
			ret[v1.ResourceEphemeralStorage] = *value
		}
	}
	return ret
}

// copied from pkg/kubelet/cm/node_container_manager_linux.go:278-297
func getNodeAllocatableReservation(c *Case, capacity v1.ResourceList, hard []evictionapi.Threshold) v1.ResourceList {
	sys, kube := rl(c.SystemReserved), rl(c.KubeReserved)
	evictionReservation := hardEvictionReservation(hard, capacity)
	result := make(v1.ResourceList)
	for k := range capacity {
		value := resource.NewQuantity(0, resource.DecimalSI)
		if sys != nil {
			value.Add(sys[k])
		}
		if kube != nil {
			value.Add(kube[k])
		}
		if evictionReservation != nil {
			value.Add(evictionReservation[k])
		}
		if !value.IsZero() {
			result[k] = *value
		}
	}
	return result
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
	var outs []Out
	for i := range cases {
		c := &cases[i]
		var hard []evictionapi.Threshold
		for _, t := range c.Thresholds {
			v := evictionapi.ThresholdValue{}
			if t.Quantity != "" {
				q := resource.MustParse(t.Quantity)
				v.Quantity = &q
			} else {
				// parsePercentage: float32(value) / 100 (eviction/helpers.go)
				v.Percentage = float32(t.Percent) / 100
			}
			hard = append(hard, evictionapi.Threshold{Signal: evictionapi.Signal(t.Signal), Operator: evictionapi.OpLessThan, Value: v})
		}
		node := &v1.Node{}
		node.Status.Capacity = rl(c.OldCapacity)
		node.Status.Allocatable = rl(c.OldAllocatable)
		machine := func() (*cadvisorapiv1.MachineInfo, error) {
			if c.MachineError {
				return nil, fmt.Errorf("no machine info")
			}
			mi := &cadvisorapiv1.MachineInfo{NumCores: c.NumCores, MemoryCapacity: c.Memory}
			for _, h := range c.HugePages {
				mi.HugePages = append(mi.HugePages, cadvisorapiv1.HugePagesInfo{PageSize: h.PageSize, NumPages: h.NumPages})
			}
			return mi, nil
		}
		capacityFunc := func(bool) v1.ResourceList {
			if c.Ephemeral == "" {
				return nil
			}
			return v1.ResourceList{v1.ResourceEphemeralStorage: resource.MustParse(c.Ephemeral)}
		}
		var reservation v1.ResourceList
		reservationFunc := func() v1.ResourceList {
			reservation = getNodeAllocatableReservation(c, node.Status.Capacity, hard)
			return reservation
		}
		set := nodestatus.MachineInfo("n", c.MaxPods, c.PodsPerCore, machine, capacityFunc,
			func() (v1.ResourceList, v1.ResourceList, []string) { return nil, nil, nil },
			reservationFunc, func(string, string, string) {}, true)
		if err := set(context.Background(), node); err != nil {
			panic(err)
		}
		_ = cadvisor.CapacityFromMachineInfo
		outs = append(outs, Out{ID: c.ID, Reservation: flat(reservation), Capacity: flat(node.Status.Capacity), Allocatable: flat(node.Status.Allocatable)})
	}
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", " ")
	if err := enc.Encode(outs); err != nil {
		panic(err)
	}
}
