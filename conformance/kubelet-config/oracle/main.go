// Upstream oracle for kubelet configuration defaulting and validation.
//
// Built against the Kubernetes checkout in ../kubernetes (release-1.35) by
// ../regen.sh. It is a dev tool only: never a runtime dependency of the Rust
// crates. For each YAML file given it decodes with the real kubelet codec
// (which runs SetDefaults_KubeletConfiguration), runs
// ValidateKubeletConfiguration, and prints one JSON document per file.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"

	"k8s.io/apimachinery/pkg/runtime/serializer"
	utilerrors "k8s.io/apimachinery/pkg/util/errors"
	utilfeature "k8s.io/apiserver/pkg/util/feature"
	kubeletconfig "k8s.io/kubernetes/pkg/kubelet/apis/config"
	"k8s.io/kubernetes/pkg/kubelet/apis/config/scheme"
	"k8s.io/kubernetes/pkg/kubelet/apis/config/validation"
	utilcodec "k8s.io/kubernetes/pkg/kubelet/kubeletconfig/util/codec"
	kubeletconfigv1beta1 "k8s.io/kubelet/config/v1beta1"
	"k8s.io/utils/cpuset"
	"sigs.k8s.io/yaml"
)

type result struct {
	DecodeError string   `json:"decodeError,omitempty"`
	Accepted    bool     `json:"accepted"`
	Errors      []string `json:"errors"`
	Defaults    any      `json:"defaults,omitempty"`
	// Encoded is the defaulted config re-encoded by the real v1beta1 encoder
	// (Go's omitempty rules), as JSON.
	Encoded any `json:"encoded,omitempty"`
}

type cpusetResult struct {
	OK       bool   `json:"ok"`
	Elements []int  `json:"elements"`
	Error    string `json:"error,omitempty"`
}

// cpusetMain: `oracle cpuset <cases.json>` where cases.json is a JSON array of
// input strings; prints {input: {ok, elements}} using k8s.io/utils/cpuset.
func cpusetMain(path string) {
	data, err := os.ReadFile(path)
	if err != nil {
		panic(err)
	}
	var inputs []string
	if err := json.Unmarshal(data, &inputs); err != nil {
		panic(err)
	}
	out := map[string]cpusetResult{}
	for _, in := range inputs {
		set, err := cpuset.Parse(in)
		r := cpusetResult{OK: err == nil, Elements: []int{}}
		if err != nil {
			r.Error = err.Error()
		}
		if err == nil {
			r.Elements = append(r.Elements, set.List()...)
		}
		out[in] = r
	}
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	if err := enc.Encode(out); err != nil {
		panic(err)
	}
}

// decode turns the panic SetDefaults_KubeletConfiguration raises for a bad
// featureGates map (v1beta1/defaults.go:70-72) into an error.
func decode(codecs *serializer.CodecFactory, data []byte) (kc *kubeletconfig.KubeletConfiguration, err error) {
	defer func() {
		if r := recover(); r != nil {
			kc, err = nil, fmt.Errorf("panic: %v", r)
		}
	}()
	return utilcodec.DecodeKubeletConfiguration(context.Background(), codecs, data)
}

func nilToEmptyMap(m map[string]string) map[string]string {
	if m == nil {
		return map[string]string{}
	}
	return m
}

func nilToEmptyBoolMap(m map[string]bool) map[string]bool {
	if m == nil {
		return map[string]bool{}
	}
	return m
}

func main() {
	if len(os.Args) == 3 && os.Args[1] == "cpuset" {
		cpusetMain(os.Args[2])
		return
	}
	_, codecs, err := scheme.NewSchemeAndCodecs()
	if err != nil {
		panic(err)
	}
	out := map[string]result{}
	for _, path := range os.Args[1:] {
		data, err := os.ReadFile(path)
		if err != nil {
			panic(err)
		}
		r := result{Errors: []string{}}
		kc, err := decode(codecs, data)
		if err != nil {
			r.DecodeError = err.Error()
			out[path] = r
			continue
		}
		r.Defaults = map[string]any{
			"cpuManagerPolicy":              kc.CPUManagerPolicy,
			"memoryManagerPolicy":           kc.MemoryManagerPolicy,
			"topologyManagerPolicy":         kc.TopologyManagerPolicy,
			"topologyManagerScope":          kc.TopologyManagerScope,
			"cgroupDriver":                  kc.CgroupDriver,
			"cgroupsPerQOS":                 kc.CgroupsPerQOS,
			"enforceNodeAllocatable":        kc.EnforceNodeAllocatable,
			"cgroupRoot":                    kc.CgroupRoot,
			"systemCgroups":                 kc.SystemCgroups,
			"imageGCHighThresholdPercent":   kc.ImageGCHighThresholdPercent,
			"imageGCLowThresholdPercent":    kc.ImageGCLowThresholdPercent,
			"imageMinimumGCAgeNs":           int64(kc.ImageMinimumGCAge.Duration),
			"imageMaximumGCAgeNs":           int64(kc.ImageMaximumGCAge.Duration),
			"containerLogMaxWorkers":        kc.ContainerLogMaxWorkers,
			"containerLogMonitorIntervalNs": int64(kc.ContainerLogMonitorInterval.Duration),
			"containerLogMaxFiles":          kc.ContainerLogMaxFiles,
			"maxContainerRestartPeriodNs":   int64(kc.CrashLoopBackOff.MaxContainerRestartPeriod.Duration),
			"enableSystemLogHandler":        kc.EnableSystemLogHandler,
			"enableSystemLogQuery":          kc.EnableSystemLogQuery,
			"cpuManagerPolicyOptions":       nilToEmptyMap(kc.CPUManagerPolicyOptions),
			"topologyManagerPolicyOptions":  nilToEmptyMap(kc.TopologyManagerPolicyOptions),
			"reservedSystemCPUs":            kc.ReservedSystemCPUs,
			"qosReserved":                   nilToEmptyMap(kc.QOSReserved),
			"systemReservedCgroup":          kc.SystemReservedCgroup,
			"kubeReservedCgroup":            kc.KubeReservedCgroup,
			"kubeletCgroups":                kc.KubeletCgroups,
			"featureGates":                  nilToEmptyBoolMap(kc.FeatureGates),
		}
		if enc, eerr := utilcodec.EncodeKubeletConfig(kc, kubeletconfigv1beta1.SchemeGroupVersion); eerr == nil {
			if js, jerr := yaml.YAMLToJSON(enc); jerr == nil {
				var v any
				if json.Unmarshal(js, &v) == nil {
					r.Encoded = v
				}
			}
		}
		if verr := validation.ValidateKubeletConfiguration(kc, utilfeature.DefaultFeatureGate); verr != nil {
			if agg, ok := verr.(utilerrors.Aggregate); ok {
				for _, e := range agg.Errors() {
					r.Errors = append(r.Errors, e.Error())
				}
			} else {
				r.Errors = append(r.Errors, verr.Error())
			}
		}
		r.Accepted = len(r.Errors) == 0
		out[path] = r
	}
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	if err := enc.Encode(out); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
