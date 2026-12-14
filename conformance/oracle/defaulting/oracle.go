// Defaulting oracle: decode each case's JSON with the real Kubernetes scheme
// (typed, versioned object), run Scheme.Default (the generated
// SetObjectDefaults_* chain), and re-encode. No conversion to internal: what
// is compared is the defaulted *external* object.
package main

import (
	"encoding/json"
	"fmt"
	"os"

	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/kubernetes/pkg/api/legacyscheme"

	_ "k8s.io/kubernetes/pkg/apis/apps/install"
	_ "k8s.io/kubernetes/pkg/apis/autoscaling/install"
	_ "k8s.io/kubernetes/pkg/apis/batch/install"
	_ "k8s.io/kubernetes/pkg/apis/core/install"
	_ "k8s.io/kubernetes/pkg/apis/discovery/install"
	_ "k8s.io/kubernetes/pkg/apis/networking/install"
	_ "k8s.io/kubernetes/pkg/apis/policy/install"
	_ "k8s.io/kubernetes/pkg/apis/storage/install"
)

type kase struct {
	ID         string          `json:"id"`
	APIVersion string          `json:"apiVersion"`
	Kind       string          `json:"kind"`
	Object     json.RawMessage `json:"object"`
}

type result struct {
	ID     string          `json:"id"`
	OK     bool            `json:"ok"`
	Error  string          `json:"error,omitempty"`
	Object json.RawMessage `json:"object,omitempty"`
}

func run(c kase) result {
	gv, err := schema.ParseGroupVersion(c.APIVersion)
	if err != nil {
		return result{ID: c.ID, Error: err.Error()}
	}
	obj, err := legacyscheme.Scheme.New(gv.WithKind(c.Kind))
	if err != nil {
		return result{ID: c.ID, Error: err.Error()}
	}
	if err := json.Unmarshal(c.Object, obj); err != nil {
		return result{ID: c.ID, Error: err.Error()}
	}
	legacyscheme.Scheme.Default(obj)
	out, err := json.Marshal(obj.(runtime.Object))
	if err != nil {
		return result{ID: c.ID, Error: err.Error()}
	}
	return result{ID: c.ID, OK: true, Object: out}
}

func main() {
	raw, err := os.ReadFile(os.Args[1])
	if err != nil {
		panic(err)
	}
	var cases []kase
	if err := json.Unmarshal(raw, &cases); err != nil {
		panic(err)
	}
	res := make([]result, 0, len(cases))
	for _, c := range cases {
		res = append(res, run(c))
	}
	if err := json.NewEncoder(os.Stdout).Encode(res); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
