// Defaulting oracle: decode each case's JSON with the real Kubernetes scheme
// (typed, versioned object), run Scheme.Default (the generated
// SetObjectDefaults_* chain), and re-encode. No conversion to internal: what
// is compared is the defaulted *external* object.
package main

import (
	"encoding/json"
	"fmt"
	"os"
	"reflect"
	"strconv"
	"strings"

	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	utilfeature "k8s.io/apiserver/pkg/util/feature"
	"k8s.io/component-base/featuregate"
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
	// FeatureGates are set for this case only.
	FeatureGates map[string]bool `json:"featureGates,omitempty"`
}

type result struct {
	ID     string          `json:"id"`
	OK     bool            `json:"ok"`
	Error  string          `json:"error,omitempty"`
	Object json.RawMessage `json:"object,omitempty"`
	// ValueStructs lists the paths (dot separated) of the struct values that
	// are not pointers: encoding/json always writes them, so an empty one
	// says nothing, unlike the `{}` of a non-nil pointer.
	ValueStructs []string `json:"valueStructs,omitempty"`
	// PointerScalars lists the paths of the pointer-to-scalar fields, set or
	// nil: there an explicit `false`, `""` or `0` is not the same as omitted.
	PointerScalars []string `json:"pointerScalars,omitempty"`
}

func isScalar(k reflect.Kind) bool {
	return k == reflect.Bool || k == reflect.String || (k >= reflect.Int && k <= reflect.Float64)
}

// valueStructs walks v the way encoding/json does and appends to out the path
// of every non-pointer struct field or element, and to scalars the path of every
// pointer-to-scalar field.
func valueStructs(v reflect.Value, path []string, pointer bool, out, scalars *[]string) {
	switch v.Kind() {
	case reflect.Pointer:
		if !v.IsNil() {
			valueStructs(v.Elem(), path, true, out, scalars)
		}
	case reflect.Struct:
		if _, ok := v.Addr().Interface().(json.Marshaler); ok {
			return
		}
		if !pointer && len(path) > 0 {
			*out = append(*out, strings.Join(path, "."))
		}
		for i := 0; i < v.NumField(); i++ {
			f := v.Type().Field(i)
			if !f.IsExported() {
				continue
			}
			name, _, _ := strings.Cut(f.Tag.Get("json"), ",")
			switch {
			case name == "-":
			case name == "" && f.Anonymous:
				valueStructs(v.Field(i), path, true, out, scalars)
			default:
				if f.Type.Kind() == reflect.Pointer && isScalar(f.Type.Elem().Kind()) {
					*scalars = append(*scalars, strings.Join(append(path, name), "."))
				}
				valueStructs(v.Field(i), append(path, name), false, out, scalars)
			}
		}
	case reflect.Slice:
		for i := 0; i < v.Len(); i++ {
			valueStructs(v.Index(i), append(path, strconv.Itoa(i)), false, out, scalars)
		}
	}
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
	for name, enabled := range c.FeatureGates {
		previous := utilfeature.DefaultFeatureGate.Enabled(featuregate.Feature(name))
		set := func(value bool) {
			if err := utilfeature.DefaultMutableFeatureGate.SetFromMap(map[string]bool{name: value}); err != nil {
				panic(err)
			}
		}
		set(enabled)
		defer set(previous)
	}
	legacyscheme.Scheme.Default(obj)
	out, err := json.Marshal(obj.(runtime.Object))
	if err != nil {
		return result{ID: c.ID, Error: err.Error()}
	}
	var values, scalars []string
	valueStructs(reflect.ValueOf(obj), nil, false, &values, &scalars)
	return result{ID: c.ID, OK: true, Object: out, ValueStructs: values, PointerScalars: scalars}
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
