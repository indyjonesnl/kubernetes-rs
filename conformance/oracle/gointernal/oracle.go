// Go-internal JSON oracle: how json.Marshal renders the internal
// core.PodTemplateSpec, which is what field.Error prints as the bad value of
// "spec.template: field is immutable" (validation.go:637-676,
// apimachinery/pkg/util/validation/field/errors.go:92-97).
//
// Output: "schema", a table reflected from the internal and v1 types (Go field
// order and names, and the v1 wire name each field converts from), and
// "cases", v1 templates with the bytes the real conversion + json.Marshal
// produce. The cases.json argument is unused: cases are filled by reflection so
// that every field of every type is exercised.
package main

import (
	"encoding/json"
	"fmt"
	"os"
	"reflect"
	"strings"
	"time"

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/kubernetes/pkg/apis/core"
	corev1 "k8s.io/kubernetes/pkg/apis/core/v1"
)

type field struct {
	Key    string   `json:"k"`           // Go JSON key; "" = promoted (embedded)
	From   []string `json:"f"`           // v1 wire names; "^" = parent object; none = same object
	Type   *typ     `json:"t"`
	Omit   bool     `json:"o,omitempty"` // omitempty
	Always bool     `json:"a,omitempty"` // pointer the conversion always allocates
	Zero   bool     `json:"z,omitempty"` // omitzero
}

type typ struct {
	Kind string          `json:"kind"` // string bool int ptr list map struct raw
	Elem *typ            `json:"elem,omitempty"`
	Name string          `json:"name,omitempty"`
	Zero json.RawMessage `json:"zero,omitempty"`
}

var types = map[string][]field{}

var marshaler = reflect.TypeOf((*json.Marshaler)(nil)).Elem()

func wireName(f reflect.StructField) string {
	name, _, _ := strings.Cut(f.Tag.Get("json"), ",")
	return name
}

func describe(t, wire, parentWire reflect.Type) *typ {
	if t.Kind() != reflect.Pointer && (t.Implements(marshaler) || reflect.PointerTo(t).Implements(marshaler)) {
		zero, err := json.Marshal(reflect.New(t).Interface())
		if err != nil {
			panic(err)
		}
		return &typ{Kind: "raw", Name: t.String(), Zero: zero}
	}
	switch t.Kind() {
	case reflect.String:
		return &typ{Kind: "string"}
	case reflect.Bool:
		return &typ{Kind: "bool"}
	case reflect.Int, reflect.Int32, reflect.Int64:
		return &typ{Kind: "int"}
	case reflect.Pointer:
		return &typ{Kind: "ptr", Elem: describe(t.Elem(), wire.Elem(), parentWire)}
	case reflect.Slice:
		if t.Elem().Kind() == reflect.Uint8 {
			return &typ{Kind: "raw", Zero: json.RawMessage("null")}
		}
		return &typ{Kind: "list", Elem: describe(t.Elem(), wire.Elem(), nil)}
	case reflect.Map:
		return &typ{Kind: "map", Elem: describe(t.Elem(), wire.Elem(), nil)}
	case reflect.Struct:
		name := t.String()
		if _, ok := types[name]; !ok {
			types[name] = nil
			types[name] = fields(t, wire, parentWire)
		}
		return &typ{Kind: "struct", Name: name}
	}
	panic("unsupported kind " + t.String())
}

func fields(t, wire, parentWire reflect.Type) []field {
	var out []field
	for i := 0; i < t.NumField(); i++ {
		f := t.Field(i)
		if !f.IsExported() || f.Tag.Get("json") == "-" {
			continue
		}
		key := wireName(f)
		if key == "" && !f.Anonymous {
			key = f.Name
		}
		entry := field{Key: key, Omit: strings.Contains(f.Tag.Get("json"), "omitempty"), Zero: strings.Contains(f.Tag.Get("json"), "omitzero"), From: []string{}}
		w, ok := wire.FieldByName(f.Name)
		switch {
		case ok:
			if name := wireName(w); name != "" {
				entry.From = []string{name}
			}
		case parentWire != nil:
			// Convert_v1_PodSpec_To_core_PodSpec: host namespace fields.
			w, ok = parentWire.FieldByName(f.Name)
			if !ok {
				panic(fmt.Sprintf("no v1 source for %s.%s", t, f.Name))
			}
			entry.From = []string{"^" + wireName(w)}
		default:
			panic(fmt.Sprintf("no v1 source for %s.%s", t, f.Name))
		}
		var parent reflect.Type
		if t == reflect.TypeOf(core.PodSpec{}) && f.Name == "SecurityContext" {
			parent, entry.Always = wire, true
		}
		if t == reflect.TypeOf(core.PodSpec{}) && f.Name == "ServiceAccountName" {
			entry.From = append(entry.From, "serviceAccount")
		}
		entry.Type = describe(f.Type, w.Type, parent)
		out = append(out, entry)
	}
	return out
}

// fill sets every field: strings carry HTML characters json.Marshal escapes,
// pointers are allocated, slices and maps get one element. With zero set,
// pointers point at zero values and slices and maps are empty but non-nil.
func fill(v reflect.Value, zero bool) {
	switch v.Interface().(type) {
	case resource.Quantity:
		if !zero {
			v.Set(reflect.ValueOf(resource.MustParse("2Gi")))
		}
		return
	case intstr.IntOrString:
		if !zero {
			v.Set(reflect.ValueOf(intstr.FromString("http")))
		}
		return
	case metav1.Time:
		if !zero {
			v.Set(reflect.ValueOf(metav1.NewTime(time.Date(2020, 1, 2, 3, 4, 5, 0, time.UTC))))
		}
		return
	case metav1.FieldsV1:
		v.Set(reflect.ValueOf(metav1.FieldsV1{Raw: []byte(`{"f:a":{}}`)}))
		return
	}
	switch v.Kind() {
	case reflect.String:
		if !zero {
			v.SetString("a<b>&c")
		}
	case reflect.Bool:
		v.SetBool(!zero)
	case reflect.Int, reflect.Int32, reflect.Int64:
		if !zero {
			v.SetInt(7)
		}
	case reflect.Pointer:
		v.Set(reflect.New(v.Type().Elem()))
		fill(v.Elem(), zero)
	case reflect.Slice:
		if v.Type().Elem().Kind() == reflect.Uint8 {
			v.SetBytes([]byte("x"))
			return
		}
		n := 1
		if zero {
			n = 0
		}
		s := reflect.MakeSlice(v.Type(), n, n)
		if n == 1 {
			fill(s.Index(0), zero)
		}
		v.Set(s)
	case reflect.Map:
		m := reflect.MakeMap(v.Type())
		if !zero {
			k := reflect.New(v.Type().Key()).Elem()
			fill(k, zero)
			e := reflect.New(v.Type().Elem()).Elem()
			fill(e, zero)
			m.SetMapIndex(k, e)
		}
		v.Set(m)
	case reflect.Struct:
		for i := 0; i < v.NumField(); i++ {
			if v.Field(i).CanSet() {
				fill(v.Field(i), zero)
			}
		}
	}
}

type testCase struct {
	ID       string `json:"id"`
	V1       string `json:"v1"`
	Internal string `json:"internal"`
}

func run(id string, in *v1.PodTemplateSpec) testCase {
	wire, err := json.Marshal(in)
	if err != nil {
		panic(err)
	}
	return runWire(id, wire)
}

// runWire decodes the wire form as a request would, so the case holds only
// what survives serialization.
func runWire(id string, wire []byte) testCase {
	var decoded v1.PodTemplateSpec
	if err := json.Unmarshal(wire, &decoded); err != nil {
		panic(err)
	}
	var out core.PodTemplateSpec
	if err := corev1.Convert_v1_PodTemplateSpec_To_core_PodTemplateSpec(&decoded, &out, nil); err != nil {
		panic(err)
	}
	internal, err := json.Marshal(out)
	if err != nil {
		panic(err)
	}
	return testCase{ID: id, V1: string(wire), Internal: string(internal)}
}

func main() {
	root := describe(reflect.TypeOf(core.PodTemplateSpec{}), reflect.TypeOf(v1.PodTemplateSpec{}), nil)

	var empty, full, zeros v1.PodTemplateSpec
	fill(reflect.ValueOf(&full).Elem(), false)
	fill(reflect.ValueOf(&zeros).Elem(), true)
	alias := v1.PodTemplateSpec{Spec: v1.PodSpec{DeprecatedServiceAccount: "old"}}
	both := v1.PodTemplateSpec{Spec: v1.PodSpec{ServiceAccountName: "new", DeprecatedServiceAccount: "old"}}
	// json.Marshal omits an empty serviceAccountName, so write it by hand.
	emptyName := runWire("service-account-empty-name", []byte(`{"spec":{"containers":null,"serviceAccountName":"","serviceAccount":"old"}}`))

	// Quantities as a client may write them; decoding canonicalizes them.
	quantities := runWire("quantity-formats", []byte(`{"spec":{"containers":[{"name":"c","resources":{"requests":{"cpu":"1000m","memory":"1024Mi","ephemeral-storage":"0.5Gi"}}}]}}`))

	// A written-out zero time is zero (omitzero), and times print in UTC.
	zeroTime := runWire("zero-creation-timestamp", []byte(`{"metadata":{"creationTimestamp":"0001-01-01T00:00:00Z","deletionTimestamp":"0001-01-01T00:00:00Z"},"spec":{"containers":null}}`))
	offsetTime := runWire("offset-creation-timestamp", []byte(`{"metadata":{"creationTimestamp":"2020-01-02T04:04:05+01:00"},"spec":{"containers":null}}`))

	// IsZero looks at nanoseconds, so this is not the zero time.
	fractionalTime := runWire("fractional-first-second", []byte(`{"metadata":{"creationTimestamp":"0001-01-01T00:00:00.500Z"},"spec":{"containers":null}}`))

	err := json.NewEncoder(os.Stdout).Encode(map[string]any{
		"schema": map[string]any{"root": root.Name, "types": types},
		"cases":  []testCase{run("empty", &empty), run("full", &full), run("zeros", &zeros), run("service-account-alias", &alias), run("service-account-both", &both), emptyName, quantities, zeroTime, offsetTime, fractionalTime},
	})
	if err != nil {
		panic(err)
	}
}
