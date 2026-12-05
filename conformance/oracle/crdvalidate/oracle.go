// Oracle: CRD schema validation error lists.
//
// Upstream: apiextensions-apiserver pkg/apiserver/validation
// (NewSchemaValidator, ValidateCustomResource) over kube-openapi
// pkg/validation/validate. Prints the full field.ErrorList text per case.
// Usage: oracle <cases.json>; prints JSON to stdout.
package main

import (
	"encoding/json"
	"fmt"
	"os"
	"sort"

	apiextensions "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	"k8s.io/apiextensions-apiserver/pkg/apiserver/validation"
	kjson "k8s.io/apimachinery/pkg/util/json"
)

type kase struct {
	ID     string          `json:"id"`
	Schema json.RawMessage `json:"schema"`
	Object json.RawMessage `json:"object"`
}

type result struct {
	ID     string   `json:"id"`
	Errors []string `json:"errors"`
	Panic  string   `json:"panic,omitempty"`
}

func run(c kase) (r result) {
	r = result{ID: c.ID, Errors: []string{}}
	defer func() {
		if p := recover(); p != nil {
			r.Panic = fmt.Sprint(p)
		}
	}()
	var v1 apiextensionsv1.JSONSchemaProps
	if err := json.Unmarshal(c.Schema, &v1); err != nil {
		panic(err)
	}
	var internal apiextensions.JSONSchemaProps
	if err := apiextensionsv1.Convert_v1_JSONSchemaProps_To_apiextensions_JSONSchemaProps(&v1, &internal, nil); err != nil {
		panic(err)
	}
	var obj interface{}
	if err := kjson.Unmarshal(c.Object, &obj); err != nil {
		panic(err)
	}
	sv, _, err := validation.NewSchemaValidator(&internal)
	if err != nil {
		r.Errors = append(r.Errors, "validator: "+err.Error())
		return
	}
	for _, e := range validation.ValidateCustomResource(nil, obj, sv) {
		r.Errors = append(r.Errors, e.Error())
	}
	sort.Strings(r.Errors)
	return
}

func main() {
	data, _ := os.ReadFile(os.Args[1])
	var in struct {
		Cases []kase `json:"cases"`
	}
	if err := json.Unmarshal(data, &in); err != nil {
		panic(err)
	}
	out := []result{}
	for _, c := range in.Cases {
		out = append(out, run(c))
	}
	b, _ := json.Marshal(out)
	fmt.Println(string(b))
}
