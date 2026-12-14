// Oracle: CRD schema validation on UPDATE, with ratcheting.
//
// Upstream: apiextensions-apiserver pkg/registry/customresource strategy.go
// (customResourceStrategy.ValidateUpdate builds
// common.NewCorrelatedObject(new, old, &model.Structural{...}) and passes
// validation.WithRatcheting) driving pkg/apiserver/validation
// (ValidateCustomResourceUpdate, RatchetingSchemaValidator).
// Usage: oracle <cases.json>; prints JSON to stdout.
package main

import (
	"encoding/json"
	"fmt"
	"os"
	"sort"

	apiextensions "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	structuralschema "k8s.io/apiextensions-apiserver/pkg/apiserver/schema"
	"k8s.io/apiextensions-apiserver/pkg/apiserver/schema/cel/model"
	"k8s.io/apiextensions-apiserver/pkg/apiserver/validation"
	kjson "k8s.io/apimachinery/pkg/util/json"
	"k8s.io/apiserver/pkg/cel/common"
)

type kase struct {
	ID     string          `json:"id"`
	Schema json.RawMessage `json:"schema"`
	Old    json.RawMessage `json:"old"`
	New    json.RawMessage `json:"new"`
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
	var oldObj, newObj interface{}
	if err := kjson.Unmarshal(c.Old, &oldObj); err != nil {
		panic(err)
	}
	if err := kjson.Unmarshal(c.New, &newObj); err != nil {
		panic(err)
	}
	sv, _, err := validation.NewSchemaValidator(&internal)
	if err != nil {
		r.Errors = append(r.Errors, "validator: "+err.Error())
		return
	}
	structural, err := structuralschema.NewStructural(&internal)
	if err != nil {
		r.Errors = append(r.Errors, "structural: "+err.Error())
		return
	}
	corr := common.NewCorrelatedObject(newObj, oldObj, &model.Structural{Structural: structural})
	for _, e := range validation.ValidateCustomResourceUpdate(nil, newObj, oldObj, sv, validation.WithRatcheting(corr)) {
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
