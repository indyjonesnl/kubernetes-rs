// Oracle: CRD x-kubernetes-validations (CEL) evaluation.
//
// Upstream: apiextensions-apiserver pkg/apiserver/schema/cel
// (NewValidator, Validator.Validate with WithRatcheting).
// Usage: oracle <cases.json>; prints JSON to stdout.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"sort"

	apiextensions "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	structuralschema "k8s.io/apiextensions-apiserver/pkg/apiserver/schema"
	"k8s.io/apiextensions-apiserver/pkg/apiserver/schema/cel"
	"k8s.io/apiextensions-apiserver/pkg/apiserver/schema/cel/model"
	kjson "k8s.io/apimachinery/pkg/util/json"
	"k8s.io/apimachinery/pkg/util/validation/field"
	celconfig "k8s.io/apiserver/pkg/apis/cel"
	"k8s.io/apiserver/pkg/cel/common"
	"k8s.io/apiserver/pkg/warning"
)

type kase struct {
	ID     string          `json:"id"`
	Schema json.RawMessage `json:"schema"`
	Object json.RawMessage `json:"object"`
	Old    json.RawMessage `json:"oldObject"`
	Root   bool            `json:"root"`
	Budget int64           `json:"budget"`
}

type result struct {
	ID        string   `json:"id"`
	OK        bool     `json:"ok"`
	Error     string   `json:"error,omitempty"`
	Errors    []string `json:"errors"`
	Warnings  []string `json:"warnings"`
	Remaining int64    `json:"remainingBudget"`
}

type recorder struct{ w []string }

func (r *recorder) AddWarning(agent, text string) { r.w = append(r.w, text) }

func decode(raw json.RawMessage) interface{} {
	if len(raw) == 0 {
		return nil
	}
	var v interface{}
	if err := kjson.Unmarshal(raw, &v); err != nil {
		panic(err)
	}
	return v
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
		r := result{ID: c.ID, Errors: []string{}, Warnings: []string{}}
		var v1 apiextensionsv1.JSONSchemaProps
		if err := json.Unmarshal(c.Schema, &v1); err != nil {
			panic(err)
		}
		var internal apiextensions.JSONSchemaProps
		if err := apiextensionsv1.Convert_v1_JSONSchemaProps_To_apiextensions_JSONSchemaProps(&v1, &internal, nil); err != nil {
			r.Error = "convert: " + err.Error()
			out = append(out, r)
			continue
		}
		s, err := structuralschema.NewStructural(&internal)
		if err != nil {
			r.Error = err.Error()
			out = append(out, r)
			continue
		}
		v := cel.NewValidator(s, c.Root, celconfig.PerCallLimit)
		if v == nil {
			// No rules: upstream builds no validator, nothing is charged.
			r.OK = true
			r.Remaining = c.Budget
			if r.Remaining == 0 {
				r.Remaining = celconfig.RuntimeCELCostBudget
			}
			out = append(out, r)
			continue
		}
		r.OK = true
		obj, old := decode(c.Object), decode(c.Old)
		budget := c.Budget
		if budget == 0 {
			budget = celconfig.RuntimeCELCostBudget
		}
		rec := &recorder{}
		ctx := warning.WithWarningRecorder(context.TODO(), rec)
		var opts []cel.Option
		if old != nil {
			opts = append(opts, cel.WithRatcheting(common.NewCorrelatedObject(obj, old, &model.Structural{Structural: s})))
		}
		var errs field.ErrorList
		errs, r.Remaining = v.Validate(ctx, field.NewPath("root"), s, obj, old, budget, opts...)
		for _, e := range errs {
			r.Errors = append(r.Errors, e.Error())
		}
		if rec.w != nil {
			r.Warnings = rec.w
		}
		sort.Strings(r.Errors)
		sort.Strings(r.Warnings)
		out = append(out, r)
	}
	b, _ := json.Marshal(out)
	fmt.Println(string(b))
}
