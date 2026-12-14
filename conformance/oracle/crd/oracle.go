// Oracle: CRD structural schema behaviour.
//
// Upstream: apiextensions-apiserver pkg/apiserver/schema (NewStructural),
// schema/pruning (PruneWithOptions), schema/defaulting (Default,
// PruneNonNullableNullsWithoutDefaults), schema/listtype
// (ValidateListSetsAndMaps) and pkg/apiserver/validation
// (NewSchemaValidator, ValidateCustomResource).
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
	"k8s.io/apiextensions-apiserver/pkg/apiserver/schema/defaulting"
	"k8s.io/apiextensions-apiserver/pkg/apiserver/schema/listtype"
	"k8s.io/apiextensions-apiserver/pkg/apiserver/schema/pruning"
	"k8s.io/apiextensions-apiserver/pkg/apiserver/validation"
	kjson "k8s.io/apimachinery/pkg/util/json"
)

type kase struct {
	ID     string          `json:"id"`
	Schema json.RawMessage `json:"schema"`
	Object json.RawMessage `json:"object"`
	Root   bool            `json:"root"`
}

type result struct {
	ID         string      `json:"id"`
	OK         bool        `json:"ok"`
	Error      string      `json:"error,omitempty"`
	Pruned     interface{} `json:"pruned,omitempty"`
	PrunedPath []string    `json:"prunedPaths,omitempty"`
	Defaulted  interface{} `json:"defaulted,omitempty"`
	NullPruned interface{} `json:"nullPruned,omitempty"`
	ListType   []string    `json:"listType"`
	Validation []string    `json:"validation"`
}

func decode(raw json.RawMessage) interface{} {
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
		r := result{ID: c.ID, ListType: []string{}, Validation: []string{}}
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
		r.OK = true
		obj := decode(c.Object)
		{
			o := decode(c.Object)
			paths := pruning.PruneWithOptions(o, s, c.Root, structuralschema.UnknownFieldPathOptions{TrackUnknownFieldPaths: true})
			sort.Strings(paths)
			r.Pruned = o
			r.PrunedPath = paths
		}
		{
			o := decode(c.Object)
			defaulting.Default(o, s)
			r.Defaulted = o
		}
		{
			o := decode(c.Object)
			defaulting.PruneNonNullableNullsWithoutDefaults(o, s)
			r.NullPruned = o
		}
		if m, ok := obj.(map[string]interface{}); ok {
			for _, e := range listtype.ValidateListSetsAndMaps(nil, s, m) {
				r.ListType = append(r.ListType, e.Error())
			}
		}
		if sv, _, err := validation.NewSchemaValidator(&internal); err == nil {
			for _, e := range validation.ValidateCustomResource(nil, obj, sv) {
				r.Validation = append(r.Validation, e.Error())
			}
		} else {
			r.Validation = append(r.Validation, "validator: "+err.Error())
		}
		sort.Strings(r.Validation)
		out = append(out, r)
	}
	b, _ := json.Marshal(out)
	fmt.Println(string(b))
}
