// Oracle: CRD OpenAPI publishing (v2 and v3).
//
// Upstream: apiextensions-apiserver pkg/controller/openapi/builder
// (BuildOpenAPIV2, BuildOpenAPIV3) with the options the openapi controller
// and the v3 controller pass (V2 / !V2, IncludeSelectableFields on).
// Usage: oracle <cases.json>; prints JSON to stdout.
package main

import (
	"encoding/json"
	"fmt"
	"os"
	"sort"

	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	"k8s.io/apiextensions-apiserver/pkg/controller/openapi/builder"
)

type kase struct {
	ID      string          `json:"id"`
	CRD     json.RawMessage `json:"crd"`
	Version string          `json:"version"`
	// Paths: also emit the generated paths (large); the schema cases leave it off.
	Paths bool `json:"paths"`
}

type side struct {
	Error string                     `json:"error,omitempty"`
	Kind  json.RawMessage            `json:"kind,omitempty"`
	List  json.RawMessage            `json:"list,omitempty"`
	Defs  []string                   `json:"definitions,omitempty"`
	Paths map[string]json.RawMessage `json:"paths,omitempty"`
	Info  json.RawMessage            `json:"info,omitempty"`
	// Params: the shared parameters the v2 builder hoists (deduplicateParameters).
	Params json.RawMessage            `json:"parameters,omitempty"`
	Others map[string]json.RawMessage `json:"otherDefinitions,omitempty"`
}

type result struct {
	ID string `json:"id"`
	V2 side   `json:"v2"`
	V3 side   `json:"v3"`
}

func gvkName(g, v, k string) string {
	parts := []string{}
	cur := ""
	for _, c := range g {
		if c == '.' {
			parts = append(parts, cur)
			cur = ""
		} else {
			cur += string(c)
		}
	}
	parts = append(parts, cur)
	for i, j := 0, len(parts)-1; i < j; i, j = i+1, j-1 {
		parts[i], parts[j] = parts[j], parts[i]
	}
	rg := ""
	for i, p := range parts {
		if i > 0 {
			rg += "."
		}
		rg += p
	}
	return fmt.Sprintf("%s.%s.%s", rg, v, k)
}

func fill(s *side, doc []byte, defsKey string, crd *apiextensionsv1.CustomResourceDefinition, version string, withPaths bool) {
	var top map[string]json.RawMessage
	if err := json.Unmarshal(doc, &top); err != nil {
		panic(err)
	}
	var defs map[string]json.RawMessage
	if defsKey == "components" {
		var comp map[string]json.RawMessage
		_ = json.Unmarshal(top["components"], &comp)
		_ = json.Unmarshal(comp["schemas"], &defs)
	} else {
		_ = json.Unmarshal(top["definitions"], &defs)
	}
	kind := gvkName(crd.Spec.Group, version, crd.Spec.Names.Kind)
	list := gvkName(crd.Spec.Group, version, crd.Spec.Names.ListKind)
	s.Kind = defs[kind]
	s.List = defs[list]
	for k := range defs {
		s.Defs = append(s.Defs, k)
	}
	sort.Strings(s.Defs)
	if withPaths {
		_ = json.Unmarshal(top["paths"], &s.Paths)
		s.Info = top["info"]
		s.Params = top["parameters"]
		s.Others = map[string]json.RawMessage{}
		for k, v := range defs {
			if k != kind && k != list {
				s.Others[k] = v
			}
		}
	}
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
		r := result{ID: c.ID}
		var crd apiextensionsv1.CustomResourceDefinition
		if err := json.Unmarshal(c.CRD, &crd); err != nil {
			panic(err)
		}
		v2, err := builder.BuildOpenAPIV2(&crd, c.Version, builder.Options{V2: true, IncludeSelectableFields: true})
		if err != nil {
			r.V2.Error = err.Error()
		} else {
			b, _ := json.Marshal(v2)
			fill(&r.V2, b, "definitions", &crd, c.Version, c.Paths)
		}
		v3, err := builder.BuildOpenAPIV3(&crd, c.Version, builder.Options{V2: false, IncludeSelectableFields: true})
		if err != nil {
			r.V3.Error = err.Error()
		} else {
			b, _ := json.Marshal(v3)
			fill(&r.V3, b, "components", &crd, c.Version, c.Paths)
		}
		out = append(out, r)
	}
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", " ")
	if err := enc.Encode(map[string]interface{}{"results": out}); err != nil {
		panic(err)
	}
}
