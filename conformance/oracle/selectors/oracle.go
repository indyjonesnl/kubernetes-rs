// Oracle: label and field selector parsing, normalisation and matching.
//
// Upstream: k8s.io/apimachinery/pkg/labels (Parse, Selector.String,
// Selector.Requirements, Selector.Matches) and k8s.io/apimachinery/pkg/fields
// (ParseSelector, Selector.String, Selector.Requirements, Selector.Matches).
// Usage: oracle <cases.json>; prints JSON to stdout.
package main

import (
	"encoding/json"
	"os"
	"sort"

	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/labels"
)

type input struct {
	LabelSets []map[string]string `json:"labelSets"`
	FieldSets []map[string]string `json:"fieldSets"`
	Cases     []struct {
		Kind     string `json:"kind"`
		Selector string `json:"selector"`
	} `json:"cases"`
}

type req struct {
	Key    string   `json:"key"`
	Op     string   `json:"op"`
	Values []string `json:"values"`
}

type result struct {
	Kind         string `json:"kind"`
	Selector     string `json:"selector"`
	OK           bool   `json:"ok"`
	Error        string `json:"error,omitempty"`
	String       string `json:"string,omitempty"`
	Requirements []req  `json:"requirements"`
	Matches      []bool `json:"matches"`
}

func main() {
	data, err := os.ReadFile(os.Args[1])
	if err != nil {
		panic(err)
	}
	var in input
	if err := json.Unmarshal(data, &in); err != nil {
		panic(err)
	}
	out := []result{}
	for _, c := range in.Cases {
		r := result{Kind: c.Kind, Selector: c.Selector, Requirements: []req{}, Matches: []bool{}}
		switch c.Kind {
		case "label":
			sel, err := labels.Parse(c.Selector)
			if err != nil {
				r.Error = err.Error()
				break
			}
			r.OK = true
			r.String = sel.String()
			reqs, _ := sel.Requirements()
			for _, q := range reqs {
				vals := q.Values().List()
				sort.Strings(vals)
				r.Requirements = append(r.Requirements, req{Key: q.Key(), Op: string(q.Operator()), Values: vals})
			}
			for _, s := range in.LabelSets {
				r.Matches = append(r.Matches, sel.Matches(labels.Set(s)))
			}
		case "field":
			sel, err := fields.ParseSelector(c.Selector)
			if err != nil {
				r.Error = err.Error()
				break
			}
			r.OK = true
			r.String = sel.String()
			for _, q := range sel.Requirements() {
				r.Requirements = append(r.Requirements, req{Key: q.Field, Op: string(q.Operator), Values: []string{q.Value}})
			}
			for _, s := range in.FieldSets {
				r.Matches = append(r.Matches, sel.Matches(fields.Set(s)))
			}
		default:
			panic("unknown kind " + c.Kind)
		}
		out = append(out, r)
	}
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", " ")
	if err := enc.Encode(out); err != nil {
		panic(err)
	}
}
