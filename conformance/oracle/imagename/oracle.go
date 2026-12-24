// Oracle: image reference parsing.
//
// Upstream: pkg/util/parsers ParseImageName.
// Usage: oracle <cases.json>; prints JSON to stdout.
package main

import (
	"encoding/json"
	"os"

	"k8s.io/kubernetes/pkg/util/parsers"
)

type result struct {
	Image  string `json:"image"`
	OK     bool   `json:"ok"`
	Error  string `json:"error"`
	Repo   string `json:"repo"`
	Tag    string `json:"tag"`
	Digest string `json:"digest"`
}

func main() {
	data, err := os.ReadFile(os.Args[1])
	if err != nil {
		panic(err)
	}
	var images []string
	if err := json.Unmarshal(data, &images); err != nil {
		panic(err)
	}
	out := []result{}
	for _, image := range images {
		r := result{Image: image}
		repo, tag, digest, err := parsers.ParseImageName(image)
		if err != nil {
			r.Error = err.Error()
		} else {
			r.OK, r.Repo, r.Tag, r.Digest = true, repo, tag, digest
		}
		out = append(out, r)
	}
	if err := json.NewEncoder(os.Stdout).Encode(out); err != nil {
		panic(err)
	}
}
