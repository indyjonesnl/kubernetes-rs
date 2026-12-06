// Oracle: per-resource field selector support.
//
// Upstream:
//   - Scheme.ConvertFieldLabel (the per-GVK AddFieldLabelConversionFunc
//     whitelist: pkg/apis/*/*/conversion.go). Yields "field label not supported"
//     and aliases such as spec.host -> spec.nodeName.
//   - Each registry strategy's GetAttrs (ToSelectableFields), the flat
//     fields.Set that selectors are evaluated against.
//
// Usage: oracle <cases.json>; prints JSON to stdout.
package main

import (
	"encoding/json"
	"fmt"
	"os"

	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/kubernetes/pkg/api/legacyscheme"
	_ "k8s.io/kubernetes/pkg/apis/apps/install"
	_ "k8s.io/kubernetes/pkg/apis/batch/install"
	_ "k8s.io/kubernetes/pkg/apis/certificates/install"
	_ "k8s.io/kubernetes/pkg/apis/coordination/install"
	_ "k8s.io/kubernetes/pkg/apis/core/install"
	_ "k8s.io/kubernetes/pkg/apis/events/install"
	_ "k8s.io/kubernetes/pkg/apis/resource/install"
	"k8s.io/kubernetes/pkg/registry/apps/replicaset"
	"k8s.io/kubernetes/pkg/registry/batch/job"
	csrregistry "k8s.io/kubernetes/pkg/registry/certificates/certificates"
	"k8s.io/kubernetes/pkg/registry/coordination/leasecandidate"
	"k8s.io/kubernetes/pkg/registry/core/configmap"
	"k8s.io/kubernetes/pkg/registry/core/event"
	"k8s.io/kubernetes/pkg/registry/core/namespace"
	"k8s.io/kubernetes/pkg/registry/core/node"
	"k8s.io/kubernetes/pkg/registry/core/persistentvolume"
	"k8s.io/kubernetes/pkg/registry/core/persistentvolumeclaim"
	"k8s.io/kubernetes/pkg/registry/core/pod"
	"k8s.io/kubernetes/pkg/registry/core/replicationcontroller"
	"k8s.io/kubernetes/pkg/registry/core/secret"
	"k8s.io/kubernetes/pkg/registry/core/service"
	"k8s.io/kubernetes/pkg/registry/resource/resourceclaim"
	"k8s.io/kubernetes/pkg/registry/resource/resourceclaimtemplate"
	"k8s.io/kubernetes/pkg/registry/resource/resourceslice"
)

type gvk struct {
	Group   string `json:"group"`
	Version string `json:"version"`
	Kind    string `json:"kind"`
}

type input struct {
	Labels []struct {
		gvk
		Label string `json:"label"`
	} `json:"labels"`
	Objects []struct {
		gvk
		Name   string          `json:"name"`
		Object json.RawMessage `json:"object"`
	} `json:"objects"`
}

type labelResult struct {
	gvk
	Label    string `json:"label"`
	OK       bool   `json:"ok"`
	Error    string `json:"error,omitempty"`
	Resolved string `json:"resolved,omitempty"`
}

type objResult struct {
	gvk
	Name   string            `json:"name"`
	OK     bool              `json:"ok"`
	Error  string            `json:"error,omitempty"`
	Fields map[string]string `json:"fields,omitempty"`
}

var getAttrs = map[string]func(runtime.Object) (labels.Set, fields.Set, error){
	"Pod":                       pod.GetAttrs,
	"Node":                      node.GetAttrs,
	"Event":                     event.GetAttrs,
	"ReplicationController":     replicationcontroller.GetAttrs,
	"ReplicaSet":                replicaset.GetAttrs,
	"Job":                       job.GetAttrs,
	"Namespace":                 namespace.GetAttrs,
	"Secret":                    secret.GetAttrs,
	"Service":                   service.GetAttrs,
	"PersistentVolume":          persistentvolume.GetAttrs,
	"PersistentVolumeClaim":     persistentvolumeclaim.GetAttrs,
	"ConfigMap":                 configmap.GetAttrs,
	"CertificateSigningRequest": csrregistry.GetAttrs,
	"LeaseCandidate":            leasecandidate.GetAttrs,
	"ResourceClaim":             resourceclaim.GetAttrs,
	"ResourceClaimTemplate":     resourceclaimtemplate.GetAttrs,
	"ResourceSlice":             resourceslice.GetAttrs,
}

func main() {
	raw, err := os.ReadFile(os.Args[1])
	if err != nil {
		panic(err)
	}
	var in input
	if err := json.Unmarshal(raw, &in); err != nil {
		panic(err)
	}
	out := struct {
		Labels  []labelResult `json:"labels"`
		Objects []objResult   `json:"objects"`
	}{Labels: []labelResult{}, Objects: []objResult{}}

	for _, c := range in.Labels {
		r := labelResult{gvk: c.gvk, Label: c.Label}
		g := schema.GroupVersionKind{Group: c.Group, Version: c.Version, Kind: c.Kind}
		l, _, err := legacyscheme.Scheme.ConvertFieldLabel(g, c.Label, "v")
		if err != nil {
			r.Error = err.Error()
		} else {
			r.OK, r.Resolved = true, l
		}
		out.Labels = append(out.Labels, r)
	}

	for _, c := range in.Objects {
		r := objResult{gvk: c.gvk, Name: c.Name}
		fn, ok := getAttrs[c.Kind]
		if !ok {
			r.Error = "no GetAttrs for " + c.Kind
			out.Objects = append(out.Objects, r)
			continue
		}
		versioned, _, err := legacyscheme.Codecs.UniversalDeserializer().Decode(c.Object, nil, nil)
		if err != nil {
			r.Error = "decode: " + err.Error()
			out.Objects = append(out.Objects, r)
			continue
		}
		internal, err := legacyscheme.Scheme.ConvertToVersion(versioned, schema.GroupVersion{Group: c.Group, Version: runtime.APIVersionInternal})
		if err != nil {
			r.Error = "convert: " + err.Error()
			out.Objects = append(out.Objects, r)
			continue
		}
		_, f, err := fn(internal)
		if err != nil {
			r.Error = err.Error()
		} else {
			r.OK, r.Fields = true, map[string]string(f)
		}
		out.Objects = append(out.Objects, r)
	}
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", " ")
	if err := enc.Encode(out); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
