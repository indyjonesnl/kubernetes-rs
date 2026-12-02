// Node authorizer oracle: the real plugin/pkg/auth/authorizer/node
// NodeAuthorizer (graph + static bootstrappolicy.NodeRules()) with default
// feature gates. The graph is fed through the exported Graph methods exactly
// as the graph populator's add handlers do (graph_populator.go: a pod with no
// node is skipped; an attachment is its name + spec.nodeName). Per case: the
// decision and the reason text.
package main

import (
	"context"
	"encoding/json"
	"os"

	corev1 "k8s.io/api/core/v1"
	resourceapi "k8s.io/api/resource/v1"
	storagev1 "k8s.io/api/storage/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/selection"
	"k8s.io/apiserver/pkg/authentication/user"
	"k8s.io/apiserver/pkg/authorization/authorizer"
	"k8s.io/kubernetes/pkg/auth/nodeidentifier"
	"k8s.io/kubernetes/plugin/pkg/auth/authorizer/node"
	"k8s.io/kubernetes/plugin/pkg/auth/authorizer/rbac/bootstrappolicy"
)

type Sel struct {
	Field string `json:"field"`
	Op    string `json:"op"`
	Value string `json:"value"`
}

type Attrs struct {
	Verb             string `json:"verb"`
	APIGroup         string `json:"apiGroup"`
	APIVersion       string `json:"apiVersion"`
	Resource         string `json:"resource"`
	Subresource      string `json:"subresource"`
	Name             string `json:"name"`
	Namespace        string `json:"namespace"`
	Path             string `json:"path"`
	ResourceRequest  bool   `json:"resourceRequest"`
	FieldSelector    []Sel  `json:"fieldSelector"`
	FieldSelectorErr string `json:"fieldSelectorErr"`
}

type Case struct {
	ID          string                       `json:"id"`
	Pods        []corev1.Pod                 `json:"pods"`
	PVs         []corev1.PersistentVolume    `json:"pvs"`
	Attachments []storagev1.VolumeAttachment `json:"attachments"`
	Slices      []resourceapi.ResourceSlice  `json:"slices"`
	User        string                       `json:"user"`
	Groups      []string                     `json:"groups"`
	Attrs       Attrs                        `json:"attrs"`
}

type Out struct {
	ID       string `json:"id"`
	Decision string `json:"decision"`
	Reason   string `json:"reason"`
	Error    string `json:"error,omitempty"`
}

func run(c Case) Out {
	g := node.NewGraph()
	for i := range c.Pods {
		if len(c.Pods[i].Spec.NodeName) > 0 { // graphPopulator.updatePod
			g.AddPod(&c.Pods[i])
		}
	}
	for i := range c.PVs {
		g.AddPV(&c.PVs[i])
	}
	for i := range c.Attachments {
		g.AddVolumeAttachment(c.Attachments[i].Name, c.Attachments[i].Spec.NodeName)
	}
	for i := range c.Slices {
		nn := "" // graphPopulator.addResourceSlice: ptr.Deref(NodeName, "")
		if c.Slices[i].Spec.NodeName != nil {
			nn = *c.Slices[i].Spec.NodeName
		}
		g.AddResourceSlice(c.Slices[i].Name, nn)
	}
	authz := node.NewAuthorizer(g, nodeidentifier.NewDefaultNodeIdentifier(), bootstrappolicy.NodeRules())

	a := c.Attrs
	rec := authorizer.AttributesRecord{
		User:            &user.DefaultInfo{Name: c.User, Groups: c.Groups},
		Verb:            a.Verb,
		Namespace:       a.Namespace,
		APIGroup:        a.APIGroup,
		APIVersion:      a.APIVersion,
		Resource:        a.Resource,
		Subresource:     a.Subresource,
		Name:            a.Name,
		ResourceRequest: a.ResourceRequest,
		Path:            a.Path,
	}
	for _, s := range a.FieldSelector {
		op := selection.Equals
		if s.Op == "!=" {
			op = selection.NotEquals
		}
		rec.FieldSelectorRequirements = append(rec.FieldSelectorRequirements, fields.Requirement{Field: s.Field, Operator: op, Value: s.Value})
	}
	if a.FieldSelectorErr != "" {
		rec.FieldSelectorParsingErr = &parseErr{a.FieldSelectorErr}
	}
	d, reason, err := authz.Authorize(context.Background(), rec)
	o := Out{ID: c.ID, Reason: reason}
	switch d {
	case authorizer.DecisionAllow:
		o.Decision = "allow"
	case authorizer.DecisionDeny:
		o.Decision = "deny"
	default:
		o.Decision = "noopinion"
	}
	if err != nil {
		o.Error = err.Error()
	}
	return o
}

type parseErr struct{ s string }

func (p *parseErr) Error() string { return p.s }

func main() {
	b, err := os.ReadFile(os.Args[1])
	if err != nil {
		panic(err)
	}
	var cases []Case
	if err := json.Unmarshal(b, &cases); err != nil {
		panic(err)
	}
	out := make([]Out, 0, len(cases))
	for _, c := range cases {
		out = append(out, run(c))
	}
	e := json.NewEncoder(os.Stdout)
	e.SetIndent("", " ")
	if err := e.Encode(out); err != nil {
		panic(err)
	}
}
