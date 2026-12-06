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
	"fmt"
	"os"

	certsv1beta1 "k8s.io/api/certificates/v1beta1"
	corev1 "k8s.io/api/core/v1"
	resourceapi "k8s.io/api/resource/v1"
	storagev1 "k8s.io/api/storage/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/selection"
	"k8s.io/apiserver/pkg/authentication/user"
	"k8s.io/apiserver/pkg/authorization/authorizer"
	utilfeature "k8s.io/apiserver/pkg/util/feature"
	certsv1beta1informers "k8s.io/client-go/informers/certificates/v1beta1"
	corev1informers "k8s.io/client-go/informers/core/v1"
	resourceinformers "k8s.io/client-go/informers/resource/v1"
	storageinformers "k8s.io/client-go/informers/storage/v1"
	"k8s.io/client-go/tools/cache"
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

// Step is one informer event replayed through the REAL graph populator
// (node.AddGraphEventHandlers): kind pod|pv|va|slice|pcr, op add|update|delete.
type Step struct {
	Kind string          `json:"kind"`
	Op   string          `json:"op"`
	Old  json.RawMessage `json:"old,omitempty"`
	Obj  json.RawMessage `json:"obj"`
}

type Case struct {
	Steps       []Step                       `json:"steps"`
	PCRGate     bool                         `json:"pcrGate"`
	Rules       bool                         `json:"rules"`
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
	// RulesFor (only when the case asks): node_authorizer.go:101.
	RulesIncomplete bool   `json:"rulesIncomplete,omitempty"`
	RulesError      string `json:"rulesError,omitempty"`
}

// captor is a SharedIndexInformer whose only job is to hand the populator's
// event handler back to us, so steps drive the real handlers synchronously.
type captor struct {
	cache.SharedIndexInformer
	h cache.ResourceEventHandler
}

type synced struct{}

func (synced) HasSynced() bool { return true }

func (c *captor) AddEventHandler(h cache.ResourceEventHandler) (cache.ResourceEventHandlerRegistration, error) {
	c.h = h
	return synced{}, nil
}

type podInf struct {
	corev1informers.PodInformer
	c *captor
}

func (p podInf) Informer() cache.SharedIndexInformer { return p.c }

type pvInf struct {
	corev1informers.PersistentVolumeInformer
	c *captor
}

func (p pvInf) Informer() cache.SharedIndexInformer { return p.c }

type vaInf struct {
	storageinformers.VolumeAttachmentInformer
	c *captor
}

func (p vaInf) Informer() cache.SharedIndexInformer { return p.c }

type sliceInf struct {
	resourceinformers.ResourceSliceInformer
	c *captor
}

func (p sliceInf) Informer() cache.SharedIndexInformer { return p.c }

type pcrInf struct {
	certsv1beta1informers.PodCertificateRequestInformer
	c *captor
}

func (p pcrInf) Informer() cache.SharedIndexInformer { return p.c }

func decode(kind string, raw json.RawMessage) interface{} {
	if len(raw) == 0 {
		return nil
	}
	var o interface{}
	switch kind {
	case "pod":
		o = &corev1.Pod{}
	case "pv":
		o = &corev1.PersistentVolume{}
	case "va":
		o = &storagev1.VolumeAttachment{}
	case "slice":
		o = &resourceapi.ResourceSlice{}
	case "pcr":
		o = &certsv1beta1.PodCertificateRequest{}
	default:
		panic("kind " + kind)
	}
	if err := json.Unmarshal(raw, o); err != nil {
		panic(err)
	}
	return o
}

func replay(g *node.Graph, steps []Step) {
	pods, pvs, vas, slices, pcrs := &captor{}, &captor{}, &captor{}, &captor{}, &captor{}
	node.AddGraphEventHandlers(g, nil, podInf{c: pods}, pvInf{c: pvs}, vaInf{c: vas}, sliceInf{c: slices}, pcrInf{c: pcrs})
	by := map[string]*captor{"pod": pods, "pv": pvs, "va": vas, "slice": slices, "pcr": pcrs}
	for _, st := range steps {
		h := by[st.Kind].h
		obj := decode(st.Kind, st.Obj)
		switch st.Op {
		case "add":
			h.OnAdd(obj, false)
		case "update":
			h.OnUpdate(decode(st.Kind, st.Old), obj)
		case "delete":
			h.OnDelete(obj)
		default:
			panic(fmt.Sprintf("op %s", st.Op))
		}
	}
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
	replay(g, c.Steps)
	if c.PCRGate {
		if err := utilfeature.DefaultMutableFeatureGate.Set("PodCertificateRequest=true"); err != nil {
			panic(err)
		}
	} else if err := utilfeature.DefaultMutableFeatureGate.Set("PodCertificateRequest=false"); err != nil {
		panic(err)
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
	if c.Rules {
		_, _, inc, rerr := authz.RulesFor(context.Background(), &user.DefaultInfo{Name: c.User, Groups: c.Groups}, a.Namespace)
		o.RulesIncomplete = inc
		if rerr != nil {
			o.RulesError = rerr.Error()
		}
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
