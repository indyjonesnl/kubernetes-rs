// Oracle: built-in admission plugins and the webhook predicates.
//
// Upstream (release-1.35):
//   staging/src/k8s.io/apiserver/pkg/admission/plugin/webhook/predicates/rules   Matcher.Matches
//   staging/src/k8s.io/apiserver/pkg/admission/plugin/webhook/predicates/object  Matcher.MatchObjectSelector
//   plugin/pkg/admission/defaulttolerationseconds   Plugin.Admit
//   plugin/pkg/admission/nodetaint                  Plugin.Admit
//   plugin/pkg/admission/alwayspullimages           Admit, Validate
//   plugin/pkg/admission/antiaffinity               Validate
//   plugin/pkg/admission/network/denyserviceexternalips  Validate
//   plugin/pkg/admission/limitranger                PodMutateLimitFunc, PodValidateLimitFunc,
//                                                   PersistentVolumeClaimValidateLimitFunc
//
// The real plugin objects are called with real admission.Attributes. Inputs are
// versioned (v1) JSON, converted to the internal types the plugins work on
// with the legacy scheme, exactly as the API server does after decoding.
// Usage: oracle <cases.json>; prints a JSON object keyed by case id.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"sort"

	admissionv1 "k8s.io/api/admissionregistration/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	utilerrors "k8s.io/apimachinery/pkg/util/errors"
	"k8s.io/apiserver/pkg/admission"
	"k8s.io/apiserver/pkg/admission/plugin/webhook/predicates/object"
	"k8s.io/apiserver/pkg/admission/plugin/webhook/predicates/rules"
	"k8s.io/kubernetes/pkg/api/legacyscheme"
	api "k8s.io/kubernetes/pkg/apis/core"
	_ "k8s.io/kubernetes/pkg/apis/core/install"
	"k8s.io/kubernetes/plugin/pkg/admission/alwayspullimages"
	"k8s.io/kubernetes/plugin/pkg/admission/antiaffinity"
	"k8s.io/kubernetes/plugin/pkg/admission/defaulttolerationseconds"
	"k8s.io/kubernetes/plugin/pkg/admission/limitranger"
	"k8s.io/kubernetes/plugin/pkg/admission/network/denyserviceexternalips"
	"k8s.io/kubernetes/plugin/pkg/admission/nodetaint"
	"k8s.io/apiserver/pkg/util/feature"
	"k8s.io/component-base/featuregate"
)

type tcase struct {
	ID        string          `json:"id"`
	Plugin    string          `json:"plugin"`
	Operation string          `json:"operation"`
	Resource  string          `json:"resource"`
	Group     string          `json:"group"`
	Version   string          `json:"version"`
	Subres    string          `json:"subresource"`
	Namespace string          `json:"namespace"`
	Rule      json.RawMessage `json:"rule"`
	Selector  json.RawMessage `json:"selector"`
	Object    json.RawMessage `json:"object"`
	OldObject json.RawMessage `json:"oldObject"`
	LimitRng  json.RawMessage `json:"limitRange"`
	Kind      string          `json:"kind"`
}

var _ = featuregate.Feature("")
var _ = feature.DefaultFeatureGate

func main() {
	data, err := os.ReadFile(os.Args[1])
	if err != nil {
		panic(err)
	}
	var cases []tcase
	if err := json.Unmarshal(data, &cases); err != nil {
		panic(err)
	}
	out := map[string]interface{}{}
	for _, c := range cases {
		if _, dup := out[c.ID]; dup {
			panic("duplicate case id " + c.ID)
		}
		out[c.ID] = run(c)
	}
	enc := json.NewEncoder(os.Stdout)
	if err := enc.Encode(out); err != nil {
		panic(err)
	}
}

// errView is the comparable shape of a plugin error: the API status when the
// error carries one, else a bare 500 with an empty reason (what
// ErrorToAPIStatus makes of an arbitrary error).
func errView(err error) interface{} {
	if err == nil {
		return nil
	}
	if s, ok := err.(apierrors.APIStatus); ok {
		st := s.Status()
		return map[string]interface{}{"message": st.Message, "code": st.Code, "reason": string(st.Reason)}
	}
	return map[string]interface{}{"message": err.Error(), "code": 500, "reason": ""}
}

// errList: the individual messages of an aggregate, sorted (the plugin walks
// Go maps, so their order is random), or the one error's message.
func errList(err error) []string {
	out := []string{}
	if err == nil {
		return out
	}
	if agg, ok := err.(utilerrors.Aggregate); ok {
		for _, e := range agg.Errors() {
			out = append(out, e.Error())
		}
	} else {
		out = append(out, err.Error())
	}
	sort.Strings(out)
	return out
}

func gvr(c tcase) schema.GroupVersionResource {
	v := c.Version
	if v == "" {
		v = "v1"
	}
	return schema.GroupVersionResource{Group: c.Group, Version: v, Resource: c.Resource}
}

func op(c tcase) admission.Operation {
	switch c.Operation {
	case "CREATE", "":
		return admission.Create
	case "UPDATE":
		return admission.Update
	case "DELETE":
		return admission.Delete
	case "CONNECT":
		return admission.Connect
	}
	panic("bad operation " + c.Operation)
}

// internal decodes versioned JSON into the internal object, no defaulting.
func internal(raw json.RawMessage, v1obj runtime.Object, into runtime.Object) runtime.Object {
	if len(raw) == 0 || string(raw) == "null" {
		return nil
	}
	if err := json.Unmarshal(raw, v1obj); err != nil {
		panic(err)
	}
	if err := legacyscheme.Scheme.Convert(v1obj, into, nil); err != nil {
		panic(err)
	}
	return into
}

func podOf(raw json.RawMessage) *api.Pod {
	o := internal(raw, &corev1.Pod{}, &api.Pod{})
	if o == nil {
		return nil
	}
	return o.(*api.Pod)
}

func attrs(c tcase, obj, old runtime.Object, kind string) admission.Attributes {
	name := ""
	if m, ok := obj.(metav1.Object); ok {
		name = m.GetName()
	}
	return admission.NewAttributesRecord(obj, old, schema.GroupVersionKind{Version: "v1", Kind: kind}, c.Namespace, name, gvr(c), c.Subres, op(c), nil, false, nil)
}

// v1pod converts an internal pod back to its versioned form.
func v1pod(p *api.Pod) *corev1.Pod {
	out := &corev1.Pod{}
	if err := legacyscheme.Scheme.Convert(p, out, nil); err != nil {
		panic(err)
	}
	return out
}

func run(c tcase) interface{} {
	ctx := context.Background()
	switch c.Plugin {
	case "rules":
		var rule admissionv1.RuleWithOperations
		if err := json.Unmarshal(c.Rule, &rule); err != nil {
			panic(err)
		}
		a := attrs(c, nil, nil, "")
		m := rules.Matcher{Rule: rule, Attr: a}
		return map[string]interface{}{"matches": m.Matches()}

	case "objectselector":
		var sel *metav1.LabelSelector
		if len(c.Selector) > 0 && string(c.Selector) != "null" {
			sel = &metav1.LabelSelector{}
			if err := json.Unmarshal(c.Selector, sel); err != nil {
				panic(err)
			}
		}
		var obj, old runtime.Object
		if len(c.Object) > 0 && string(c.Object) != "null" {
			obj = &corev1.Pod{}
			if err := json.Unmarshal(c.Object, obj); err != nil {
				panic(err)
			}
		}
		if len(c.OldObject) > 0 && string(c.OldObject) != "null" {
			old = &corev1.Pod{}
			if err := json.Unmarshal(c.OldObject, old); err != nil {
				panic(err)
			}
		}
		a := attrs(c, obj, old, "Pod")
		m := &object.Matcher{}
		ok, serr := m.MatchObjectSelector(selProvider{sel}, a)
		if serr != nil {
			return map[string]interface{}{"matches": ok, "error": errView(serr)}
		}
		return map[string]interface{}{"matches": ok, "error": nil}

	case "defaulttolerationseconds":
		p := podOf(c.Object)
		pl := defaulttolerationseconds.NewDefaultTolerationSeconds()
		pl.InspectFeatureGates(feature.DefaultFeatureGate)
		err := pl.Admit(ctx, attrs(c, p, nil, "Pod"), nil)
		return map[string]interface{}{"error": errView(err), "tolerations": v1pod(p).Spec.Tolerations}

	case "nodetaint":
		o := internal(c.Object, &corev1.Node{}, &api.Node{})
		n := o.(*api.Node)
		pl := nodetaint.NewPlugin()
		err := pl.Admit(ctx, attrs(c, n, nil, "Node"), nil)
		v := &corev1.Node{}
		if cerr := legacyscheme.Scheme.Convert(n, v, nil); cerr != nil {
			panic(cerr)
		}
		return map[string]interface{}{"error": errView(err), "taints": v.Spec.Taints}

	case "alwayspullimages":
		p := podOf(c.Object)
		old := podOf(c.OldObject)
		var oldObj runtime.Object
		if old != nil {
			oldObj = old
		}
		pl := alwayspullimages.NewAlwaysPullImages()
		// Validate sees the request as sent; Admit mutates a copy of it.
		verr := pl.Validate(ctx, attrs(c, p, oldObj, "Pod"), nil)
		m := p.DeepCopy()
		aerr := pl.Admit(ctx, attrs(c, m, oldObj, "Pod"), nil)
		mv := v1pod(m)
		return map[string]interface{}{
			"admit_error": errView(aerr), "validate_error": errView(verr),
			"pull_policies": pullPolicies(mv),
		}

	case "antiaffinity":
		p := podOf(c.Object)
		err := antiaffinity.NewInterPodAntiAffinity().Validate(ctx, attrs(c, p, nil, "Pod"), nil)
		return map[string]interface{}{"error": errView(err)}

	case "denyserviceexternalips":
		var obj, old runtime.Object
		if o := internal(c.Object, &corev1.Service{}, &api.Service{}); o != nil {
			obj = o
		}
		if o := internal(c.OldObject, &corev1.Service{}, &api.Service{}); o != nil {
			old = o
		}
		pl, err := denyserviceexternalipsNew()
		if err != nil {
			panic(err)
		}
		verr := pl.Validate(ctx, attrs(c, obj, old, "Service"), nil)
		return map[string]interface{}{"error": errView(verr)}

	case "limitranger.pod":
		// Admit mutates against every LimitRange, then Validate checks the
		// mutated pod (limitranger/admission.go:111-156).
		lr := limitRange(c.LimitRng)
		p := podOf(c.Object)
		merr := limitranger.PodMutateLimitFunc(lr, p)
		verr := limitranger.PodValidateLimitFunc(lr, p)
		return map[string]interface{}{
			"mutate_error": errView(merr), "accepted": verr == nil,
			"validate_errors": errList(verr), "pod": podResources(v1pod(p)),
		}

	case "limitranger.pvc":
		lr := limitRange(c.LimitRng)
		o := internal(c.Object, &corev1.PersistentVolumeClaim{}, &api.PersistentVolumeClaim{})
		err := limitranger.PersistentVolumeClaimValidateLimitFunc(lr, o.(*api.PersistentVolumeClaim))
		return map[string]interface{}{"errors": errList(err)}
	}
	panic("unknown plugin " + c.Plugin)
}

func denyserviceexternalipsNew() (admission.ValidationInterface, error) {
	plugins := admission.NewPlugins()
	denyserviceexternalips.Register(plugins)
	// The plugin type is unexported; the registry is the public way to get it.
	i, err := plugins.InitPlugin(denyserviceexternalips.PluginName, nil, admission.PluginInitializers{})
	if err != nil {
		return nil, err
	}
	return i.(admission.ValidationInterface), nil
}

func limitRange(raw json.RawMessage) *corev1.LimitRange {
	lr := &corev1.LimitRange{}
	if err := json.Unmarshal(raw, lr); err != nil {
		panic(err)
	}
	// A LimitRange reaches the plugin after API defaulting (Default ->
	// DefaultRequest, pkg/apis/core/v1/defaults.go SetDefaults_LimitRange).
	legacyscheme.Scheme.Default(lr)
	return lr
}

type selProvider struct{ sel *metav1.LabelSelector }

func (s selProvider) GetParsedObjectSelector() (labels.Selector, error) {
	return metav1.LabelSelectorAsSelector(s.sel)
}

func pullPolicies(p *corev1.Pod) map[string]interface{} {
	pol := func(cs []corev1.Container) []string {
		out := []string{}
		for _, c := range cs {
			out = append(out, string(c.ImagePullPolicy))
		}
		return out
	}
	eph := []string{}
	for _, c := range p.Spec.EphemeralContainers {
		eph = append(eph, string(c.ImagePullPolicy))
	}
	vols := []string{}
	for _, v := range p.Spec.Volumes {
		if v.Image != nil {
			vols = append(vols, string(v.Image.PullPolicy))
		}
	}
	return map[string]interface{}{
		"initContainers": pol(p.Spec.InitContainers), "containers": pol(p.Spec.Containers),
		"ephemeralContainers": eph, "volumes": vols,
	}
}

// podResources: the resources and annotations LimitRanger mutates.
func podResources(p *corev1.Pod) interface{} {
	res := func(cs []corev1.Container) []interface{} {
		out := []interface{}{}
		for _, c := range cs {
			out = append(out, map[string]interface{}{"name": c.Name, "resources": c.Resources})
		}
		return out
	}
	return map[string]interface{}{
		"annotations": p.Annotations, "initContainers": res(p.Spec.InitContainers),
		"containers": res(p.Spec.Containers), "podResources": p.Spec.Resources,
	}
}

var _ = fmt.Sprintf
