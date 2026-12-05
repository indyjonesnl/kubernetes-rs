// Field-manager oracle: drives the REAL upstream
// k8s.io/apimachinery/pkg/util/managedfields FieldManager
// (NewDefaultFieldManager / NewDefaultCRDFieldManager, structured-merge-diff
// underneath) with the step sequences in cases.json.
//
// The object is held as the server holds it between requests: after a write
// that created the object the harness stamps metadata.uid (BeforeCreate), and
// an update body inherits the live uid.
package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"regexp"
	"sort"
	"strings"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	"k8s.io/apiextensions-apiserver/pkg/controller/openapi/builder"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/util/managedfields"
	apiopenapi "k8s.io/apiserver/pkg/endpoints/openapi"
	genericapiserver "k8s.io/apiserver/pkg/server"
	builder3 "k8s.io/kube-openapi/pkg/builder3"
	"k8s.io/kube-openapi/pkg/spec3"
	openapiutil "k8s.io/kube-openapi/pkg/util"
	"k8s.io/kube-openapi/pkg/validation/spec"
	"k8s.io/kubernetes/pkg/api/legacyscheme"
	generatedopenapi "k8s.io/kubernetes/pkg/generated/openapi"
	"sigs.k8s.io/structured-merge-diff/v6/fieldpath"

	_ "k8s.io/kubernetes/pkg/apis/apps/install"
	_ "k8s.io/kubernetes/pkg/apis/batch/install"
	_ "k8s.io/kubernetes/pkg/apis/core/install"
)

type Step struct {
	Op      string                 `json:"op"` // create | update | apply
	Manager string                 `json:"manager"`
	Force   bool                   `json:"force"`
	Object  map[string]interface{} `json:"object"`
}

type Case struct {
	Name        string                 `json:"name"`
	APIVersion  string                 `json:"apiVersion"`
	Kind        string                 `json:"kind"`
	Subresource string                 `json:"subresource"`
	Schema      string                 `json:"schema"` // builtin | crd | deduced
	CRD         map[string]interface{} `json:"crd"`
	// ResetFields: apiVersion -> list of field paths (each a list of names).
	ResetFields map[string][][]string `json:"resetFields"`
	SameSecond  bool                  `json:"sameSecond"`
	Steps       []Step                `json:"steps"`
}

type Cause struct {
	Type    string `json:"type"`
	Message string `json:"message"`
	Field   string `json:"field"`
}

type Err struct {
	Code    int32   `json:"code"`
	Reason  string  `json:"reason"`
	Message string  `json:"message"`
	Causes  []Cause `json:"causes"`
}

type StepOut struct {
	OK      bool                     `json:"ok"`
	Err     *Err                     `json:"err,omitempty"`
	Managed []map[string]interface{} `json:"managed"`
	Object  map[string]interface{}   `json:"object,omitempty"`
}

type CaseOut struct {
	Name  string    `json:"name"`
	Steps []StepOut `json:"steps"`
}

// fakes of internal/testing (not importable from here).
type fakeConvertor struct{}

func (fakeConvertor) Convert(in, out, context interface{}) error { return nil }
func (fakeConvertor) ConvertToVersion(in runtime.Object, _ runtime.GroupVersioner) (runtime.Object, error) {
	return in, nil
}
func (fakeConvertor) ConvertFieldLabel(_ schema.GroupVersionKind, _, _ string) (string, string, error) {
	return "", "", fmt.Errorf("not implemented")
}

type fakeDefaulter struct{}

func (fakeDefaulter) Default(in runtime.Object) {}

type fakeCreater struct{}

func (fakeCreater) New(gvk schema.GroupVersionKind) (runtime.Object, error) {
	u := unstructured.Unstructured{Object: map[string]interface{}{}}
	u.SetAPIVersion(gvk.GroupVersion().String())
	u.SetKind(gvk.Kind)
	return &u, nil
}

var rfc3339 = regexp.MustCompile(`\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z`)

// staticSpec builds the OpenAPI models the way genericapiserver.getOpenAPIModels
// does (genericapiserver.go:1033-1066), for the kinds the cases use.
func staticSpec() map[string]*spec.Schema {
	namer := apiopenapi.NewDefinitionNamer(legacyscheme.Scheme)
	cfg := genericapiserver.DefaultOpenAPIV3Config(generatedopenapi.GetOpenAPIDefinitions, namer)
	names := []string{}
	for _, o := range []runtime.Object{
		&corev1.Pod{}, &corev1.ConfigMap{}, &corev1.Service{}, &corev1.Secret{},
		&corev1.Node{}, &corev1.Endpoints{}, &corev1.Namespace{},
		&appsv1.Deployment{}, &appsv1.StatefulSet{}, &batchv1.Job{},
	} {
		names = append(names, openapiutil.GetCanonicalTypeName(o))
	}
	s, err := builder3.BuildOpenAPIDefinitionsForResources(cfg, names...)
	if err != nil {
		panic(err)
	}
	return s
}

func typeConverterFor(c Case, static map[string]*spec.Schema, gvk schema.GroupVersionKind) (managedfields.TypeConverter, bool, error) {
	switch c.Schema {
	case "builtin":
		tc, err := managedfields.NewTypeConverter(static, false)
		return tc, false, err
	case "deduced":
		return managedfields.NewDeducedTypeConverter(), true, nil
	case "crd":
		raw, _ := json.Marshal(c.CRD)
		crd := &apiextensionsv1.CustomResourceDefinition{}
		if err := json.Unmarshal(raw, crd); err != nil {
			return nil, true, err
		}
		// buildOpenAPIModelsForApply (customresource_handler.go:1486-1521).
		specs := []*spec3.OpenAPI{{
			Version:    "3.0.0",
			Info:       &spec.Info{InfoProps: spec.InfoProps{Title: "Kubernetes CRD Swagger", Version: "v0.1.0"}},
			Components: &spec3.Components{Schemas: static},
		}}
		for _, v := range crd.Spec.Versions {
			s, err := builder.BuildOpenAPIV3(crd, v.Name, builder.Options{})
			if err != nil {
				return nil, true, err
			}
			specs = append(specs, s)
		}
		merged, err := builder.MergeSpecsV3(specs...)
		if err != nil {
			return nil, true, err
		}
		tc, err := managedfields.NewTypeConverter(merged.Components.Schemas, crd.Spec.PreserveUnknownFields)
		return tc, true, err
	}
	return nil, false, fmt.Errorf("unknown schema %q", c.Schema)
}

func normManaged(obj runtime.Object) []map[string]interface{} {
	acc, err := meta.Accessor(obj)
	if err != nil {
		return nil
	}
	out := []map[string]interface{}{}
	for _, e := range acc.GetManagedFields() {
		m := map[string]interface{}{
			"manager":    e.Manager,
			"operation":  string(e.Operation),
			"apiVersion": e.APIVersion,
			"fieldsType": e.FieldsType,
		}
		if e.Subresource != "" {
			m["subresource"] = e.Subresource
		}
		if e.Time != nil {
			m["time"] = "<time>"
		}
		if e.FieldsV1 != nil {
			var f interface{}
			if err := json.Unmarshal(e.FieldsV1.Raw, &f); err != nil {
				panic(err)
			}
			m["fieldsV1"] = f
		}
		out = append(out, m)
	}
	// Entries are ordered by (operation, time at second resolution, manager,
	// apiVersion, subresource) upstream. Wall-clock seconds are not
	// reproducible, so the order is normalised by every field but the time.
	sort.SliceStable(out, func(i, j int) bool {
		a, b := out[i], out[j]
		for _, k := range []string{"operation", "manager", "apiVersion", "subresource"} {
			as, _ := a[k].(string)
			bs, _ := b[k].(string)
			if as != bs {
				return as < bs
			}
		}
		return false
	})
	return out
}

func statusErr(err error) *Err {
	e := &Err{Message: rfc3339.ReplaceAllString(err.Error(), "<time>"), Causes: []Cause{}}
	if s, ok := err.(apierrors.APIStatus); ok {
		st := s.Status()
		e.Code = st.Code
		e.Reason = string(st.Reason)
		e.Message = rfc3339.ReplaceAllString(st.Message, "<time>")
		if st.Details != nil {
			for _, c := range st.Details.Causes {
				e.Causes = append(e.Causes, Cause{
					Type:    string(c.Type),
					Message: rfc3339.ReplaceAllString(c.Message, "<time>"),
					Field:   c.Field,
				})
			}
		}
	}
	return e
}

func objectOut(obj runtime.Object) map[string]interface{} {
	u, ok := obj.(runtime.Unstructured)
	if !ok {
		panic(fmt.Sprintf("not unstructured: %T", obj))
	}
	m := runtime.DeepCopyJSON(u.UnstructuredContent())
	if md, ok := m["metadata"].(map[string]interface{}); ok {
		delete(md, "managedFields")
	}
	return m
}

func runCase(c Case, static map[string]*spec.Schema) CaseOut {
	out := CaseOut{Name: c.Name, Steps: []StepOut{}}
	gv, err := schema.ParseGroupVersion(c.APIVersion)
	if err != nil {
		panic(err)
	}
	gvk := gv.WithKind(c.Kind)
	tc, crdMode, err := typeConverterFor(c, static, gvk)
	if err != nil {
		panic(fmt.Sprintf("%s: type converter: %v", c.Name, err))
	}
	var reset map[fieldpath.APIVersion]fieldpath.Filter
	if len(c.ResetFields) > 0 {
		reset = map[fieldpath.APIVersion]fieldpath.Filter{}
		for v, paths := range c.ResetFields {
			set := fieldpath.NewSet()
			for _, p := range paths {
				set.Insert(fieldpath.MakePathOrDie(toIface(p)...))
			}
			reset[fieldpath.APIVersion(v)] = fieldpath.NewExcludeSetFilter(set)
		}
	}
	newFM := managedfields.NewDefaultFieldManager
	if crdMode {
		newFM = managedfields.NewDefaultCRDFieldManager
	}
	fm, err := newFM(tc, fakeConvertor{}, fakeDefaulter{}, fakeCreater{}, gvk, gv, c.Subresource, reset)
	if err != nil {
		panic(err)
	}

	empty := func() runtime.Object { o, _ := fakeCreater{}.New(gvk); return o }
	live := empty()
	exists := false
	for _, st := range c.Steps {
		obj := &unstructured.Unstructured{Object: runtime.DeepCopyJSON(st.Object)}
		var res runtime.Object
		var err error
		switch st.Op {
		case "create":
			// create.go:199
			res = fm.UpdateNoErrors(live, obj, st.Manager)
		case "update":
			// update.go:160-167. The body carries the live uid.
			acc, _ := meta.Accessor(live)
			if uid := acc.GetUID(); uid != "" && obj.GetUID() == "" {
				obj.SetUID(uid)
			}
			res, err = fm.Update(live, obj, st.Manager)
		case "apply":
			// patch.go applyPatcher: the live object is the stored one, or a
			// new empty one on create.
			res, err = fm.Apply(live, obj, st.Manager, st.Force)
		default:
			panic("unknown op " + st.Op)
		}
		so := StepOut{Managed: []map[string]interface{}{}}
		if err != nil {
			so.Err = statusErr(err)
			so.Managed = normManaged(live)
			if !exists {
				so.Managed = []map[string]interface{}{}
			}
		} else {
			so.OK = true
			if !exists {
				if u, ok := res.(*unstructured.Unstructured); ok && u.GetUID() == "" {
					u.SetUID("uid-1")
				}
				exists = true
			}
			live = res
			so.Managed = normManaged(live)
			so.Object = objectOut(live)
		}
		out.Steps = append(out.Steps, so)
	}
	return out
}

func toIface(p []string) []interface{} {
	r := make([]interface{}, len(p))
	for i, s := range p {
		r[i] = s
	}
	return r
}

func main() {
	raw, err := os.ReadFile(os.Args[1])
	if err != nil {
		panic(err)
	}
	var cases []Case
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	if err := dec.Decode(&cases); err != nil {
		panic(err)
	}
	for i := range cases {
		for j := range cases[i].Steps {
			cases[i].Steps[j].Object = numbers(cases[i].Steps[j].Object).(map[string]interface{})
		}
		cases[i].CRD, _ = numbers(cases[i].CRD).(map[string]interface{})
	}
	static := staticSpec()
	res := []CaseOut{}
	for _, c := range cases {
		// Ordering by manager time has second resolution; a case that depends
		// on it must not straddle a second boundary.
		for attempt := 0; ; attempt++ {
			start := time.Now().Unix()
			r := runCase(c, static)
			if !c.SameSecond || start == time.Now().Unix() || attempt > 50 {
				res = append(res, r)
				break
			}
		}
	}
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", " ")
	if err := enc.Encode(res); err != nil {
		panic(err)
	}
}

// numbers turns json.Number into int64 when integral, else float64, as
// k8s.io/apimachinery/pkg/util/json does for request bodies.
func numbers(v interface{}) interface{} {
	switch t := v.(type) {
	case map[string]interface{}:
		for k, e := range t {
			t[k] = numbers(e)
		}
		return t
	case []interface{}:
		for i, e := range t {
			t[i] = numbers(e)
		}
		return t
	case json.Number:
		if i, err := t.Int64(); err == nil && !strings.ContainsAny(t.String(), ".eE") {
			return i
		}
		f, _ := t.Float64()
		return f
	}
	return v
}
