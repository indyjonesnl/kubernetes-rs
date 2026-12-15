// Oracle: generic REST storage semantics (registry/generic/registry.Store and
// registry/rest.BeforeDelete) against the real upstream Go.
//
// Upstream: k8s.io/apiserver/pkg/registry/generic/registry (Store.Create,
// Update, Delete, DeleteCollection, Get) and k8s.io/apiserver/pkg/registry/rest
// (BeforeCreate, BeforeUpdate, BeforeDelete, DefaultUpdatedObjectInfo).
//
// Backend: the real Store, completed with CompleteWithOptions exactly as
// pkg/registry/core/configmap/storage does, over an embedded etcd3 server
// started by registrytest.NewEtcdStorage (the helper upstream's own storage
// tests use). The object type is the real core ConfigMap, so kind, group and
// error text are the production ones. The strategy is a test strategy modelled
// on store_test.go's testRESTStrategy, with flags for the variants a resource
// can opt into (scope, create-on-update, unconditional update, graceful
// deletion, GC policy, generation bump).
//
// Usage: oracle <cases.json>; prints JSON to stdout.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"regexp"
	"sort"
	"strings"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metainternalversion "k8s.io/apimachinery/pkg/apis/meta/internalversion"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/util/validation/field"
	"k8s.io/apiserver/pkg/endpoints/handlers/responsewriters"
	genericapirequest "k8s.io/apiserver/pkg/endpoints/request"
	"k8s.io/apiserver/pkg/registry/generic"
	genericregistry "k8s.io/apiserver/pkg/registry/generic/registry"
	"k8s.io/apiserver/pkg/registry/rest"
	"k8s.io/apiserver/pkg/storage/names"
	"k8s.io/kubernetes/pkg/api/legacyscheme"
	api "k8s.io/kubernetes/pkg/apis/core"
	_ "k8s.io/kubernetes/pkg/apis/core/install"
	"k8s.io/kubernetes/pkg/registry/core/configmap"
	"k8s.io/kubernetes/pkg/registry/registrytest"
)

// ---------------------------------------------------------------------------
// Test strategy (store_test.go testRESTStrategy + variants)
// ---------------------------------------------------------------------------

type base struct {
	runtime.ObjectTyper
	names.NameGenerator
	namespaceScoped          bool
	allowCreateOnUpdate      bool
	allowUnconditionalUpdate bool
	bumpGeneration           bool
}

func (t *base) NamespaceScoped() bool          { return t.namespaceScoped }
func (t *base) AllowCreateOnUpdate() bool      { return t.allowCreateOnUpdate }
func (t *base) AllowUnconditionalUpdate() bool { return t.allowUnconditionalUpdate }

func (t *base) PrepareForCreate(ctx context.Context, obj runtime.Object) {
	m, err := meta.Accessor(obj)
	if err != nil {
		panic(err.Error())
	}
	l := m.GetLabels()
	if l == nil {
		l = map[string]string{}
	}
	l["prepare_create"] = "true"
	m.SetLabels(l)
	if t.bumpGeneration {
		m.SetGeneration(1)
	}
}

func (t *base) PrepareForUpdate(ctx context.Context, obj, old runtime.Object) {
	if !t.bumpGeneration {
		return
	}
	n, o := obj.(*api.ConfigMap), old.(*api.ConfigMap)
	if fmt.Sprint(n.Data) != fmt.Sprint(o.Data) {
		n.Generation = o.Generation + 1
	}
}

func invalidData(obj runtime.Object) field.ErrorList {
	cm := obj.(*api.ConfigMap)
	if v, ok := cm.Data["invalid"]; ok {
		return field.ErrorList{field.Invalid(field.NewPath("data").Key("invalid"), v, "test failure")}
	}
	return nil
}

func (t *base) Validate(ctx context.Context, obj runtime.Object) field.ErrorList {
	return invalidData(obj)
}
func (t *base) WarningsOnCreate(ctx context.Context, obj runtime.Object) []string { return nil }
func (t *base) ValidateUpdate(ctx context.Context, obj, old runtime.Object) field.ErrorList {
	return invalidData(obj)
}
func (t *base) WarningsOnUpdate(ctx context.Context, obj, old runtime.Object) []string { return nil }
func (t *base) Canonicalize(obj runtime.Object)                                        {}

// Mixins: a Go strategy "is" graceful / GC-aware by type assertion, so each
// variant is its own type.
type graceAlways struct{}

func (graceAlways) CheckGracefulDelete(ctx context.Context, obj runtime.Object, options *metav1.DeleteOptions) bool {
	return true
}

type graceMutating struct{}

func (graceMutating) CheckGracefulDelete(ctx context.Context, obj runtime.Object, options *metav1.DeleteOptions) bool {
	n := int64(10)
	options.GracePeriodSeconds = &n
	return true
}

// graceDefault is what in-tree graceful strategies do (e.g. pod): default a
// nil grace period instead of leaving it unset.
type graceDefault struct{}

func (graceDefault) CheckGracefulDelete(ctx context.Context, obj runtime.Object, options *metav1.DeleteOptions) bool {
	if options.GracePeriodSeconds == nil {
		n := int64(30)
		options.GracePeriodSeconds = &n
	}
	return true
}

type gcOrphan struct{}

func (gcOrphan) DefaultGarbageCollectionPolicy(ctx context.Context) rest.GarbageCollectionPolicy {
	return rest.OrphanDependents
}

type gcDelete struct{}

func (gcDelete) DefaultGarbageCollectionPolicy(ctx context.Context) rest.GarbageCollectionPolicy {
	return rest.DeleteDependents
}

type gcUnsupported struct{}

func (gcUnsupported) DefaultGarbageCollectionPolicy(ctx context.Context) rest.GarbageCollectionPolicy {
	return rest.Unsupported
}

type (
	s00 struct{ *base }
	s10 struct {
		*base
		graceAlways
	}
	s20 struct {
		*base
		graceMutating
	}
	s01 struct {
		*base
		gcOrphan
	}
	s11 struct {
		*base
		graceAlways
		gcOrphan
	}
	s21 struct {
		*base
		graceMutating
		gcOrphan
	}
	s02 struct {
		*base
		gcDelete
	}
	s12 struct {
		*base
		graceAlways
		gcDelete
	}
	s22 struct {
		*base
		graceMutating
		gcDelete
	}
	s03 struct {
		*base
		gcUnsupported
	}
	s13 struct {
		*base
		graceAlways
		gcUnsupported
	}
	s23 struct {
		*base
		graceMutating
		gcUnsupported
	}
	s30 struct {
		*base
		graceDefault
	}
	s31 struct {
		*base
		graceDefault
		gcOrphan
	}
	s32 struct {
		*base
		graceDefault
		gcDelete
	}
	s33 struct {
		*base
		graceDefault
		gcUnsupported
	}
)

type strategy interface {
	rest.RESTCreateStrategy
	rest.RESTUpdateStrategy
	rest.RESTDeleteStrategy
}

func newStrategy(c config) strategy {
	b := &base{legacyscheme.Scheme, names.SimpleNameGenerator, c.nsScoped(), c.AllowCreateOnUpdate, c.AllowUnconditionalUpdate, c.BumpGeneration}
	g, p := 0, 0
	switch c.Graceful {
	case "always":
		g = 1
	case "mutating":
		g = 2
	case "default":
		g = 3
	}
	switch c.GCPolicy {
	case "orphan":
		p = 1
	case "deleteDependents":
		p = 2
	case "unsupported":
		p = 3
	}
	switch [2]int{g, p} {
	case [2]int{0, 0}:
		return s00{b}
	case [2]int{1, 0}:
		return s10{base: b}
	case [2]int{2, 0}:
		return s20{base: b}
	case [2]int{0, 1}:
		return s01{base: b}
	case [2]int{1, 1}:
		return s11{base: b}
	case [2]int{2, 1}:
		return s21{base: b}
	case [2]int{0, 2}:
		return s02{base: b}
	case [2]int{1, 2}:
		return s12{base: b}
	case [2]int{2, 2}:
		return s22{base: b}
	case [2]int{0, 3}:
		return s03{base: b}
	case [2]int{1, 3}:
		return s13{base: b}
	case [2]int{3, 0}:
		return s30{base: b}
	case [2]int{3, 1}:
		return s31{base: b}
	case [2]int{3, 2}:
		return s32{base: b}
	case [2]int{3, 3}:
		return s33{base: b}
	default:
		return s23{base: b}
	}
}

// ---------------------------------------------------------------------------
// Cases
// ---------------------------------------------------------------------------

type config struct {
	// NamespaceScoped defaults to true.
	NamespaceScoped          *bool  `json:"namespaceScoped"`
	AllowCreateOnUpdate      bool   `json:"allowCreateOnUpdate"`
	AllowUnconditionalUpdate bool   `json:"allowUnconditionalUpdate"`
	BumpGeneration           bool   `json:"bumpGeneration"`
	Graceful                 string `json:"graceful"` // "", "always", "mutating", "default"
	GCPolicy                 string `json:"gcPolicy"` // "", "orphan", "deleteDependents", "unsupported"
	// DisableGC is Store.EnableGarbageCollection=false.
	DisableGC             bool `json:"disableGC"`
	ReturnDeletedObject   bool `json:"returnDeletedObject"`
	DeleteDuringUpdateKey bool `json:"-"`
}

func (c config) nsScoped() bool { return c.NamespaceScoped == nil || *c.NamespaceScoped }

type step struct {
	Op string `json:"op"`
	// Ns is the request namespace; absent means "test", "" means none.
	Ns      *string        `json:"ns"`
	Name    string         `json:"name"`
	Obj     map[string]any `json:"obj"`
	DryRun  bool           `json:"dryRun"`
	Force   bool           `json:"force"`
	Deny    bool           `json:"deny"`
	Options map[string]any `json:"options"`
	// RV is GetOptions.ResourceVersion.
	RV            string `json:"rv"`
	LabelSelector string `json:"labelSelector"`
}

type testCase struct {
	Name   string `json:"name"`
	Config config `json:"config"`
	Steps  []step `json:"steps"`
}

type input struct {
	Cases []testCase `json:"cases"`
}

// ---------------------------------------------------------------------------
// Output
// ---------------------------------------------------------------------------

type recorded struct {
	uid, rv string
}

var uuidRe = regexp.MustCompile(`[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}`)

func resolveRefs(v any, rec []recorded) any {
	switch x := v.(type) {
	case string:
		if strings.HasPrefix(x, "@") {
			var n int
			var what string
			if _, err := fmt.Sscanf(strings.Replace(x[1:], ".", " ", 1), "%d %s", &n, &what); err == nil && n < len(rec) {
				if what == "uid" {
					return rec[n].uid
				}
				return rec[n].rv
			}
		}
		return x
	case map[string]any:
		out := map[string]any{}
		for k, e := range x {
			out[k] = resolveRefs(e, rec)
		}
		return out
	case []any:
		out := make([]any, len(x))
		for i, e := range x {
			out[i] = resolveRefs(e, rec)
		}
		return out
	}
	return v
}

func buildObject(spec map[string]any) *api.ConfigMap {
	cm := &api.ConfigMap{}
	if spec == nil {
		return cm
	}
	if m, ok := spec["metadata"]; ok {
		b, _ := json.Marshal(m)
		if err := json.Unmarshal(b, &cm.ObjectMeta); err != nil {
			panic(err)
		}
	}
	if d, ok := spec["data"].(map[string]any); ok {
		cm.Data = map[string]string{}
		for k, v := range d {
			cm.Data[k] = v.(string)
		}
	}
	return cm
}

func buildDeleteOptions(o map[string]any, dry bool) *metav1.DeleteOptions {
	opts := &metav1.DeleteOptions{}
	b, _ := json.Marshal(o)
	if o != nil {
		if err := json.Unmarshal(b, opts); err != nil {
			panic(err)
		}
	}
	if dry {
		opts.DryRun = []string{metav1.DryRunAll}
	}
	return opts
}

func project(cm *api.ConfigMap, t0, t1 time.Time) map[string]any {
	m := map[string]any{}
	set := func(k string, v any) { m[k] = v }
	if cm.Name != "" {
		set("name", cm.Name)
	}
	if cm.GenerateName != "" {
		set("generateName", cm.GenerateName)
	}
	if cm.Namespace != "" {
		set("namespace", cm.Namespace)
	}
	if cm.UID != "" {
		set("uid", string(cm.UID))
	}
	if cm.ResourceVersion != "" {
		set("resourceVersion", cm.ResourceVersion)
	}
	if cm.Generation != 0 {
		set("generation", cm.Generation)
	}
	if !cm.CreationTimestamp.IsZero() {
		set("creationTimestamp", "set")
	}
	grace := int64(0)
	if cm.DeletionGracePeriodSeconds != nil {
		grace = *cm.DeletionGracePeriodSeconds
		set("deletionGracePeriodSeconds", grace)
	}
	if cm.DeletionTimestamp != nil {
		lo := t0.Add(time.Duration(grace)*time.Second - 2*time.Second)
		hi := t1.Add(time.Duration(grace)*time.Second + 2*time.Second)
		ts := cm.DeletionTimestamp.Time
		if !ts.Before(lo) && !ts.After(hi) {
			set("deletionTimestamp", "ok")
		} else {
			set("deletionTimestamp", "out of range")
		}
	}
	if len(cm.Labels) > 0 {
		set("labels", cm.Labels)
	}
	if len(cm.Annotations) > 0 {
		set("annotations", cm.Annotations)
	}
	if len(cm.Finalizers) > 0 {
		set("finalizers", cm.Finalizers)
	}
	if len(cm.OwnerReferences) > 0 {
		var refs []any
		for _, r := range cm.OwnerReferences {
			refs = append(refs, map[string]any{"kind": r.Kind, "name": r.Name, "uid": string(r.UID)})
		}
		set("ownerReferences", refs)
	}
	if len(cm.Data) > 0 {
		set("data", cm.Data)
	}
	return m
}

func projectStatus(s *metav1.Status) map[string]any {
	m := map[string]any{}
	if s.Status != "" {
		m["status"] = s.Status
	}
	if s.Message != "" {
		m["message"] = s.Message
	}
	if s.Reason != "" {
		m["reason"] = string(s.Reason)
	}
	if s.Code != 0 {
		m["code"] = s.Code
	}
	if d := s.Details; d != nil {
		dm := map[string]any{}
		if d.Name != "" {
			dm["name"] = d.Name
		}
		if d.Group != "" {
			dm["group"] = d.Group
		}
		if d.Kind != "" {
			dm["kind"] = d.Kind
		}
		if d.UID != "" {
			dm["uid"] = string(d.UID)
		}
		if d.RetryAfterSeconds != 0 {
			dm["retryAfterSeconds"] = d.RetryAfterSeconds
		}
		var causes []any
		for _, c := range d.Causes {
			cm := map[string]any{}
			if c.Type != "" {
				cm["reason"] = string(c.Type)
			}
			if c.Message != "" {
				cm["message"] = c.Message
			}
			if c.Field != "" {
				cm["field"] = c.Field
			}
			causes = append(causes, cm)
		}
		if causes != nil {
			dm["causes"] = causes
		}
		if len(dm) > 0 {
			m["details"] = dm
		}
	}
	return m
}

func projectObject(o runtime.Object, t0, t1 time.Time) map[string]any {
	switch x := o.(type) {
	case *api.ConfigMap:
		return project(x, t0, t1)
	case *metav1.Status:
		return projectStatus(x)
	}
	panic(fmt.Sprintf("unexpected object %T", o))
}

// ---------------------------------------------------------------------------
// Normalisation (identical algorithm in the Rust test)
// ---------------------------------------------------------------------------
//
// UIDs and resource versions are minted by the backend, so they are replaced
// by their order of first appearance in the case: "uid-0", "rv-0". Two
// outputs agree iff they have the same identity structure. Names minted from
// generateName are replaced by prefix + "<gen>".

type normalizer struct {
	uids, rvs map[string]string
	prefixes  []string
}

var rvMsgRe = regexp.MustCompile(`(ResourceVersion in precondition: |ResourceVersion in object meta: |current: |ResourceVersion in the precondition \(|ResourceVersion in record \()(\d+)`)

// Each case stores under its own prefix; Rust stores under /registry/configmaps.
var keyPrefixRe = regexp.MustCompile(`/registry/configmaps-\d+/`)

func (n *normalizer) uid(s string) string {
	if v, ok := n.uids[s]; ok {
		return v
	}
	v := fmt.Sprintf("uid-%d", len(n.uids))
	n.uids[s] = v
	return v
}

func (n *normalizer) rv(s string) string {
	if v, ok := n.rvs[s]; ok {
		return v
	}
	v := fmt.Sprintf("rv-%d", len(n.rvs))
	n.rvs[s] = v
	return v
}

func (n *normalizer) str(key, s string) string {
	if key == "resourceVersion" {
		return n.rv(s)
	}
	s = keyPrefixRe.ReplaceAllString(s, "/registry/configmaps/")
	s = uuidRe.ReplaceAllStringFunc(s, n.uid)
	s = rvMsgRe.ReplaceAllStringFunc(s, func(m string) string {
		sub := rvMsgRe.FindStringSubmatch(m)
		return sub[1] + n.rv(sub[2])
	})
	for _, p := range n.prefixes {
		re := regexp.MustCompile(regexp.QuoteMeta(p) + `[bcdfghjklmnpqrstvwxz2456789]{5}`)
		s = re.ReplaceAllString(s, p+"<gen>")
	}
	return s
}

func (n *normalizer) walk(key string, v any) any {
	switch x := v.(type) {
	case string:
		return n.str(key, x)
	case map[string]any:
		keys := make([]string, 0, len(x))
		for k := range x {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		out := map[string]any{}
		for _, k := range keys {
			out[k] = n.walk(k, x[k])
		}
		return out
	case []any:
		out := make([]any, len(x))
		for i, e := range x {
			out[i] = n.walk(key, e)
		}
		return out
	}
	return v
}

// ---------------------------------------------------------------------------
// Execution
// ---------------------------------------------------------------------------

var denyErr = &apierrors.StatusError{ErrStatus: metav1.Status{
	Status: metav1.StatusFailure, Code: 403, Reason: metav1.StatusReasonForbidden, Message: "admission denied",
}}

// errOut renders an error as the handler does (ErrorToAPIStatus), so a plain
// error becomes the 500 Status the client sees.
func errOut(err error) map[string]any {
	return projectStatus(responsewriters.ErrorToAPIStatus(err))
}

func newStore(t *testing.T, c config, prefix string, getter generic.RESTOptionsGetter) *genericregistry.Store {
	st := newStrategy(c)
	store := &genericregistry.Store{
		NewFunc:                   func() runtime.Object { return &api.ConfigMap{} },
		NewListFunc:               func() runtime.Object { return &api.ConfigMapList{} },
		PredicateFunc:             configmap.Matcher,
		DefaultQualifiedResource:  api.Resource("configmaps"),
		SingularQualifiedResource: api.Resource("configmap"),
		CreateStrategy:            st,
		UpdateStrategy:            st,
		DeleteStrategy:            st,
		ReturnDeletedObject:       c.ReturnDeletedObject,
		TableConvertor:            rest.NewDefaultTableConvertor(api.Resource("configmaps")),
	}
	// Completed as pkg/registry/core/configmap/storage.NewREST does.
	if err := store.CompleteWithOptions(&generic.StoreOptions{RESTOptions: getter, AttrFunc: configmap.GetAttrs}); err != nil {
		t.Fatalf("complete: %v", err)
	}
	store.EnableGarbageCollection = !c.DisableGC
	return store
}

type optsGetter struct{ opts generic.RESTOptions }

func (g optsGetter) GetRESTOptions(resource schema.GroupResource, example runtime.Object) (generic.RESTOptions, error) {
	return g.opts, nil
}

func run(t *testing.T) {
	data, err := os.ReadFile(os.Args[1])
	if err != nil {
		t.Fatal(err)
	}
	var in input
	if err := json.Unmarshal(data, &in); err != nil {
		t.Fatal(err)
	}
	etcdStorage, _ := registrytest.NewEtcdStorage(t, "")

	results := []any{}
	for ci, c := range in.Cases {
		opts := generic.RESTOptions{
			StorageConfig:           etcdStorage,
			Decorator:               generic.UndecoratedStorage,
			DeleteCollectionWorkers: 1,
			ResourcePrefix:          fmt.Sprintf("configmaps-%d", ci),
		}
		store := newStore(t, c.Config, opts.ResourcePrefix, optsGetter{opts})
		var rec []recorded
		var steps []any
		var prefixes []string
		for _, s := range c.Steps {
			ns := "test"
			if s.Ns != nil {
				ns = *s.Ns
			}
			// As the request handler builds it: the namespace and the
			// RequestInfo (which supplies the resource name to the generateName
			// conflict error and qualifiedResourceFromContext).
			ctx := genericapirequest.WithNamespace(genericapirequest.NewContext(), ns)
			ctx = genericapirequest.WithRequestInfo(ctx, &genericapirequest.RequestInfo{
				IsResourceRequest: true, APIVersion: "v1", Resource: "configmaps", Namespace: ns, Name: s.Name,
			})
			obj := buildObject(resolveRefs(s.Obj, rec).(map[string]any))
			if obj.GenerateName != "" {
				// SimpleNameGenerator truncates the base to 58 characters.
				p := obj.GenerateName
				if len(p) > 58 {
					p = p[:58]
				}
				prefixes = append(prefixes, p)
			}
			// The handlers always pass the admission chain's validate funcs,
			// which default to allow-all (rest.ValidateAllObjectFunc).
			createValidation := rest.ValidateAllObjectFunc
			updateValidation := rest.ValidateAllObjectUpdateFunc
			deleteValidation := rest.ValidateAllObjectFunc
			if s.Deny {
				createValidation = func(context.Context, runtime.Object) error { return denyErr }
				deleteValidation = createValidation
				updateValidation = func(context.Context, runtime.Object, runtime.Object) error { return denyErr }
			}
			out := map[string]any{"op": s.Op}
			t0 := time.Now()
			var res runtime.Object
			var err error
			switch s.Op {
			case "create":
				co := &metav1.CreateOptions{}
				if s.DryRun {
					co.DryRun = []string{metav1.DryRunAll}
				}
				res, err = store.Create(ctx, obj, createValidation, co)
			case "update":
				uo := &metav1.UpdateOptions{}
				if s.DryRun {
					uo.DryRun = []string{metav1.DryRunAll}
				}
				var created bool
				res, created, err = store.Update(ctx, s.Name, rest.DefaultUpdatedObjectInfo(obj), createValidation, updateValidation, s.Force, uo)
				if err == nil {
					out["created"] = created
				}
			case "get":
				res, err = store.Get(ctx, s.Name, &metav1.GetOptions{ResourceVersion: resolveRefs(s.RV, rec).(string)})
			case "delete":
				do := buildDeleteOptions(resolveRefs(s.Options, rec).(map[string]any), s.DryRun)
				var immediate bool
				res, immediate, err = store.Delete(ctx, s.Name, deleteValidation, do)
				if err == nil {
					out["immediate"] = immediate
				}
			case "deleteCollection":
				do := buildDeleteOptions(resolveRefs(s.Options, rec).(map[string]any), s.DryRun)
				lo := &metainternalversion.ListOptions{}
				// The handler decodes the query into ListOptions and answers a
				// decode failure with a 400 (endpoints/handlers/delete.go).
				if cerr := metainternalversion.Convert_v1_ListOptions_To_internalversion_ListOptions(&metav1.ListOptions{LabelSelector: s.LabelSelector}, lo, nil); cerr != nil {
					err = apierrors.NewBadRequest(cerr.Error())
					break
				}
				res, err = store.DeleteCollection(ctx, deleteValidation, do, lo)
			default:
				t.Fatalf("unknown op %q", s.Op)
			}
			t1 := time.Now()
			r := recorded{}
			if err != nil {
				out["error"] = errOut(err)
			} else if list, ok := res.(*api.ConfigMapList); ok {
				items := []any{}
				for i := range list.Items {
					items = append(items, project(&list.Items[i], t0, t1))
				}
				out["items"] = items
			} else {
				out["object"] = projectObject(res, t0, t1)
				if cm, ok := res.(*api.ConfigMap); ok {
					r = recorded{string(cm.UID), cm.ResourceVersion}
				}
			}
			rec = append(rec, r)
			steps = append(steps, out)
		}
		n := &normalizer{uids: map[string]string{}, rvs: map[string]string{}, prefixes: prefixes}
		results = append(results, map[string]any{
			"name":  c.Name,
			"steps": n.walk("", steps),
		})
	}
	b, err := json.Marshal(results)
	if err != nil {
		t.Fatal(err)
	}
	fmt.Fprintln(realStdout, string(b))
}

var realStdout = os.Stdout

func main() {
	testing.Init()
	flag.Parse()
	// Keep stdout clean for the JSON: everything else goes to stderr.
	os.Stdout = os.Stderr
	testing.Main(func(_, _ string) (bool, error) { return true, nil },
		[]testing.InternalTest{{Name: "oracle", F: run}}, nil, nil)
}
