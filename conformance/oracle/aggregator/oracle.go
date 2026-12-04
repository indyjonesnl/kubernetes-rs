// kube-aggregator oracle: drives the REAL upstream kube-aggregator code with
// the cases in cases.json. Kinds:
//
//	strategy   apiservice registry strategy: decode+default, rest.BeforeCreate /
//	           rest.BeforeUpdate (validation, PrepareFor*), spec and /status
//	available  controllers/status/remote AvailableConditionController (New + Run
//	           over fake clients and informers): the resulting Available condition
//	resolve    apiserver/pkg/util/proxy ResolveEndpoint / ResolveCluster through
//	           the aggregator's resolvers.go (endpoint, cluster, loopback)
//	sorted     apis/apiregistration/v1/helper SortedByGroupAndVersion and
//	           APIServiceNameToGroupVersion
//	autoreg    controllers/autoregister autoRegisterController (Run over a fake
//	           client): the create/update/delete calls it issues per pass
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"regexp"
	"sort"
	"time"

	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apiserver/pkg/endpoints/handlers/responsewriters"
	genericapirequest "k8s.io/apiserver/pkg/endpoints/request"
	"k8s.io/apiserver/pkg/registry/rest"
	apiproxy "k8s.io/apiserver/pkg/util/proxy"
	"k8s.io/apiserver/pkg/warning"
	kubeinformers "k8s.io/client-go/informers"
	kubefake "k8s.io/client-go/kubernetes/fake"
	v1listers "k8s.io/client-go/listers/core/v1"
	discoveryv1listers "k8s.io/client-go/listers/discovery/v1"
	clienttesting "k8s.io/client-go/testing"
	"k8s.io/client-go/tools/cache"
	"k8s.io/kube-aggregator/pkg/apis/apiregistration"
	apiregv1 "k8s.io/kube-aggregator/pkg/apis/apiregistration/v1"
	"k8s.io/kube-aggregator/pkg/apis/apiregistration/v1/helper"
	"k8s.io/kube-aggregator/pkg/apiserver"
	aggscheme "k8s.io/kube-aggregator/pkg/apiserver/scheme"
	aggfake "k8s.io/kube-aggregator/pkg/client/clientset_generated/clientset/fake"
	agginformers "k8s.io/kube-aggregator/pkg/client/informers/externalversions"
	"k8s.io/kube-aggregator/pkg/controllers/autoregister"
	"k8s.io/kube-aggregator/pkg/controllers/status/metrics"
	"k8s.io/kube-aggregator/pkg/controllers/status/remote"
	"k8s.io/kube-aggregator/pkg/registry/apiservice"
	"k8s.io/kubernetes/pkg/api/legacyscheme"
	_ "k8s.io/kubernetes/pkg/apis/core/install"
	_ "k8s.io/kubernetes/pkg/apis/discovery/install"
)

type kase struct {
	ID   string `json:"id"`
	Kind string `json:"kind"`

	// strategy
	Op     string          `json:"op"` // create | update | status_update
	Object json.RawMessage `json:"object"`
	Old    json.RawMessage `json:"old"`

	// available / resolve
	APIService     json.RawMessage   `json:"apiservice"`
	Services       []json.RawMessage `json:"services"`
	EndpointSlices []json.RawMessage `json:"endpointslices"`
	Backend        string            `json:"backend"` // none | ok | status_<n> | refused
	Namespace      string            `json:"namespace"`
	Name           string            `json:"name"`
	Port           int32             `json:"port"`
	Resolver       string            `json:"resolver"` // endpoint | cluster | loopback
	LoopbackHost   string            `json:"loopback_host"`

	// sorted
	APIServices []json.RawMessage `json:"apiservices"`

	// autoreg
	Current []json.RawMessage `json:"current"`
	Desired []desired         `json:"desired"`
	Passes  [][]string        `json:"passes"` // names re-added to the sync set between passes
}

type desired struct {
	Object  json.RawMessage `json:"object"`
	OnStart bool            `json:"on_start"`
}

// ---- decoding

func decodeAPIServiceV1(raw []byte) (*apiregv1.APIService, error) {
	obj, _, err := aggscheme.Codecs.UniversalDecoder(apiregv1.SchemeGroupVersion).Decode(raw, nil, nil)
	if err != nil {
		return nil, err
	}
	return obj.(*apiregv1.APIService), nil
}

func decodeCore[T runtime.Object](raw []byte, gv schema.GroupVersion) (T, error) {
	var zero T
	obj, _, err := legacyscheme.Codecs.UniversalDecoder(gv).Decode(raw, nil, nil)
	if err != nil {
		return zero, err
	}
	return obj.(T), nil
}

func decodeServices(raws []json.RawMessage) ([]*corev1.Service, error) {
	var out []*corev1.Service
	for _, r := range raws {
		s, err := decodeCore[*corev1.Service](r, corev1.SchemeGroupVersion)
		if err != nil {
			return nil, err
		}
		out = append(out, s)
	}
	return out, nil
}

func decodeSlices(raws []json.RawMessage) ([]*discoveryv1.EndpointSlice, error) {
	var out []*discoveryv1.EndpointSlice
	for _, r := range raws {
		s, err := decodeCore[*discoveryv1.EndpointSlice](r, discoveryv1.SchemeGroupVersion)
		if err != nil {
			return nil, err
		}
		out = append(out, s)
	}
	return out, nil
}

// ---- strategy

type recorder struct{ w []string }

func (r *recorder) AddWarning(agent, text string) { r.w = append(r.w, text) }

type strategyResult struct {
	ID       string          `json:"id"`
	OK       bool            `json:"ok"`
	Error    string          `json:"error,omitempty"` // decode failure
	Status   json.RawMessage `json:"status,omitempty"`
	Warnings []string        `json:"warnings"`
	Object   json.RawMessage `json:"object,omitempty"`
}

func decodeInternal(raw []byte) (runtime.Object, error) {
	obj, _, err := aggscheme.Codecs.UniversalDecoder().Decode(raw, nil, nil)
	return obj, err
}

func runStrategy(c kase) strategyResult {
	r := strategyResult{ID: c.ID, Warnings: []string{}}
	rec := &recorder{}
	ctx := warning.WithWarningRecorder(context.Background(), rec)
	ctx = genericapirequest.WithNamespace(ctx, "")
	ctx = genericapirequest.WithRequestInfo(ctx, &genericapirequest.RequestInfo{
		APIGroup: "apiregistration.k8s.io", APIVersion: "v1", Verb: c.Op})

	obj, err := decodeInternal(c.Object)
	if err != nil {
		r.Error = "decode: " + err.Error()
		return r
	}
	var opErr error
	switch c.Op {
	case "create":
		m, _ := meta.Accessor(obj)
		rest.FillObjectMetaSystemFields(m)
		opErr = rest.BeforeCreate(apiservice.NewStrategy(aggscheme.Scheme), ctx, obj)
	case "update", "status_update":
		old, err := decodeInternal(c.Old)
		if err != nil {
			r.Error = "decode old: " + err.Error()
			return r
		}
		om, _ := meta.Accessor(old)
		rest.FillObjectMetaSystemFields(om)
		om.SetResourceVersion("1")
		nm, _ := meta.Accessor(obj)
		if nm.GetUID() == "" {
			nm.SetUID(om.GetUID())
		}
		if nm.GetResourceVersion() == "" {
			nm.SetResourceVersion("1")
		}
		if c.Op == "update" {
			opErr = rest.BeforeUpdate(apiservice.NewStrategy(aggscheme.Scheme), ctx, obj, old)
		} else {
			opErr = rest.BeforeUpdate(apiservice.NewStatusStrategy(aggscheme.Scheme), ctx, obj, old)
		}
	}
	r.Warnings = append(r.Warnings, rec.w...)
	if opErr != nil {
		s := responsewriters.ErrorToAPIStatus(opErr)
		r.Status, _ = json.Marshal(s)
		return r
	}
	r.OK = true
	out, err := runtime.Encode(aggscheme.Codecs.LegacyCodec(apiregv1.SchemeGroupVersion), obj)
	if err != nil {
		r.Error = "encode: " + err.Error()
		return r
	}
	var m map[string]interface{}
	if json.Unmarshal(out, &m) == nil {
		if md, ok := m["metadata"].(map[string]interface{}); ok {
			delete(md, "uid")
			delete(md, "creationTimestamp")
		}
		if st, ok := m["status"].(map[string]interface{}); ok {
			if cs, ok := st["conditions"].([]interface{}); ok {
				for _, c := range cs {
					delete(c.(map[string]interface{}), "lastTransitionTime")
				}
			}
		}
		out, _ = json.Marshal(m)
	}
	r.Object = out
	return r
}

// ---- available

type availResult struct {
	ID        string `json:"id"`
	Error     string `json:"error,omitempty"`
	Condition *cond  `json:"condition"`
}

type cond struct {
	Type    string `json:"type"`
	Status  string `json:"status"`
	Reason  string `json:"reason"`
	Message string `json:"message"`
}

type fakeResolver struct{ url string }

func (f *fakeResolver) ResolveEndpoint(namespace, name string, port int32) (*url.URL, error) {
	return url.Parse(f.url)
}

var hostPort = regexp.MustCompile(`127\.0\.0\.1:[0-9]+`)

func runAvailable(c kase) availResult {
	r := availResult{ID: c.ID}
	as, err := decodeAPIServiceV1(c.APIService)
	if err != nil {
		r.Error = "decode: " + err.Error()
		return r
	}
	services, err := decodeServices(c.Services)
	if err != nil {
		r.Error = "decode: " + err.Error()
		return r
	}
	slices, err := decodeSlices(c.EndpointSlices)
	if err != nil {
		r.Error = "decode: " + err.Error()
		return r
	}

	aggClient := aggfake.NewSimpleClientset(as)
	kubeObjs := []runtime.Object{}
	for _, s := range services {
		kubeObjs = append(kubeObjs, s)
	}
	for _, s := range slices {
		kubeObjs = append(kubeObjs, s)
	}
	kubeClient := kubefake.NewSimpleClientset(kubeObjs...)
	aggFactory := agginformers.NewSharedInformerFactory(aggClient, 0)
	kubeFactory := kubeinformers.NewSharedInformerFactory(kubeClient, 0)

	var resolver remote.ServiceResolver
	var srv *httptest.Server
	switch c.Backend {
	case "", "none":
	case "refused":
		srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
		resolver = &fakeResolver{url: srv.URL}
		srv.Close() // connection refused
	default:
		status := 200
		if c.Backend != "ok" {
			fmt.Sscanf(c.Backend, "status_%d", &status)
		}
		srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
			if status/100 == 3 {
				w.Header().Set("Location", "/elsewhere")
			}
			w.WriteHeader(status)
		}))
		defer srv.Close()
		resolver = &fakeResolver{url: srv.URL}
	}

	ctrl, err := remote.New(
		aggFactory.Apiregistration().V1().APIServices(),
		kubeFactory.Core().V1().Services(),
		kubeFactory.Discovery().V1().EndpointSlices(),
		aggClient.ApiregistrationV1(),
		nil,
		func() ([]byte, []byte) { return nil, nil },
		resolver,
		metrics.New(),
	)
	if err != nil {
		r.Error = "new: " + err.Error()
		return r
	}
	stop := make(chan struct{})
	defer close(stop)
	aggFactory.Start(stop)
	kubeFactory.Start(stop)
	go ctrl.Run(1, stop)

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		got, err := aggClient.ApiregistrationV1().APIServices().Get(context.TODO(), as.Name, metav1.GetOptions{})
		if err == nil {
			if cd := helper.GetAPIServiceConditionByType(got, apiregv1.Available); cd != nil {
				r.Condition = &cond{string(cd.Type), string(cd.Status), cd.Reason, hostPort.ReplaceAllString(cd.Message, "<backend>")}
				return r
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	return r
}

// ---- resolve

type resolveResult struct {
	ID     string   `json:"id"`
	URLs   []string `json:"urls"`
	Error  string   `json:"error,omitempty"`
	Reason string   `json:"reason,omitempty"`
}

func runResolve(c kase) resolveResult {
	r := resolveResult{ID: c.ID, URLs: []string{}}
	services, err := decodeServices(c.Services)
	if err != nil {
		r.Error = "decode: " + err.Error()
		return r
	}
	slices, err := decodeSlices(c.EndpointSlices)
	if err != nil {
		r.Error = "decode: " + err.Error()
		return r
	}
	nsIdx := cache.Indexers{cache.NamespaceIndex: cache.MetaNamespaceIndexFunc}
	svcIdx := cache.NewIndexer(cache.MetaNamespaceKeyFunc, nsIdx)
	sliceIdx := cache.NewIndexer(cache.MetaNamespaceKeyFunc, nsIdx)
	for _, s := range services {
		svcIdx.Add(s)
	}
	for _, s := range slices {
		sliceIdx.Add(s)
	}
	getter, err := apiproxy.NewEndpointSliceListerGetter(discoveryv1listers.NewEndpointSliceLister(sliceIdx))
	if err != nil {
		r.Error = err.Error()
		return r
	}
	lister := v1listers.NewServiceLister(svcIdx)
	var res apiserver.ServiceResolver
	switch c.Resolver {
	case "endpoint":
		res = apiserver.NewEndpointServiceResolver(lister, getter)
	case "cluster":
		res = apiserver.NewClusterIPServiceResolver(lister)
	case "loopback":
		host, _ := url.Parse(c.LoopbackHost)
		res = apiserver.NewLoopbackServiceResolver(apiserver.NewEndpointServiceResolver(lister, getter), host)
	default:
		r.Error = "unknown resolver " + c.Resolver
		return r
	}
	// Endpoint choice is random: resolve many times, report the distinct
	// outcomes (URLs, or the error text) sorted.
	seen := map[string]bool{}
	errs := map[string]string{}
	for i := 0; i < 64; i++ {
		u, err := res.ResolveEndpoint(c.Namespace, c.Name, c.Port)
		if err != nil {
			errs[err.Error()] = string(apierrors.ReasonForError(err))
			continue
		}
		seen[u.String()] = true
	}
	for u := range seen {
		r.URLs = append(r.URLs, u)
	}
	sort.Strings(r.URLs)
	for e, reason := range errs {
		r.Error, r.Reason = e, reason
	}
	if len(errs) > 1 {
		r.Error = "nondeterministic errors"
	}
	return r
}

// ---- sorted

type sortedResult struct {
	ID     string     `json:"id"`
	Groups [][]string `json:"groups"`
	Error  string     `json:"error,omitempty"`
}

func runSorted(c kase) sortedResult {
	r := sortedResult{ID: c.ID, Groups: [][]string{}}
	var in []*apiregv1.APIService
	for _, raw := range c.APIServices {
		a, err := decodeAPIServiceV1(raw)
		if err != nil {
			r.Error = "decode: " + err.Error()
			return r
		}
		in = append(in, a)
	}
	for _, g := range helper.SortedByGroupAndVersion(in) {
		names := []string{}
		for _, a := range g {
			names = append(names, a.Name)
		}
		r.Groups = append(r.Groups, names)
	}
	return r
}

// ---- autoreg

type action struct {
	Verb string `json:"verb"`
	Name string `json:"name"`
	// Spec is the object's spec (create/update) as JSON; UID the delete precondition.
	Spec   json.RawMessage   `json:"spec,omitempty"`
	Labels map[string]string `json:"labels,omitempty"`
	UID    string            `json:"uid,omitempty"`
}

type autoregResult struct {
	ID     string     `json:"id"`
	Error  string     `json:"error,omitempty"`
	Passes [][]action `json:"passes"`
}

func settle(client *aggfake.Clientset, from int) []action {
	// wait until the action list is quiet
	last, quiet := -1, 0
	for i := 0; i < 400 && quiet < 15; i++ {
		n := len(client.Actions())
		if n == last {
			quiet++
		} else {
			quiet, last = 0, n
		}
		time.Sleep(10 * time.Millisecond)
	}
	out := []action{}
	for _, a := range client.Actions()[from:] {
		switch a.GetVerb() {
		case "create", "update":
			as := a.(clienttesting.CreateAction).GetObject().(*apiregv1.APIService)
			spec, _ := json.Marshal(as.Spec)
			out = append(out, action{Verb: a.GetVerb(), Name: as.Name, Spec: spec, Labels: as.Labels})
		case "delete":
			t := a.(clienttesting.DeleteAction)
			uid := ""
			if p := t.GetDeleteOptions().Preconditions; p != nil && p.UID != nil {
				uid = string(*p.UID)
			}
			out = append(out, action{Verb: "delete", Name: t.GetName(), UID: uid})
		}
	}
	return out
}

func runAutoreg(c kase) autoregResult {
	r := autoregResult{ID: c.ID, Passes: [][]action{}}
	var cur []runtime.Object
	for _, raw := range c.Current {
		a, err := decodeAPIServiceV1(raw)
		if err != nil {
			r.Error = "decode: " + err.Error()
			return r
		}
		cur = append(cur, a)
	}
	client := aggfake.NewSimpleClientset(cur...)
	// Only mutating calls are recorded, in order.
	factory := agginformers.NewSharedInformerFactory(client, 0)
	ctrl := autoregister.NewAutoRegisterController(factory.Apiregistration().V1().APIServices(), client.ApiregistrationV1())
	add := func(d desired) error {
		a, err := decodeAPIServiceV1(d.Object)
		if err != nil {
			return err
		}
		if d.OnStart {
			ctrl.AddAPIServiceToSyncOnStart(a)
		} else {
			ctrl.AddAPIServiceToSync(a)
		}
		return nil
	}
	for _, d := range c.Desired {
		if err := add(d); err != nil {
			r.Error = "decode: " + err.Error()
			return r
		}
	}
	stop := make(chan struct{})
	defer close(stop)
	factory.Start(stop)
	factory.WaitForCacheSync(stop)
	go ctrl.Run(1, stop)
	// ignore the informer's list/watch actions
	from := 0
	pass := func() {
		time.Sleep(50 * time.Millisecond)
		acts := settle(client, from)
		from = len(client.Actions())
		r.Passes = append(r.Passes, acts)
	}
	pass()
	for _, names := range c.Passes {
		for _, n := range names {
			for _, d := range c.Desired {
				a, _ := decodeAPIServiceV1(d.Object)
				if a.Name == n {
					if err := add(d); err != nil {
						r.Error = err.Error()
						return r
					}
				}
			}
		}
		pass()
	}
	return r
}

func main() {
	raw, err := os.ReadFile(os.Args[1])
	if err != nil {
		panic(err)
	}
	var cases []kase
	if err := json.Unmarshal(raw, &cases); err != nil {
		panic(err)
	}
	out := make([]interface{}, 0, len(cases))
	for _, c := range cases {
		switch c.Kind {
		case "strategy":
			out = append(out, runStrategy(c))
		case "available":
			out = append(out, runAvailable(c))
		case "resolve":
			out = append(out, runResolve(c))
		case "sorted":
			out = append(out, runSorted(c))
		case "autoreg":
			out = append(out, runAutoreg(c))
		default:
			panic("unknown kind " + c.Kind)
		}
	}
	if err := json.NewEncoder(os.Stdout).Encode(out); err != nil {
		fmt.Fprintln(os.Stderr, err)
	}
	_ = types.UID("")
	_ = apiregistration.GroupName
}
