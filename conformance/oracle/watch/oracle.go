// Watch oracle: the real client-go pipeline Reflector -> DeltaFIFO ->
// processDeltas (tools/cache/reflector.go, delta_fifo.go, controller.go:581)
// driven by a scripted ListerWatcher. A case is a queue of list responses and
// a queue of watch sessions; the driver runs ListAndWatchWithContext in a
// loop (Run without the backoff sleep) until the script is exhausted.
// Output per case: the informer-handler event log, the final store, the
// reflector's LastSyncResourceVersion and every List/Watch call it made.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"sort"
	"sync"
	"time"

	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/tools/cache"
)

type Obj struct {
	Name string `json:"name"`
	RV   string `json:"rv"`
	V    int    `json:"v"`
}

type Event struct {
	Type string `json:"type"` // ADDED MODIFIED DELETED BOOKMARK ERROR
	Obj
	Err string `json:"err"`
}

type ListStep struct {
	Items     []Obj  `json:"items"`
	RV        string `json:"rv"`
	Paginated bool   `json:"paginated"`
	Error     string `json:"error"`
}

type WatchStep struct {
	Events []Event `json:"events"`
	End    string  `json:"end"` // close | hang
	Error  string  `json:"error"`
}

type Case struct {
	ID      string      `json:"id"`
	Lists   []ListStep  `json:"lists"`
	Watches []WatchStep `json:"watches"`
}

type Call struct {
	Op        string `json:"op"`
	RV        string `json:"rv"`
	Limit     int64  `json:"limit,omitempty"`
	Continue  string `json:"continue,omitempty"`
	Bookmarks bool   `json:"bookmarks,omitempty"`
}

type HEvent struct {
	T       string `json:"t"`
	Name    string `json:"name"`
	RV      string `json:"rv"`
	OldRV   string `json:"oldRv,omitempty"`
	Unknown bool   `json:"finalStateUnknown,omitempty"`
}

type Out struct {
	ID         string   `json:"id"`
	Events     []HEvent `json:"events"`
	Store      []Obj    `json:"store"`
	LastSyncRV string   `json:"lastSyncRv"`
	Calls      []Call   `json:"calls"`
}

func statusErr(kind string) error {
	switch kind {
	case "expired":
		return apierrors.NewResourceExpired("too old resource version: 5 (10)")
	case "gone":
		return apierrors.NewGone("gone")
	case "toolarge":
		e := apierrors.NewTimeoutError("Too large resource version: 99, current: 5", 1)
		e.ErrStatus.Details.Causes = []metav1.StatusCause{{Type: metav1.CauseTypeResourceVersionTooLarge}}
		return e
	case "internal":
		return apierrors.NewInternalError(errors.New("boom"))
	case "429":
		return apierrors.NewTooManyRequests("slow down", 1)
	default:
		return apierrors.NewBadRequest("bad")
	}
}

func toCM(o Obj) *v1.ConfigMap {
	return &v1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: o.Name, ResourceVersion: o.RV},
		Data:       map[string]string{"v": fmt.Sprint(o.V)},
	}
}

func fromCM(c *v1.ConfigMap) Obj {
	var v int
	fmt.Sscan(c.Data["v"], &v)
	return Obj{Name: c.Name, RV: c.ResourceVersion, V: v}
}

type fakeLW struct {
	mu      sync.Mutex
	lists   []ListStep
	watches []WatchStep
	calls   []Call
	ctx     context.Context
	cancel  context.CancelFunc
	pending []Obj // second page of a paginated list
	pageRV  string
}

func (f *fakeLW) finish() { f.cancel() }

func (f *fakeLW) List(opts metav1.ListOptions) (runtime.Object, error) {
	return f.ListWithContext(context.Background(), opts)
}
func (f *fakeLW) Watch(opts metav1.ListOptions) (watch.Interface, error) {
	return f.WatchWithContext(context.Background(), opts)
}

func (f *fakeLW) ListWithContext(ctx context.Context, opts metav1.ListOptions) (runtime.Object, error) {
	f.mu.Lock()
	f.calls = append(f.calls, Call{Op: "list", RV: opts.ResourceVersion, Limit: opts.Limit, Continue: opts.Continue})
	if opts.Continue != "" {
		items, rv := f.pending, f.pageRV
		f.pending = nil
		f.mu.Unlock()
		return cmList(items, rv, ""), nil
	}
	if len(f.lists) == 0 {
		f.mu.Unlock()
		f.finish()
		<-ctx.Done()
		return nil, ctx.Err()
	}
	st := f.lists[0]
	f.lists = f.lists[1:]
	f.mu.Unlock()
	if st.Error != "" {
		return nil, statusErr(st.Error)
	}
	if st.Paginated && opts.Limit > 0 && len(st.Items) > 1 {
		f.mu.Lock()
		f.pending = st.Items[1:]
		f.pageRV = st.RV
		f.mu.Unlock()
		return cmList(st.Items[:1], st.RV, "c1"), nil
	}
	return cmList(st.Items, st.RV, ""), nil
}

func cmList(items []Obj, rv, cont string) *v1.ConfigMapList {
	l := &v1.ConfigMapList{ListMeta: metav1.ListMeta{ResourceVersion: rv, Continue: cont}}
	for _, o := range items {
		l.Items = append(l.Items, *toCM(o))
	}
	return l
}

type fakeWatch struct {
	ch   chan watch.Event
	stop chan struct{}
	once sync.Once
}

func (w *fakeWatch) Stop()                          { w.once.Do(func() { close(w.stop) }) }
func (w *fakeWatch) ResultChan() <-chan watch.Event { return w.ch }

func (f *fakeLW) WatchWithContext(ctx context.Context, opts metav1.ListOptions) (watch.Interface, error) {
	f.mu.Lock()
	f.calls = append(f.calls, Call{Op: "watch", RV: opts.ResourceVersion, Bookmarks: opts.AllowWatchBookmarks})
	if len(f.watches) == 0 {
		f.mu.Unlock()
		f.finish()
		<-ctx.Done()
		return nil, ctx.Err()
	}
	st := f.watches[0]
	f.watches = f.watches[1:]
	f.mu.Unlock()
	if st.Error != "" {
		return nil, statusErr(st.Error)
	}
	w := &fakeWatch{ch: make(chan watch.Event), stop: make(chan struct{})}
	go func() {
		for _, e := range st.Events {
			var ev watch.Event
			switch e.Type {
			case "ERROR":
				s := statusErr(e.Err).(apierrors.APIStatus).Status()
				ev = watch.Event{Type: watch.Error, Object: &s}
			default:
				ev = watch.Event{Type: watch.EventType(map[string]string{"ADDED": "ADDED", "MODIFIED": "MODIFIED", "DELETED": "DELETED", "BOOKMARK": "BOOKMARK"}[e.Type]), Object: toCM(e.Obj)}
			}
			select {
			case w.ch <- ev:
			case <-w.stop:
				return
			}
		}
		if n := len(st.Events); n > 0 && st.Events[n-1].Type == "ERROR" {
			// The reflector ends the session itself on an ERROR event.
			<-w.stop
			return
		}
		if st.End == "hang" {
			// Everything is delivered; the script is over once the reflector
			// has consumed it.
			f.finish()
			<-w.stop
			return
		}
		close(w.ch)
	}()
	return w, nil
}

// handler records what a sharedIndexInformer's listeners would see.
type handler struct {
	mu  sync.Mutex
	log []HEvent
}

func (h *handler) add(e HEvent) { h.mu.Lock(); h.log = append(h.log, e); h.mu.Unlock() }

func rvOf(o interface{}) string {
	if a, err := meta.Accessor(o); err == nil {
		return a.GetResourceVersion()
	}
	return ""
}
func nameOf(o interface{}) string {
	if a, err := meta.Accessor(o); err == nil {
		return a.GetName()
	}
	return ""
}

// processDeltas is controller.go:581-613 (unexported upstream).
func processDeltas(h *handler, store cache.Store, deltas cache.Deltas, initial bool) error {
	for _, d := range deltas {
		obj := d.Object
		switch d.Type {
		case cache.Sync, cache.Replaced, cache.Added, cache.Updated:
			if old, exists, err := store.Get(obj); err == nil && exists {
				if err := store.Update(obj); err != nil {
					return err
				}
				h.add(HEvent{T: "update", Name: nameOf(obj), RV: rvOf(obj), OldRV: rvOf(old)})
			} else {
				if err := store.Add(obj); err != nil {
					return err
				}
				h.add(HEvent{T: "add", Name: nameOf(obj), RV: rvOf(obj)})
			}
		case cache.Deleted:
			if err := store.Delete(obj); err != nil {
				return err
			}
			if dfsu, ok := obj.(cache.DeletedFinalStateUnknown); ok {
				e := HEvent{T: "delete", Name: dfsu.Key, Unknown: true}
				if dfsu.Obj != nil {
					e.RV = rvOf(dfsu.Obj)
				}
				h.add(e)
			} else {
				h.add(HEvent{T: "delete", Name: nameOf(obj), RV: rvOf(obj)})
			}
		}
	}
	return nil
}

func run(c Case) Out {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	lw := &fakeLW{lists: c.Lists, watches: c.Watches, ctx: ctx, cancel: cancel}
	indexer := cache.NewIndexer(cache.DeletionHandlingMetaNamespaceKeyFunc, cache.Indexers{})
	fifo := cache.NewDeltaFIFOWithOptions(cache.DeltaFIFOOptions{
		KnownObjects:          indexer,
		EmitDeltaTypeReplaced: true,
	})
	r := cache.NewReflectorWithOptions(lw, &v1.ConfigMap{}, fifo, cache.ReflectorOptions{Name: "oracle"})
	h := &handler{}

	var popped, processed int64
	var pm sync.Mutex
	go func() {
		for {
			_, err := fifo.Pop(func(obj interface{}, initial bool) error {
				pm.Lock()
				popped++
				pm.Unlock()
				err := processDeltas(h, indexer, obj.(cache.Deltas), initial)
				pm.Lock()
				processed++
				pm.Unlock()
				return err
			})
			if err != nil {
				return
			}
		}
	}()

	for ctx.Err() == nil {
		_ = r.ListAndWatchWithContext(ctx)
	}
	// Drain: the reflector has stopped; wait for the consumer to go quiet
	// (DeltaFIFO has no length accessor): nothing popped for 150ms and every
	// popped item processed.
	time.Sleep(150 * time.Millisecond)
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		pm.Lock()
		p0 := popped
		pm.Unlock()
		time.Sleep(60 * time.Millisecond)
		pm.Lock()
		quiet := popped == p0 && popped == processed
		pm.Unlock()
		if quiet {
			break
		}
	}
	fifo.Close()

	out := Out{ID: c.ID, Events: h.log, LastSyncRV: r.LastSyncResourceVersion(), Calls: lw.calls}
	for _, o := range indexer.List() {
		out.Store = append(out.Store, fromCM(o.(*v1.ConfigMap)))
	}
	sort.Slice(out.Store, func(i, j int) bool { return out.Store[i].Name < out.Store[j].Name })
	normalise(&out)
	return out
}

// normalise sorts each run of consecutive final-state-unknown deletes by name:
// DeltaFIFO.Replace discovers them by map iteration (delta_fifo.go:580,609).
func normalise(o *Out) {
	ev := o.Events
	for i := 0; i < len(ev); {
		if !(ev[i].T == "delete" && ev[i].Unknown) {
			i++
			continue
		}
		j := i
		for j < len(ev) && ev[j].T == "delete" && ev[j].Unknown {
			j++
		}
		sort.Slice(ev[i:j], func(a, b int) bool { return ev[i+a].Name < ev[i+b].Name })
		i = j
	}
}

func main() {
	// Watch-list streaming initialisation is a separate scenario; the
	// regular list+watch path is under test here.
	os.Setenv("KUBE_FEATURE_WatchListClient", "false")
	b, err := os.ReadFile(os.Args[1])
	if err != nil {
		panic(err)
	}
	var cases []Case
	if err := json.Unmarshal(b, &cases); err != nil {
		panic(err)
	}
	outs := make([]Out, 0, len(cases))
	for _, c := range cases {
		outs = append(outs, run(c))
	}
	e := json.NewEncoder(os.Stdout)
	e.SetIndent("", " ")
	if err := e.Encode(outs); err != nil {
		panic(err)
	}
}
