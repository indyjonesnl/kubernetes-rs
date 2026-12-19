// Watch oracle: the real client-go pipeline Reflector -> queue -> consumer
// (tools/cache/reflector.go, controller.go) driven by a scripted
// ListerWatcher, once per queue: "real" is the release-1.35 default
// (InOrderInformers: RealFIFO, PopBatch + processDeltasInBatch,
// controller.go:221-246, :615), "delta" the gate-off DeltaFIFO + processDeltas
// (delta_fifo.go, controller.go:581). A case is a queue of list responses and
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
	// Consumer: "fast" (default) or "lagging"; see gatedStore.
	Consumer string `json:"consumer,omitempty"`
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
	Queue      string   `json:"queue"`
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
			h.addDelete(obj)
		}
	}
	return nil
}

// processDeltasInBatch is controller.go:615-700 (unexported upstream). The
// indexer is a TransactionStore (*cache), so the transaction path runs.
func processDeltasInBatch(h *handler, store cache.Store, deltas []cache.Delta, initial bool) error {
	txnStore, ok := store.(cache.TransactionStore)
	if !ok {
		panic("indexer is not a TransactionStore")
	}
	txns := make([]cache.Transaction, 0)
	callbacks := make([]func(), 0)
	for _, d := range deltas {
		obj := d.Object
		switch d.Type {
		case cache.Sync, cache.Replaced, cache.Added, cache.Updated:
			if old, exists, err := store.Get(obj); err == nil && exists {
				txns = append(txns, cache.Transaction{Type: cache.TransactionTypeUpdate, Object: obj})
				callbacks = append(callbacks, func() {
					h.add(HEvent{T: "update", Name: nameOf(obj), RV: rvOf(obj), OldRV: rvOf(old)})
				})
			} else {
				txns = append(txns, cache.Transaction{Type: cache.TransactionTypeAdd, Object: obj})
				callbacks = append(callbacks, func() {
					h.add(HEvent{T: "add", Name: nameOf(obj), RV: rvOf(obj)})
				})
			}
		case cache.Deleted:
			txns = append(txns, cache.Transaction{Type: cache.TransactionTypeDelete, Object: obj})
			callbacks = append(callbacks, func() { h.addDelete(obj) })
		}
	}
	if err := txnStore.Transaction(txns...); err != nil {
		for _, i := range err.SuccessfulIndices {
			callbacks[i]()
		}
		return fmt.Errorf("not all items in the batch successfully processed: %s", err.Error())
	}
	for _, cb := range callbacks {
		cb()
	}
	return nil
}

func (h *handler) addDelete(obj interface{}) {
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

// gatedStore is the reflector's store: the unmodified DeltaFIFO, with the
// consumer's Pop calls gated so that every case is deterministic. A real
// informer's consumer goroutine races the reflector; whether Replace or a
// watch Deleted meets a not-yet-popped key then depends on scheduling. Here
// the DeltaFIFO is closed up front, which makes Pop drain what is queued and
// then return ErrFIFOClosed (delta_fifo.go:499-553) while Add / Update /
// Delete / Replace keep queueing (they never look at `closed`), so
// drain() is "pop until the queue is empty", synchronously.
//
//   consumer "fast" (default): drain after every queue write, i.e. a consumer
//     that is never behind the reflector.
//   consumer "lagging": drain only once the script is over, i.e. a consumer
//     that is behind for the whole run (everything still queued when the
//     next list or watch event arrives).
type gatedStore struct {
	cache.ReflectorStore
	drain func()
	fast  bool
}

func (g *gatedStore) Add(o interface{}) error {
	err := g.ReflectorStore.Add(o)
	if g.fast {
		g.drain()
	}
	return err
}
func (g *gatedStore) Update(o interface{}) error {
	err := g.ReflectorStore.Update(o)
	if g.fast {
		g.drain()
	}
	return err
}
func (g *gatedStore) Delete(o interface{}) error {
	err := g.ReflectorStore.Delete(o)
	if g.fast {
		g.drain()
	}
	return err
}
func (g *gatedStore) Replace(l []interface{}, rv string) error {
	err := g.ReflectorStore.Replace(l, rv)
	if g.fast {
		g.drain()
	}
	return err
}

func run(c Case, queue string) Out {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	lw := &fakeLW{lists: c.Lists, watches: c.Watches, ctx: ctx, cancel: cancel}
	indexer := cache.NewIndexer(cache.DeletionHandlingMetaNamespaceKeyFunc, cache.Indexers{})
	h := &handler{}
	var rs cache.ReflectorStore
	var drain func()
	switch queue {
	case "delta":
		fifo := cache.NewDeltaFIFOWithOptions(cache.DeltaFIFOOptions{
			KnownObjects:          indexer,
			EmitDeltaTypeReplaced: true,
		})
		fifo.Close()
		rs = fifo
		drain = func() {
			for {
				// processDeltas updates KnownObjects (the indexer) from inside
				// the synchronous Pop callback, as the real consumer does.
				_, err := fifo.Pop(func(obj interface{}, initial bool) error {
					return processDeltas(h, indexer, obj.(cache.Deltas), initial)
				})
				if err != nil {
					return
				}
			}
		}
	case "real":
		fifo := cache.NewRealFIFOWithOptions(cache.RealFIFOOptions{
			KeyFunction:  cache.MetaNamespaceKeyFunc,
			KnownObjects: indexer,
		})
		fifo.Close()
		rs = fifo
		drain = func() {
			for {
				// controller.processLoop with InOrderInformersBatchProcess.
				err := fifo.PopBatch(func(deltas []cache.Delta, initial bool) error {
					return processDeltasInBatch(h, indexer, deltas, initial)
				})
				if err != nil {
					return
				}
			}
		}
	default:
		panic("unknown queue " + queue)
	}
	gs := &gatedStore{ReflectorStore: rs, drain: drain, fast: c.Consumer != "lagging"}
	r := cache.NewReflectorWithOptions(lw, &v1.ConfigMap{}, gs, cache.ReflectorOptions{Name: "oracle"})

	for ctx.Err() == nil {
		_ = r.ListAndWatchWithContext(ctx)
	}
	// The script is over; a lagging consumer runs now.
	drain()

	out := Out{ID: c.ID, Queue: queue, Events: h.log, LastSyncRV: r.LastSyncResourceVersion(), Calls: lw.calls}
	for _, o := range indexer.List() {
		out.Store = append(out.Store, fromCM(o.(*v1.ConfigMap)))
	}
	sort.Slice(out.Store, func(i, j int) bool { return out.Store[i].Name < out.Store[j].Name })
	normalise(&out)
	return out
}

// normalise sorts each run of consecutive final-state-unknown deletes by name:
// DeltaFIFO.Replace and RealFIFO.Replace discover them by map iteration
// (delta_fifo.go:580,609; the_real_fifo.go knownObjects.ListKeys).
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
		for _, queue := range []string{"real", "delta"} {
			outs = append(outs, run(c, queue))
		}
	}
	e := json.NewEncoder(os.Stdout)
	e.SetIndent("", " ")
	if err := e.Encode(outs); err != nil {
		panic(err)
	}
}
