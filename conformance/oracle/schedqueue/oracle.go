// Scheduling-queue oracle: drive the real PriorityQueue (activeQ ordered by
// queuesort.PrioritySort) with scripted operations on a fake clock and record
// the pods in the order Pop returns them, plus the pods still pending.
//   add    {pod}          PriorityQueue.Add
//   update {old, pod}     PriorityQueue.Update
//   delete {pod}          PriorityQueue.Delete
//   step   {ms}           advance the fake clock
//   pop                   Pop (+ Done); the case guarantees activeQ is not empty
//   less   {a, b}         PrioritySort.Less on two QueuedPodInfos with the
//                         given pod and timestamp (ms)
package main

import (
	"context"
	"encoding/json"
	"os"
	"sort"
	"time"

	v1 "k8s.io/api/core/v1"
	"k8s.io/client-go/informers"
	clientsetfake "k8s.io/client-go/kubernetes/fake"
	"k8s.io/klog/v2"
	testingclock "k8s.io/utils/clock/testing"
	internalqueue "k8s.io/kubernetes/pkg/scheduler/backend/queue"
	"k8s.io/kubernetes/pkg/scheduler/framework"
	"k8s.io/kubernetes/pkg/scheduler/framework/plugins/queuesort"
	fwk "k8s.io/kube-scheduler/framework"
	schedmetrics "k8s.io/kubernetes/pkg/scheduler/metrics"
)

type Item struct {
	Pod *v1.Pod `json:"pod"`
	Ms  int64   `json:"ms"`
}

type Op struct {
	Op  string  `json:"op"`
	Pod *v1.Pod `json:"pod"`
	Old *v1.Pod `json:"old"`
	Ms  int64   `json:"ms"`
	A   *Item   `json:"a"`
	B   *Item   `json:"b"`
}

type Case struct {
	ID  string `json:"id"`
	Ops []Op   `json:"ops"`
}

type Out struct {
	ID      string   `json:"id"`
	Popped  []string `json:"popped"`
	Less    []bool   `json:"less,omitempty"`
	Pending []string `json:"pending"`
}

func name(p *v1.Pod) string {
	ns := p.Namespace
	if ns == "" {
		ns = "default"
	}
	return ns + "/" + p.Name
}

func run(c Case) Out {
	o := Out{ID: c.ID, Popped: []string{}, Pending: []string{}}
	logger := klog.Background()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	epoch := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	fc := testingclock.NewFakeClock(epoch)
	informerFactory := informers.NewSharedInformerFactory(clientsetfake.NewClientset(), 0)
	less := (&queuesort.PrioritySort{}).Less
	q := internalqueue.NewPriorityQueue(less, informerFactory, internalqueue.WithClock(fc), internalqueue.WithMetricsRecorder(schedmetrics.NewMetricsAsyncRecorder(3, 20*time.Microsecond, ctx.Done())))
	for _, op := range c.Ops {
		switch op.Op {
		case "add":
			q.Add(logger, op.Pod)
		case "update":
			q.Update(logger, op.Old, op.Pod)
		case "delete":
			q.Delete(op.Pod)
		case "step":
			fc.Step(time.Duration(op.Ms) * time.Millisecond)
		case "pop":
			p, err := q.Pop(logger)
			if err != nil {
				o.Popped = append(o.Popped, "error: "+err.Error())
				continue
			}
			o.Popped = append(o.Popped, name(p.Pod))
			q.Done(p.Pod.UID)
		case "less":
			mk := func(i *Item) fwk.QueuedPodInfo {
				return &framework.QueuedPodInfo{PodInfo: &framework.PodInfo{Pod: i.Pod}, Timestamp: epoch.Add(time.Duration(i.Ms) * time.Millisecond)}
			}
			o.Less = append(o.Less, less(mk(op.A), mk(op.B)))
		}
	}
	pending, _ := q.PendingPods()
	for _, p := range pending {
		o.Pending = append(o.Pending, name(p))
	}
	sort.Strings(o.Pending)
	return o
}

func main() {
	schedmetrics.Register()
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
