// Validation oracle: run the real registry strategies through
// rest.BeforeCreate / rest.BeforeUpdate (rest/create.go, rest/update.go), the
// same boundary Rust's registry::rest::before_create/before_update ports.
// Input is the versioned JSON a client would send; it is decoded with
// Codecs.UniversalDecoder (defaulting + conversion to internal) exactly as the
// request path does. Output: the Status the error becomes
// (ErrorToAPIStatus), the warnings recorded, and, on success, the prepared
// object encoded back to the request's version.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	genericapirequest "k8s.io/apiserver/pkg/endpoints/request"
	"k8s.io/apiserver/pkg/registry/rest"
	"k8s.io/apiserver/pkg/warning"
	"k8s.io/apiserver/pkg/endpoints/handlers/responsewriters"
	"k8s.io/kubernetes/pkg/api/legacyscheme"

	_ "k8s.io/kubernetes/pkg/apis/apps/install"
	_ "k8s.io/kubernetes/pkg/apis/autoscaling/install"
	_ "k8s.io/kubernetes/pkg/apis/batch/install"
	_ "k8s.io/kubernetes/pkg/apis/core/install"
	_ "k8s.io/kubernetes/pkg/apis/discovery/install"
	_ "k8s.io/kubernetes/pkg/apis/events/install"
	_ "k8s.io/kubernetes/pkg/apis/networking/install"
	_ "k8s.io/kubernetes/pkg/apis/policy/install"
	_ "k8s.io/kubernetes/pkg/apis/rbac/install"
	_ "k8s.io/kubernetes/pkg/apis/scheduling/install"
	_ "k8s.io/kubernetes/pkg/apis/storage/install"

	"k8s.io/kubernetes/pkg/registry/apps/daemonset"
	"k8s.io/kubernetes/pkg/registry/apps/controllerrevision"
	"k8s.io/kubernetes/pkg/registry/apps/deployment"
	"k8s.io/kubernetes/pkg/registry/apps/replicaset"
	"k8s.io/kubernetes/pkg/registry/apps/statefulset"
	"k8s.io/kubernetes/pkg/registry/autoscaling/horizontalpodautoscaler"
	"k8s.io/kubernetes/pkg/registry/batch/cronjob"
	"k8s.io/kubernetes/pkg/registry/batch/job"
	"k8s.io/kubernetes/pkg/registry/core/configmap"
	"k8s.io/kubernetes/pkg/registry/core/endpoint"
	"k8s.io/kubernetes/pkg/registry/core/event"
	"k8s.io/kubernetes/pkg/registry/core/limitrange"
	"k8s.io/kubernetes/pkg/registry/core/namespace"
	"k8s.io/kubernetes/pkg/registry/core/node"
	"k8s.io/kubernetes/pkg/registry/core/persistentvolume"
	"k8s.io/kubernetes/pkg/registry/core/persistentvolumeclaim"
	"k8s.io/kubernetes/pkg/registry/core/pod"
	"k8s.io/kubernetes/pkg/registry/core/podtemplate"
	"k8s.io/kubernetes/pkg/registry/core/replicationcontroller"
	"k8s.io/kubernetes/pkg/registry/core/resourcequota"
	"k8s.io/kubernetes/pkg/registry/core/secret"
	"k8s.io/kubernetes/pkg/registry/core/service"
	"k8s.io/kubernetes/pkg/registry/core/serviceaccount"
	"k8s.io/kubernetes/pkg/registry/discovery/endpointslice"
	"k8s.io/kubernetes/pkg/registry/networking/ingress"
	"k8s.io/kubernetes/pkg/registry/networking/ingressclass"
	"k8s.io/kubernetes/pkg/registry/networking/ipaddress"
	"k8s.io/kubernetes/pkg/registry/networking/networkpolicy"
	"k8s.io/kubernetes/pkg/registry/networking/servicecidr"
	"k8s.io/kubernetes/pkg/registry/policy/poddisruptionbudget"
	"k8s.io/kubernetes/pkg/registry/rbac/role"
	"k8s.io/kubernetes/pkg/registry/rbac/rolebinding"
	"k8s.io/kubernetes/pkg/registry/scheduling/priorityclass"
	"k8s.io/kubernetes/pkg/registry/storage/storageclass"
)

type kase struct {
	ID         string          `json:"id"`
	Op         string          `json:"op"` // create | update
	APIVersion string          `json:"apiVersion"`
	Kind       string          `json:"kind"`
	Namespace  string          `json:"namespace"`
	Object     json.RawMessage `json:"object"`
	Old        json.RawMessage `json:"old"`
	// "status", "resize" or "ephemeralcontainers"; updates only.
	Subresource string `json:"subresource"`
}

type result struct {
	ID       string          `json:"id"`
	OK       bool            `json:"ok"`
	Status   json.RawMessage `json:"status,omitempty"`
	Warnings []string        `json:"warnings"`
	Object   json.RawMessage `json:"object,omitempty"`
	Error    string          `json:"error,omitempty"`
}

type recorder struct{ w []string }

func (r *recorder) AddWarning(agent, text string) { r.w = append(r.w, text) }

type both interface {
	rest.RESTCreateStrategy
	rest.RESTUpdateStrategy
}

var strategies = map[string]both{
	"/Pod":                                pod.Strategy,
	"/Node":                               node.Strategy,
	"/Namespace":                          namespace.Strategy,
	"/ConfigMap":                          configmap.Strategy,
	"/Secret":                             secret.Strategy,
	"/ServiceAccount":                     serviceaccount.Strategy,
	"/PersistentVolume":                   persistentvolume.Strategy,
	"/PersistentVolumeClaim":              persistentvolumeclaim.Strategy,
	"/ReplicationController":              replicationcontroller.Strategy,
	"/LimitRange":                         limitrange.Strategy,
	"/ResourceQuota":                      resourcequota.Strategy,
	"/Endpoints":                          endpoint.Strategy,
	"apps/Deployment":                     deployment.Strategy,
	"apps/ReplicaSet":                     replicaset.Strategy,
	"apps/StatefulSet":                    statefulset.Strategy,
	"apps/DaemonSet":                      daemonset.Strategy,
	"batch/Job":                           job.Strategy,
	"batch/CronJob":                       cronjob.Strategy,
	"autoscaling/HorizontalPodAutoscaler": horizontalpodautoscaler.Strategy,
	"networking.k8s.io/Ingress":           ingress.Strategy,
	"networking.k8s.io/NetworkPolicy":     networkpolicy.Strategy,
	"policy/PodDisruptionBudget":          poddisruptionbudget.Strategy,
	"storage.k8s.io/StorageClass":         storageclass.Strategy,
	"discovery.k8s.io/EndpointSlice":      endpointslice.Strategy,
	"rbac.authorization.k8s.io/Role":      role.Strategy,
	"rbac.authorization.k8s.io/RoleBinding": rolebinding.Strategy,
	"scheduling.k8s.io/PriorityClass":     priorityclass.Strategy,
	"/PodTemplate":                        podtemplate.Strategy,
	"apps/ControllerRevision":             controllerrevision.Strategy,
	"networking.k8s.io/IngressClass":      ingressclass.Strategy,
	"networking.k8s.io/ServiceCIDR":       servicecidr.Strategy,
	"networking.k8s.io/IPAddress":         ipaddress.Strategy,
	"/Service":                            service.Strategy,
	"/Event":                              event.Strategy,
	"events.k8s.io/Event":                 event.Strategy,
}

var subresourceStrategies = map[string]rest.RESTUpdateStrategy{
	"status /Pod":                                       pod.StatusStrategy,
	"resize /Pod":                                       pod.ResizeStrategy,
	"ephemeralcontainers /Pod":                          pod.EphemeralContainersStrategy,
	"status /Node":                                      node.StatusStrategy,
	"status /Namespace":                                 namespace.StatusStrategy,
	"status /PersistentVolume":                          persistentvolume.StatusStrategy,
	"status /PersistentVolumeClaim":                     persistentvolumeclaim.StatusStrategy,
	"status /ReplicationController":                     replicationcontroller.StatusStrategy,
	"status /ResourceQuota":                             resourcequota.StatusStrategy,
	"status apps/Deployment":                            deployment.StatusStrategy,
	"status apps/ReplicaSet":                            replicaset.StatusStrategy,
	"status apps/StatefulSet":                           statefulset.StatusStrategy,
	"status apps/DaemonSet":                             daemonset.StatusStrategy,
	"status batch/Job":                                  job.StatusStrategy,
	"status batch/CronJob":                              cronjob.StatusStrategy,
	"status autoscaling/HorizontalPodAutoscaler":        horizontalpodautoscaler.StatusStrategy,
	"status /Service":                                   service.StatusStrategy,
	"status networking.k8s.io/Ingress":                  ingress.StatusStrategy,
	"status policy/PodDisruptionBudget":                 poddisruptionbudget.StatusStrategy,
	"status networking.k8s.io/ServiceCIDR":              servicecidr.StatusStrategy,
}

func decode(raw []byte) (runtime.Object, error) {
	obj, _, err := legacyscheme.Codecs.UniversalDecoder().Decode(raw, nil, nil)
	return obj, err
}

func fill(obj runtime.Object, rv string) {
	m, _ := metaAccessor(obj)
	rest.FillObjectMetaSystemFields(m)
	if rv != "" {
		m.SetResourceVersion(rv)
	}
}

func run(c kase) result {
	r := result{ID: c.ID, Warnings: []string{}}
	gv, _ := schema.ParseGroupVersion(c.APIVersion)
	st, ok := strategies[gv.Group+"/"+c.Kind]
	var update rest.RESTUpdateStrategy = st
	if c.Subresource != "" {
		update, ok = subresourceStrategies[c.Subresource+" "+gv.Group+"/"+c.Kind]
	}
	if !ok {
		r.Error = "no strategy for " + gv.Group + "/" + c.Kind
		return r
	}
	rec := &recorder{}
	ctx := warning.WithWarningRecorder(context.Background(), rec)
	ctx = genericapirequest.WithNamespace(ctx, c.Namespace)
	ctx = genericapirequest.WithRequestInfo(ctx, &genericapirequest.RequestInfo{
		APIGroup: gv.Group, APIVersion: gv.Version, Verb: c.Op, Namespace: c.Namespace, Subresource: c.Subresource})

	obj, err := decode(c.Object)
	if err != nil {
		r.Error = "decode: " + err.Error()
		return r
	}
	var opErr error
	switch c.Op {
	case "create":
		fill(obj, "")
		opErr = rest.BeforeCreate(st, ctx, obj)
	case "update":
		old, err := decode(c.Old)
		if err != nil {
			r.Error = "decode old: " + err.Error()
			return r
		}
		fill(old, "1")
		// The new object arrives with the stored UID and resourceVersion.
		om, _ := metaAccessor(old)
		nm, _ := metaAccessor(obj)
		if nm.GetUID() == "" {
			nm.SetUID(om.GetUID())
		}
		if nm.GetResourceVersion() == "" {
			nm.SetResourceVersion("1")
		}
		opErr = rest.BeforeUpdate(update, ctx, obj, old)
	}
	r.Warnings = append(r.Warnings, rec.w...)
	if opErr != nil {
		s := responsewriters.ErrorToAPIStatus(opErr)
		r.Status, _ = json.Marshal(s)
		return r
	}
	r.OK = true
	out, err := runtime.Encode(legacyscheme.Codecs.LegacyCodec(gv), obj)
	if err != nil {
		r.Error = "encode: " + err.Error()
		return r
	}
	// Generated at request time; not part of what is compared.
	var m map[string]interface{}
	if json.Unmarshal(out, &m) == nil {
		if md, ok := m["metadata"].(map[string]interface{}); ok {
			delete(md, "uid")
			delete(md, "creationTimestamp")
		}
		out, _ = json.Marshal(m)
	}
	r.Object = out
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
	out := make([]result, 0, len(cases))
	for _, c := range cases {
		out = append(out, run(c))
	}
	if err := json.NewEncoder(os.Stdout).Encode(out); err != nil {
		fmt.Fprintln(os.Stderr, err)
	}
	_ = apierrors.IsNotFound
	_ = metav1.StatusFailure
}

func metaAccessor(obj runtime.Object) (metav1.Object, error) {
	return meta.Accessor(obj)
}
