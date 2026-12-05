// Bootstrap-token authenticator oracle: the real
// plugin/pkg/auth/authenticator/token/bootstrap TokenAuthenticator, backed by
// a Secret lister (informer cache) for "kube-system". A case is a bearer token
// and optionally one Secret in the cache. Output per case: ok, error, user
// name and groups.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	corev1listers "k8s.io/client-go/listers/core/v1"
	"k8s.io/client-go/tools/cache"

	"k8s.io/kubernetes/plugin/pkg/auth/authenticator/token/bootstrap"
)

type SecretSpec struct {
	Name      string             `json:"name"`
	Namespace string             `json:"namespace"`
	Type      string             `json:"type"`
	Data      *map[string]string `json:"data"` // null => Secret.Data == nil
	Deleted   bool               `json:"deleted"`
}

type Case struct {
	ID     string      `json:"id"`
	Token  string      `json:"token"`
	Secret *SecretSpec `json:"secret"`
}

type Out struct {
	ID     string   `json:"id"`
	OK     bool     `json:"ok"`
	Error  string   `json:"error,omitempty"`
	User   string   `json:"user,omitempty"`
	Groups []string `json:"groups"`
}

func main() {
	raw, err := os.ReadFile(os.Args[1])
	if err != nil {
		panic(err)
	}
	var cases []Case
	if err := json.Unmarshal(raw, &cases); err != nil {
		panic(err)
	}
	outs := []Out{}
	for _, c := range cases {
		indexer := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{cache.NamespaceIndex: cache.MetaNamespaceIndexFunc})
		if c.Secret != nil {
			s := &corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{Name: c.Secret.Name, Namespace: c.Secret.Namespace},
				Type:       corev1.SecretType(c.Secret.Type),
			}
			if c.Secret.Data != nil {
				s.Data = map[string][]byte{}
				for k, v := range *c.Secret.Data {
					s.Data[k] = []byte(v)
				}
			}
			if c.Secret.Deleted {
				now := metav1.NewTime(time.Now())
				s.DeletionTimestamp = &now
			}
			if err := indexer.Add(s); err != nil {
				panic(err)
			}
		}
		lister := corev1listers.NewSecretLister(indexer).Secrets("kube-system")
		a := bootstrap.NewTokenAuthenticator(lister)
		resp, ok, err := a.AuthenticateToken(context.Background(), c.Token)
		o := Out{ID: c.ID, OK: ok, Groups: []string{}}
		if err != nil {
			o.Error = err.Error()
		}
		if resp != nil && resp.User != nil {
			o.User = resp.User.GetName()
			o.Groups = append([]string{}, resp.User.GetGroups()...)
		}
		outs = append(outs, o)
	}
	b, _ := json.Marshal(outs)
	fmt.Println(string(b))
}
