// Authentication oracle: the real pkg/serviceaccount JWTTokenAuthenticator
// (hasCorrectIssuer -> signature over the static public-key getter -> issuer,
// audience and validator checks) with the real claims validator over
// in-memory object getters that behave like the apiserver's storage-backed
// ones (a missing object is a NotFound). Tokens are minted by the real
// JWTTokenGenerator from the case's claim spec (RSA PKCS1v15 is
// deterministic), then handed to the Rust test verbatim. Times are absolute
// (year 2000 = past, 2100 = future) so the result does not depend on now().
package main

import (
	"context"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"os"
	"time"

	jose "gopkg.in/go-jose/go-jose.v2"
	"gopkg.in/go-jose/go-jose.v2/jwt"
	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apiserver/pkg/authentication/authenticator"
	"k8s.io/kubernetes/pkg/serviceaccount"
)

type Ref struct {
	Name string `json:"name,omitempty"`
	UID  string `json:"uid,omitempty"`
}

type K8sClaims struct {
	Namespace string `json:"namespace,omitempty"`
	Svcacct   Ref    `json:"serviceaccount,omitempty"`
	Pod       *Ref   `json:"pod,omitempty"`
	Secret    *Ref   `json:"secret,omitempty"`
	Node      *Ref   `json:"node,omitempty"`
	WarnAfter *int64 `json:"warnafter,omitempty"`
}

type private struct {
	Kubernetes K8sClaims `json:"kubernetes.io,omitempty"`
}

type Obj struct {
	Namespace   string `json:"namespace"`
	Name        string `json:"name"`
	UID         string `json:"uid"`
	Deleted     bool   `json:"deleted"`     // deletionTimestamp in the year 2000
	Terminating bool   `json:"terminating"` // deletionTimestamp in the year 2100
}

type Spec struct {
	Raw     string    `json:"raw"`     // used verbatim when non-empty
	SignKey string    `json:"signKey"` // main|other
	Iss     *string   `json:"iss"`
	Sub     string    `json:"sub"`
	Aud     []string  `json:"aud"`
	Exp     int64     `json:"exp"`
	Nbf     int64     `json:"nbf"`
	Iat     int64     `json:"iat"`
	ID      string    `json:"jti"`
	K8s     K8sClaims `json:"k8s"`
}

type Case struct {
	ID              string   `json:"id"`
	Issuers         []string `json:"issuers"`
	ImplicitAuds    []string `json:"implicitAuds"`
	RequestedAuds   []string `json:"requestedAuds"`
	Token           Spec     `json:"token"`
	ServiceAccounts []Obj    `json:"serviceAccounts"`
	Pods            []Obj    `json:"pods"`
	Secrets         []Obj    `json:"secrets"`
	Nodes           []Obj    `json:"nodes"`
}

type Out struct {
	ID            string              `json:"id"`
	Token         string              `json:"token"`
	Authenticated bool                `json:"authenticated"`
	Error         string              `json:"error,omitempty"`
	User          string              `json:"user,omitempty"`
	UID           string              `json:"uid,omitempty"`
	Groups        []string            `json:"groups,omitempty"`
	Extra         map[string][]string `json:"extra,omitempty"`
	Audiences     []string            `json:"audiences,omitempty"`
}

type Input struct {
	Keys  map[string]string `json:"keys"`
	Cases []Case            `json:"cases"`
}

type getters struct{ c *Case }

func find(objs []Obj, ns, name string) *Obj {
	for i := range objs {
		if objs[i].Namespace == ns && objs[i].Name == name {
			return &objs[i]
		}
	}
	return nil
}

func meta(o *Obj) metav1.ObjectMeta {
	m := metav1.ObjectMeta{Namespace: o.Namespace, Name: o.Name, UID: types.UID(o.UID)}
	if o.Deleted {
		t := metav1.NewTime(time.Unix(946684800, 0))
		m.DeletionTimestamp = &t
	}
	if o.Terminating {
		t := metav1.NewTime(time.Unix(4102444800, 0))
		m.DeletionTimestamp = &t
	}
	return m
}

func (g getters) GetServiceAccount(ns, name string) (*v1.ServiceAccount, error) {
	if o := find(g.c.ServiceAccounts, ns, name); o != nil {
		return &v1.ServiceAccount{ObjectMeta: meta(o)}, nil
	}
	return nil, apierrors.NewNotFound(schema.GroupResource{Resource: "serviceaccounts"}, name)
}
func (g getters) GetPod(ns, name string) (*v1.Pod, error) {
	if o := find(g.c.Pods, ns, name); o != nil {
		return &v1.Pod{ObjectMeta: meta(o)}, nil
	}
	return nil, apierrors.NewNotFound(schema.GroupResource{Resource: "pods"}, name)
}
func (g getters) GetSecret(ns, name string) (*v1.Secret, error) {
	if o := find(g.c.Secrets, ns, name); o != nil {
		return &v1.Secret{ObjectMeta: meta(o)}, nil
	}
	return nil, apierrors.NewNotFound(schema.GroupResource{Resource: "secrets"}, name)
}
func (g getters) GetNode(name string) (*v1.Node, error) {
	if o := find(g.c.Nodes, "", name); o != nil {
		return &v1.Node{ObjectMeta: meta(o)}, nil
	}
	return nil, apierrors.NewNotFound(schema.GroupResource{Resource: "nodes"}, name)
}

func parseKey(s string) *rsa.PrivateKey {
	b, _ := pem.Decode([]byte(s))
	k, err := x509.ParsePKCS8PrivateKey(b.Bytes)
	if err != nil {
		panic(err)
	}
	return k.(*rsa.PrivateKey)
}

func main() {
	raw, err := os.ReadFile(os.Args[1])
	if err != nil {
		panic(err)
	}
	var in Input
	if err := json.Unmarshal(raw, &in); err != nil {
		panic(err)
	}
	keys := map[string]*rsa.PrivateKey{}
	for n, p := range in.Keys {
		keys[n] = parseKey(p)
	}
	getter, err := serviceaccount.StaticPublicKeysGetter([]interface{}{keys["main"].Public()})
	if err != nil {
		panic(err)
	}
	outs := []Out{}
	for i := range in.Cases {
		c := &in.Cases[i]
		o := Out{ID: c.ID}
		tok := c.Token.Raw
		if tok == "" {
			sk := c.Token.SignKey
			if sk == "" {
				sk = "main"
			}
			gen, err := serviceaccount.JWTTokenGenerator("https://kubernetes.default.svc", keys[sk])
			if err != nil {
				panic(err)
			}
			cl := &jwt.Claims{Subject: c.Token.Sub, ID: c.Token.ID}
			if c.Token.Iss != nil {
				cl.Issuer = *c.Token.Iss
			}
			if len(c.Token.Aud) > 0 {
				cl.Audience = jwt.Audience(c.Token.Aud)
			}
			if c.Token.Exp != 0 {
				cl.Expiry = jwt.NewNumericDate(time.Unix(c.Token.Exp, 0))
			}
			if c.Token.Nbf != 0 {
				cl.NotBefore = jwt.NewNumericDate(time.Unix(c.Token.Nbf, 0))
			}
			if c.Token.Iat != 0 {
				cl.IssuedAt = jwt.NewNumericDate(time.Unix(c.Token.Iat, 0))
			}
			if c.Token.Iss != nil {
				// GenerateToken forces the generator's own issuer; an issuer
				// override needs the builder used directly.
				pub, _ := x509.MarshalPKIXPublicKey(keys[sk].Public())
				h := sha256.Sum256(pub)
				signer, err := jose.NewSigner(jose.SigningKey{Algorithm: jose.RS256, Key: &jose.JSONWebKey{
					Algorithm: "RS256", Key: keys[sk], KeyID: base64.RawURLEncoding.EncodeToString(h[:]), Use: "sig"}}, nil)
				if err != nil {
					panic(err)
				}
				tok, err = jwt.Signed(signer).Claims(private{Kubernetes: c.Token.K8s}).Claims(cl).CompactSerialize()
				if err != nil {
					panic(err)
				}
			} else {
				tok, err = gen.GenerateToken(context.Background(), cl, private{Kubernetes: c.Token.K8s})
				if err != nil {
					panic(err)
				}
			}
		}
		o.Token = tok
		auth := serviceaccount.JWTTokenAuthenticator(c.Issuers, getter, authenticator.Audiences(c.ImplicitAuds), serviceaccount.NewValidator(getters{c}))
		ctx := context.Background()
		if c.RequestedAuds != nil {
			ctx = authenticator.WithAudiences(ctx, c.RequestedAuds)
		}
		resp, ok, err := auth.AuthenticateToken(ctx, tok)
		if err != nil {
			o.Error = err.Error()
		}
		o.Authenticated = ok
		if ok && resp != nil {
			o.User = resp.User.GetName()
			o.UID = resp.User.GetUID()
			o.Groups = resp.User.GetGroups()
			o.Extra = resp.User.GetExtra()
			o.Audiences = []string(resp.Audiences)
		}
		outs = append(outs, o)
	}
	b, _ := json.Marshal(outs)
	fmt.Println(string(b))
}
