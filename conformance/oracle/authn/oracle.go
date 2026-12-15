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
	"crypto"
	"crypto/ecdsa"
	"crypto/elliptic"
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
	"k8s.io/apiserver/pkg/authentication/request/bearertoken"
	authenticationapi "k8s.io/kubernetes/pkg/apis/authentication"
	"k8s.io/kubernetes/pkg/registry/authentication/tokenreview"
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
	SignKey string    `json:"signKey"` // a key name from `keys`
	NoKid   bool      `json:"noKid"`   // sign without a key id (every trusted key is tried)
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
	VerifyKeys      []string `json:"verifyKeys"` // trusted public keys; default ["main"]
	ImplicitAuds    []string `json:"implicitAuds"`
	RequestedAuds   []string `json:"requestedAuds"`
	Token           Spec     `json:"token"`
	ServiceAccounts []Obj    `json:"serviceAccounts"`
	Pods            []Obj    `json:"pods"`
	Secrets         []Obj    `json:"secrets"`
	Nodes           []Obj    `json:"nodes"`
}

// TR is the TokenReview REST outcome for the same token: the registry
// (pkg/registry/authentication/tokenreview) over the bearer-token request
// authenticator wrapping the service-account token authenticator, with the
// case's implicit audiences as --api-audiences and its requestedAuds as
// spec.audiences.
type TR struct {
	Authenticated bool                `json:"authenticated"`
	Error         string              `json:"error,omitempty"`
	User          string              `json:"user,omitempty"`
	UID           string              `json:"uid,omitempty"`
	Groups        []string            `json:"groups,omitempty"`
	Extra         map[string][]string `json:"extra,omitempty"`
	Audiences     []string            `json:"audiences,omitempty"`
	APIError      string              `json:"apiError,omitempty"` // the Status message when Create fails
	APICode       int32               `json:"apiCode,omitempty"`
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
	TokenReview   *TR                 `json:"tokenReview,omitempty"`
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

func parseKey(s string) crypto.Signer {
	b, _ := pem.Decode([]byte(s))
	k, err := x509.ParsePKCS8PrivateKey(b.Bytes)
	if err != nil {
		panic(err)
	}
	return k.(crypto.Signer)
}

// signerFor mirrors signerFromRSAPrivateKey / signerFromECDSAPrivateKey
// (pkg/serviceaccount/jwt.go), with the key id optionally left out.
func signerFor(key crypto.Signer, noKid bool) jose.Signer {
	pub, _ := x509.MarshalPKIXPublicKey(key.Public())
	h := sha256.Sum256(pub)
	kid := base64.RawURLEncoding.EncodeToString(h[:])
	if noKid {
		kid = ""
	}
	alg := jose.RS256
	if ek, ok := key.(*ecdsa.PrivateKey); ok {
		switch ek.Curve {
		case elliptic.P256():
			alg = jose.ES256
		case elliptic.P384():
			alg = jose.ES384
		case elliptic.P521():
			alg = jose.ES512
		}
	}
	signer, err := jose.NewSigner(jose.SigningKey{Algorithm: alg, Key: &jose.JSONWebKey{
		Algorithm: string(alg), Key: key, KeyID: kid, Use: "sig"}}, nil)
	if err != nil {
		panic(err)
	}
	return signer
}

func tokenReview(auth authenticator.Token, c *Case, tok string) *TR {
	rest := tokenreview.NewREST(bearertoken.New(auth), c.ImplicitAuds)
	in := &authenticationapi.TokenReview{Spec: authenticationapi.TokenReviewSpec{Token: tok, Audiences: c.RequestedAuds}}
	res, err := rest.Create(context.Background(), in, nil, nil)
	if err != nil {
		t := &TR{APIError: err.Error()}
		if st, ok := err.(apierrors.APIStatus); ok {
			t.APICode = st.Status().Code
		}
		return t
	}
	st := res.(*authenticationapi.TokenReview).Status
	t := &TR{Authenticated: st.Authenticated, Error: st.Error, Audiences: st.Audiences}
	if st.Authenticated || st.User.Username != "" {
		t.User, t.UID, t.Groups = st.User.Username, st.User.UID, st.User.Groups
		t.Extra = map[string][]string{}
		for k, v := range st.User.Extra {
			t.Extra[k] = []string(v)
		}
	}
	return t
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
	keys := map[string]crypto.Signer{}
	for n, p := range in.Keys {
		keys[n] = parseKey(p)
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
			if c.Token.Iss != nil || c.Token.NoKid {
				// GenerateToken forces the generator's own issuer and always sets
				// the key id; an issuer override or a key-id-less token needs the
				// builder used directly.
				var err error
				if c.Token.Iss == nil {
					cl.Issuer = "https://kubernetes.default.svc"
				}
				tok, err = jwt.Signed(signerFor(keys[sk], c.Token.NoKid)).Claims(private{Kubernetes: c.Token.K8s}).Claims(cl).CompactSerialize()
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
		vk := c.VerifyKeys
		if len(vk) == 0 {
			vk = []string{"main"}
		}
		var pubs []interface{}
		for _, n := range vk {
			pubs = append(pubs, keys[n].Public())
		}
		getter, err := serviceaccount.StaticPublicKeysGetter(pubs)
		if err != nil {
			panic(err)
		}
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
		o.TokenReview = tokenReview(auth, c, tok)
		outs = append(outs, o)
	}
	b, _ := json.Marshal(outs)
	fmt.Println(string(b))
}
