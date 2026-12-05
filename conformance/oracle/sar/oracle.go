// SubjectAccessReview oracle: the real REST storage for SubjectAccessReview,
// LocalSubjectAccessReview and SelfSubjectAccessReview
// (pkg/registry/authorization/*/rest.go) -- clear-selectors gate, validation,
// AuthorizationAttributesFrom / ResourceAttributesFrom (selector parsing),
// the decision to status mapping, BuildEvaluationError -- over the real RBAC
// authorizer with in-memory role getters. The review arrives as a v1 object,
// is converted to the internal type as the apiserver's decoder does, and the
// result is converted back to v1. A failure is the apierrors Status the
// handler would answer with.
package main

import (
	"context"
	"encoding/json"
	"os"

	authorizationv1 "k8s.io/api/authorization/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apiserver/pkg/authentication/user"
	genericapirequest "k8s.io/apiserver/pkg/endpoints/request"
	genericrest "k8s.io/apiserver/pkg/registry/rest"
	"k8s.io/kubernetes/pkg/api/legacyscheme"
	authorizationapi "k8s.io/kubernetes/pkg/apis/authorization"
	_ "k8s.io/kubernetes/pkg/apis/authorization/install"
	"k8s.io/kubernetes/pkg/registry/authorization/localsubjectaccessreview"
	"k8s.io/kubernetes/pkg/registry/authorization/selfsubjectaccessreview"
	"k8s.io/kubernetes/pkg/registry/authorization/subjectaccessreview"
	rbacregistryvalidation "k8s.io/kubernetes/pkg/registry/rbac/validation"
	"k8s.io/kubernetes/plugin/pkg/auth/authorizer/rbac"
)

type Caller struct {
	User   string              `json:"user"`
	UID    string              `json:"uid"`
	Groups []string            `json:"groups"`
	Extra  map[string][]string `json:"extra"`
}

type Case struct {
	ID                  string                      `json:"id"`
	Kind                string                      `json:"kind"` // sar | lsar | ssar
	Review              json.RawMessage             `json:"review"`
	PathNamespace       string                      `json:"pathNamespace"` // lsar: the request namespace
	Caller              Caller                      `json:"caller"`        // ssar: the authenticated user
	Roles               []rbacv1.Role               `json:"roles"`
	RoleBindings        []rbacv1.RoleBinding        `json:"roleBindings"`
	ClusterRoles        []rbacv1.ClusterRole        `json:"clusterRoles"`
	ClusterRoleBindings []rbacv1.ClusterRoleBinding `json:"clusterRoleBindings"`
}

type Cause struct {
	Type    string `json:"type"`
	Field   string `json:"field"`
	Message string `json:"message"`
}

type Err struct {
	Code    int32   `json:"code"`
	Reason  string  `json:"reason"`
	Message string  `json:"message"`
	Causes  []Cause `json:"causes,omitempty"`
}

type Out struct {
	ID              string `json:"id"`
	Allowed         bool   `json:"allowed"`
	Denied          bool   `json:"denied"`
	Reason          string `json:"reason"`
	EvaluationError string `json:"evaluationError"`
	Error           *Err   `json:"error,omitempty"`
}

type getters struct{ c *Case }

func (g getters) GetRole(_ context.Context, ns, name string) (*rbacv1.Role, error) {
	for i := range g.c.Roles {
		r := &g.c.Roles[i]
		if r.Namespace == ns && r.Name == name {
			return r, nil
		}
	}
	return nil, apierrors.NewNotFound(rbacv1.Resource("role"), name)
}
func (g getters) ListRoleBindings(_ context.Context, ns string) ([]*rbacv1.RoleBinding, error) {
	var out []*rbacv1.RoleBinding
	for i := range g.c.RoleBindings {
		if g.c.RoleBindings[i].Namespace == ns {
			out = append(out, &g.c.RoleBindings[i])
		}
	}
	return out, nil
}
func (g getters) GetClusterRole(_ context.Context, name string) (*rbacv1.ClusterRole, error) {
	for i := range g.c.ClusterRoles {
		if g.c.ClusterRoles[i].Name == name {
			return &g.c.ClusterRoles[i], nil
		}
	}
	return nil, apierrors.NewNotFound(rbacv1.Resource("clusterrole"), name)
}
func (g getters) ListClusterRoleBindings(_ context.Context) ([]*rbacv1.ClusterRoleBinding, error) {
	var out []*rbacv1.ClusterRoleBinding
	for i := range g.c.ClusterRoleBindings {
		out = append(out, &g.c.ClusterRoleBindings[i])
	}
	return out, nil
}

var _ rbacregistryvalidation.RoleGetter = getters{}
var _ rbacregistryvalidation.RoleBindingLister = getters{}
var _ rbacregistryvalidation.ClusterRoleGetter = getters{}
var _ rbacregistryvalidation.ClusterRoleBindingLister = getters{}

func convert(in, out runtime.Object) {
	if err := legacyscheme.Scheme.Convert(in, out, nil); err != nil {
		panic(err)
	}
}

// prep is what the create handler does to the decoded object before the
// registry sees it (handlers/create.go:165-178): wipe the system-managed
// metadata fields and make the object namespace match the request namespace
// (cleared for a cluster-scoped resource, defaulted for a namespaced one,
// a 400 on a mismatch).
func prep(obj runtime.Object, requestNamespace string) error {
	m, err := meta.Accessor(obj)
	if err != nil {
		panic(err)
	}
	genericrest.WipeObjectMetaSystemFields(m)
	return genericrest.EnsureObjectNamespaceMatchesRequestNamespace(requestNamespace, m)
}

func fail(o *Out, err error) {
	st, ok := err.(apierrors.APIStatus)
	if !ok {
		o.Error = &Err{Message: err.Error()}
		return
	}
	s := st.Status()
	e := &Err{Code: s.Code, Reason: string(s.Reason), Message: s.Message}
	if s.Details != nil {
		for _, c := range s.Details.Causes {
			e.Causes = append(e.Causes, Cause{Type: string(c.Type), Field: c.Field, Message: c.Message})
		}
	}
	o.Error = e
}

func status(o *Out, s authorizationapi.SubjectAccessReviewStatus) {
	o.Allowed, o.Denied, o.Reason, o.EvaluationError = s.Allowed, s.Denied, s.Reason, s.EvaluationError
}

func run(c Case) Out {
	o := Out{ID: c.ID}
	g := getters{&c}
	az := rbac.New(g, g, g, g)
	ctx := context.Background()
	switch c.Kind {
	case "sar":
		var v authorizationv1.SubjectAccessReview
		if err := json.Unmarshal(c.Review, &v); err != nil {
			panic(err)
		}
		in := &authorizationapi.SubjectAccessReview{}
		convert(&v, in)
		if err := prep(in, ""); err != nil {
			fail(&o, err)
			return o
		}
		res, err := subjectaccessreview.NewREST(az).Create(ctx, in, nil, nil)
		if err != nil {
			fail(&o, err)
			return o
		}
		status(&o, res.(*authorizationapi.SubjectAccessReview).Status)
	case "lsar":
		var v authorizationv1.LocalSubjectAccessReview
		if err := json.Unmarshal(c.Review, &v); err != nil {
			panic(err)
		}
		in := &authorizationapi.LocalSubjectAccessReview{}
		convert(&v, in)
		ctx = genericapirequest.WithNamespace(ctx, c.PathNamespace)
		if err := prep(in, c.PathNamespace); err != nil {
			fail(&o, err)
			return o
		}
		res, err := localsubjectaccessreview.NewREST(az).Create(ctx, in, nil, nil)
		if err != nil {
			fail(&o, err)
			return o
		}
		status(&o, res.(*authorizationapi.LocalSubjectAccessReview).Status)
	case "ssar":
		var v authorizationv1.SelfSubjectAccessReview
		if err := json.Unmarshal(c.Review, &v); err != nil {
			panic(err)
		}
		in := &authorizationapi.SelfSubjectAccessReview{}
		convert(&v, in)
		if err := prep(in, ""); err != nil {
			fail(&o, err)
			return o
		}
		ctx = genericapirequest.WithUser(ctx, &user.DefaultInfo{Name: c.Caller.User, UID: c.Caller.UID, Groups: c.Caller.Groups, Extra: c.Caller.Extra})
		res, err := selfsubjectaccessreview.NewREST(az).Create(ctx, in, nil, nil)
		if err != nil {
			fail(&o, err)
			return o
		}
		status(&o, res.(*authorizationapi.SelfSubjectAccessReview).Status)
	default:
		panic("unknown kind " + c.Kind)
	}
	return o
}

func main() {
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
