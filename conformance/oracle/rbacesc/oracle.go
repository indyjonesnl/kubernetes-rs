// RBAC escalation oracle: the real registry-side escalation machinery.
//
//	confirm   rbacregistryvalidation.ConfirmNoEscalation over a
//	          DefaultRuleResolver (pkg/registry/rbac/validation/rule.go)
//	binding   rbacregistry.BindingAuthorized with the real RBAC authorizer
//	roleesc   rbacregistry.RoleEscalationAuthorized with the real RBAC authorizer
//	superuser rbacregistry.EscalationAllowed
//	covers    validation.Covers (component-helpers/auth/rbac/validation)
//	compact   rbacregistryvalidation.CompactRules + CompactString
//
// The stores behave like the informer listers (a missing object is NotFound).
package main

import (
	"context"
	"encoding/json"
	"os"

	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apiserver/pkg/authentication/user"
	"k8s.io/apiserver/pkg/authorization/authorizer"
	genericapirequest "k8s.io/apiserver/pkg/endpoints/request"
	rbacv1helpers "k8s.io/component-helpers/auth/rbac/validation"
	"k8s.io/kubernetes/pkg/apis/rbac"
	rbacregistry "k8s.io/kubernetes/pkg/registry/rbac"
	rbacregistryvalidation "k8s.io/kubernetes/pkg/registry/rbac/validation"
	rbacauthz "k8s.io/kubernetes/plugin/pkg/auth/authorizer/rbac"
)

type Case struct {
	ID                  string                      `json:"id"`
	Kind                string                      `json:"kind"`
	Roles               []rbacv1.Role               `json:"roles"`
	RoleBindings        []rbacv1.RoleBinding        `json:"roleBindings"`
	ClusterRoles        []rbacv1.ClusterRole        `json:"clusterRoles"`
	ClusterRoleBindings []rbacv1.ClusterRoleBinding `json:"clusterRoleBindings"`
	User                string                      `json:"user"`
	Groups              []string                    `json:"groups"`
	Namespace           string                      `json:"namespace"`
	Rules               []rbacv1.PolicyRule         `json:"rules"`
	Owner               []rbacv1.PolicyRule         `json:"owner"`
	RoleRef             rbacv1.RoleRef              `json:"roleRef"`
	APIGroup            string                      `json:"apiGroup"`
	Resource            string                      `json:"resource"`
	Name                string                      `json:"name"`
	NoUser              bool                        `json:"noUser"`
	NoRequestInfo       bool                        `json:"noRequestInfo"`
	NonResource         bool                        `json:"nonResource"`
}

type Out struct {
	ID      string              `json:"id"`
	Bool    *bool               `json:"bool,omitempty"`
	Error   string              `json:"error"`
	Missing []rbacv1.PolicyRule `json:"missing,omitempty"`
	Rules   []rbacv1.PolicyRule `json:"rules,omitempty"`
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

func b(v bool) *bool { return &v }

func run(c Case) Out {
	o := Out{ID: c.ID}
	g := getters{&c}
	ctx := context.Background()
	if !c.NoUser {
		ctx = genericapirequest.WithUser(ctx, &user.DefaultInfo{Name: c.User, Groups: c.Groups})
	}
	if c.Namespace != "" {
		ctx = genericapirequest.WithNamespace(ctx, c.Namespace)
	}
	authz := rbacauthz.New(g, g, g, g)
	var a authorizer.Authorizer = authz
	switch c.Kind {
	case "confirm":
		resolver := rbacregistryvalidation.NewDefaultRuleResolver(g, g, g, g)
		if err := rbacregistryvalidation.ConfirmNoEscalation(ctx, resolver, c.Rules); err != nil {
			o.Error = err.Error()
		}
	case "binding":
		ref := rbac.RoleRef{APIGroup: c.RoleRef.APIGroup, Kind: c.RoleRef.Kind, Name: c.RoleRef.Name}
		o.Bool = b(rbacregistry.BindingAuthorized(ctx, ref, c.Namespace, a))
	case "roleesc":
		if !c.NoRequestInfo {
			ctx = genericapirequest.WithRequestInfo(ctx, &genericapirequest.RequestInfo{
				IsResourceRequest: !c.NonResource,
				APIGroup:          c.APIGroup,
				Resource:          c.Resource,
				Name:              c.Name,
				Namespace:         c.Namespace,
			})
		}
		o.Bool = b(rbacregistry.RoleEscalationAuthorized(ctx, a))
	case "superuser":
		o.Bool = b(rbacregistry.EscalationAllowed(ctx))
	case "covers":
		ok, missing := rbacv1helpers.Covers(c.Owner, c.Rules)
		o.Bool = b(ok)
		o.Missing = missing
	case "compact":
		out, err := rbacregistryvalidation.CompactRules(c.Rules)
		if err != nil {
			o.Error = err.Error()
		}
		o.Rules = out
	}
	return o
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
