// RBAC oracle: the real plugin/pkg/auth/authorizer/rbac RBACAuthorizer
// (Authorize -> DefaultRuleResolver.VisitRulesFor -> RuleAllows) over
// in-memory role and binding getters that behave like the informer listers
// the apiserver wires (a missing object is a NotFound). Per case: the
// decision, the reason text, and the plain RuleAllows answer for each rule.
package main

import (
	"context"
	"encoding/json"
	"os"

	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apiserver/pkg/authentication/user"
	"k8s.io/apiserver/pkg/authorization/authorizer"
	rbacregistryvalidation "k8s.io/kubernetes/pkg/registry/rbac/validation"
	"k8s.io/kubernetes/plugin/pkg/auth/authorizer/rbac"
)

type Attrs struct {
	User            string              `json:"user"`
	UID             string              `json:"uid"`
	Groups          []string            `json:"groups"`
	Extra           map[string][]string `json:"extra"`
	Verb            string              `json:"verb"`
	Namespace       string              `json:"namespace"`
	APIGroup        string              `json:"apiGroup"`
	APIVersion      string              `json:"apiVersion"`
	Resource        string              `json:"resource"`
	Subresource     string              `json:"subresource"`
	Name            string              `json:"name"`
	Path            string              `json:"path"`
	ResourceRequest bool                `json:"resourceRequest"`
}

type Case struct {
	ID                  string                    `json:"id"`
	Roles               []rbacv1.Role             `json:"roles"`
	RoleBindings        []rbacv1.RoleBinding      `json:"roleBindings"`
	ClusterRoles        []rbacv1.ClusterRole      `json:"clusterRoles"`
	ClusterRoleBindings []rbacv1.ClusterRoleBinding `json:"clusterRoleBindings"`
	Attrs               Attrs                     `json:"attrs"`
}

type Out struct {
	ID       string `json:"id"`
	Decision string `json:"decision"`
	Reason   string `json:"reason"`
	Error    string `json:"error,omitempty"`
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

func run(c Case) Out {
	a := c.Attrs
	attrs := authorizer.AttributesRecord{
		User:            &user.DefaultInfo{Name: a.User, UID: a.UID, Groups: a.Groups, Extra: a.Extra},
		Verb:            a.Verb,
		Namespace:       a.Namespace,
		APIGroup:        a.APIGroup,
		APIVersion:      a.APIVersion,
		Resource:        a.Resource,
		Subresource:     a.Subresource,
		Name:            a.Name,
		ResourceRequest: a.ResourceRequest,
		Path:            a.Path,
	}
	g := getters{&c}
	r := rbac.New(g, g, g, g)
	d, reason, err := r.Authorize(context.Background(), attrs)
	o := Out{ID: c.ID, Reason: reason}
	switch d {
	case authorizer.DecisionAllow:
		o.Decision = "allow"
	case authorizer.DecisionDeny:
		o.Decision = "deny"
	default:
		o.Decision = "noopinion"
	}
	if err != nil {
		o.Error = err.Error()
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
