// Request-authenticator oracle: the real headerrequest.New (front-proxy
// headers), anonymous.NewAuthenticator, union.New / union.NewFailOnError and
// group.NewAuthenticatedGroupAdder. A case is a chain of authenticator specs
// run over a header set and a URL path. Output per case: the construction
// error, (ok, error), the resulting user, and the headers that remain after
// authentication (header names lowercased).
package main

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"strings"

	apiserver "k8s.io/apiserver/pkg/apis/apiserver"
	"k8s.io/apiserver/pkg/authentication/authenticator"
	"k8s.io/apiserver/pkg/authentication/group"
	"k8s.io/apiserver/pkg/authentication/request/anonymous"
	"k8s.io/apiserver/pkg/authentication/request/headerrequest"
	"k8s.io/apiserver/pkg/authentication/request/union"
	"k8s.io/apiserver/pkg/authentication/user"
)


type Spec struct {
	Type   string   `json:"type"` // requestheader | anonymous | stub
	Name   []string `json:"name,omitempty"`
	UID    []string `json:"uid,omitempty"`
	Group  []string `json:"group,omitempty"`
	Extra  []string `json:"extra,omitempty"`
	Paths  []string `json:"paths,omitempty"`
	Result string   `json:"result,omitempty"` // ok | notok | error
	User   string   `json:"user,omitempty"`
	Err    string   `json:"err,omitempty"`
}

type Case struct {
	ID          string      `json:"id"`
	Headers     [][2]string `json:"headers"`
	Path        string      `json:"path"`
	Chain       []Spec      `json:"chain"`
	FailOnError bool        `json:"failOnError"`
	AddGroup    bool        `json:"addAuthenticatedGroup"`
}

type Out struct {
	ID       string              `json:"id"`
	NewError string              `json:"newError,omitempty"`
	OK       bool                `json:"ok"`
	Error    string              `json:"error,omitempty"`
	User     string              `json:"user,omitempty"`
	UID      string              `json:"uid,omitempty"`
	Groups   []string            `json:"groups"`
	Extra    map[string][]string `json:"extra"`
	Remain   map[string][]string `json:"remaining"`
}

func build(s Spec) (authenticator.Request, error) {
	switch s.Type {
	case "requestheader":
		return headerrequest.New(s.Name, s.UID, s.Group, s.Extra)
	case "anonymous":
		var cs []apiserver.AnonymousAuthCondition
		for _, p := range s.Paths {
			cs = append(cs, apiserver.AnonymousAuthCondition{Path: p})
		}
		return anonymous.NewAuthenticator(cs), nil
	case "stub":
		return authenticator.RequestFunc(func(*http.Request) (*authenticator.Response, bool, error) {
			switch s.Result {
			case "ok":
				return &authenticator.Response{User: &user.DefaultInfo{Name: s.User}}, true, nil
			case "error":
				return nil, false, fmt.Errorf("%s", s.Err)
			}
			return nil, false, nil
		}), nil
	}
	panic("bad spec " + s.Type)
}

func main() {
	var cases []Case
	b, _ := os.ReadFile(os.Args[1])
	if err := json.Unmarshal(b, &cases); err != nil {
		panic(err)
	}
	var outs []Out
	for _, c := range cases {
		o := Out{ID: c.ID}
		var hs []authenticator.Request
		for _, s := range c.Chain {
			a, err := build(s)
			if err != nil {
				o.NewError = err.Error()
				break
			}
			hs = append(hs, a)
		}
		if o.NewError != "" {
			outs = append(outs, o)
			continue
		}
		var auth authenticator.Request
		if c.FailOnError {
			auth = union.NewFailOnError(hs...)
		} else {
			auth = union.New(hs...)
		}
		if c.AddGroup {
			auth = group.NewAuthenticatedGroupAdder(auth)
		}
		req := &http.Request{Header: http.Header{}, URL: &url.URL{Path: c.Path}}
		for _, kv := range c.Headers {
			req.Header.Add(kv[0], kv[1])
		}
		resp, ok, err := auth.AuthenticateRequest(req)
		if err != nil {
			o.Error = err.Error()
		}
		o.OK = ok
		if ok && resp != nil {
			o.User = resp.User.GetName()
			o.UID = resp.User.GetUID()
			o.Groups = resp.User.GetGroups()
			o.Extra = resp.User.GetExtra()
		}
		o.Remain = map[string][]string{}
		for k, v := range req.Header {
			o.Remain[strings.ToLower(k)] = v
		}
		outs = append(outs, o)
	}
	b, _ = json.Marshal(outs)
	fmt.Println(string(b))
}
