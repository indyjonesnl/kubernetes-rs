// Subresource validation oracle: the subresources that have no registry
// strategy call their validator from the REST implementation. Each case is
// decoded as the request path does and then handled as:
//
//	Binding       pkg/registry/core/pod/storage/storage.go BindingREST.Create
//	Scale         pkg/registry/apps/deployment/storage/storage.go (ValidateScale)
//	TokenRequest  pkg/registry/core/serviceaccount/storage/token.go
package main

import (
	"encoding/json"
	"fmt"
	"os"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apiserver/pkg/endpoints/handlers/responsewriters"
	"k8s.io/kubernetes/pkg/api/legacyscheme"
	"k8s.io/kubernetes/pkg/apis/authentication"
	authenticationvalidation "k8s.io/kubernetes/pkg/apis/authentication/validation"
	"k8s.io/kubernetes/pkg/apis/autoscaling"
	autoscalingvalidation "k8s.io/kubernetes/pkg/apis/autoscaling/validation"
	"k8s.io/kubernetes/pkg/apis/core"
	corevalidation "k8s.io/kubernetes/pkg/apis/core/validation"

	_ "k8s.io/kubernetes/pkg/apis/authentication/install"
	_ "k8s.io/kubernetes/pkg/apis/autoscaling/install"
	_ "k8s.io/kubernetes/pkg/apis/core/install"
)

type kase struct {
	ID     string          `json:"id"`
	Object json.RawMessage `json:"object"`
}

type result struct {
	ID     string          `json:"id"`
	OK     bool            `json:"ok"`
	Status json.RawMessage `json:"status,omitempty"`
	Error  string          `json:"error,omitempty"`
}

func validate(raw []byte) error {
	obj, _, err := legacyscheme.Codecs.UniversalDecoder().Decode(raw, nil, nil)
	if err != nil {
		return fmt.Errorf("decode: %w", err)
	}
	switch o := obj.(type) {
	case *core.Binding:
		if errs := corevalidation.ValidatePodBinding(o); len(errs) != 0 {
			return errs.ToAggregate()
		}
	case *autoscaling.Scale:
		if errs := autoscalingvalidation.ValidateScale(o); len(errs) > 0 {
			return apierrors.NewInvalid(autoscaling.Kind("Scale"), o.Name, errs)
		}
	case *authentication.TokenRequest:
		if errs := authenticationvalidation.ValidateTokenRequest(o); len(errs) != 0 {
			gk := schema.GroupKind{Group: authentication.GroupName, Kind: "TokenRequest"}
			return apierrors.NewInvalid(gk, "", errs)
		}
	default:
		return fmt.Errorf("decode: no validator for %T", obj)
	}
	return nil
}

func main() {
	data, err := os.ReadFile(os.Args[1])
	if err != nil {
		panic(err)
	}
	var cases []kase
	if err := json.Unmarshal(data, &cases); err != nil {
		panic(err)
	}
	out := []result{}
	for _, c := range cases {
		r := result{ID: c.ID, OK: true}
		if err := validate(c.Object); err != nil {
			r.OK = false
			r.Status, _ = json.Marshal(responsewriters.ErrorToAPIStatus(err))
		}
		out = append(out, r)
	}
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", " ")
	if err := enc.Encode(out); err != nil {
		panic(err)
	}
}
