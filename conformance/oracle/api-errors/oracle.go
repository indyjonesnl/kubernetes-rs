// API error oracle: call the real apimachinery constructors in
// pkg/api/errors and emit the whole metav1.Status plus ReasonForError, the
// Is* predicates and SuggestsClientDelay. ErrorToAPIStatus (apiserver
// responsewriters) covers errors that are not already a Status.
package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/util/validation/field"
	"k8s.io/apiserver/pkg/endpoints/handlers/responsewriters"
)

type fieldErr struct {
	Type   string        `json:"type"`
	Path   []interface{} `json:"path"`
	Value  interface{}   `json:"value"`
	Detail string        `json:"detail"`
	Max    int           `json:"max"`
	Valid  []string      `json:"valid"`
}

type cause struct {
	Type    string `json:"type"`
	Message string `json:"message"`
	Field   string `json:"field"`
}

type kase struct {
	ID       string     `json:"id"`
	Fn       string     `json:"fn"`
	Group    string     `json:"group"`
	Resource string     `json:"resource"` // resource, or kind for NewInvalid
	Name     string     `json:"name"`
	Msg      string     `json:"msg"`
	Code     int        `json:"code"`
	Verb     string     `json:"verb"`
	Retry    int        `json:"retry"`
	Unexp    bool       `json:"unexpected"`
	Errs     []fieldErr `json:"errs"`
	Causes   []cause    `json:"causes"`
}

type result struct {
	ID      string          `json:"id"`
	Status  json.RawMessage `json:"status"`
	Raw     json.RawMessage `json:"raw"` // err.Status() when err is an APIStatus, else null
	Reason  string          `json:"reason"`
	Is      map[string]bool `json:"is"`
	Delay   int             `json:"delay"`
	HasDely bool            `json:"hasDelay"`
}

func path(segs []interface{}) *field.Path {
	var p *field.Path
	for i, s := range segs {
		switch v := s.(type) {
		case string:
			if i == 0 {
				p = field.NewPath(v)
			} else {
				p = p.Child(v)
			}
		case float64:
			p = p.Index(int(v))
		}
	}
	return p
}

func list(es []fieldErr) field.ErrorList {
	var out field.ErrorList
	for _, e := range es {
		p := path(e.Path)
		switch e.Type {
		case "Required":
			out = append(out, field.Required(p, e.Detail))
		case "Invalid":
			out = append(out, field.Invalid(p, e.Value, e.Detail))
		case "NotFound":
			out = append(out, field.NotFound(p, e.Value))
		case "Duplicate":
			out = append(out, field.Duplicate(p, e.Value))
		case "Forbidden":
			out = append(out, field.Forbidden(p, e.Detail))
		case "TooLong":
			out = append(out, field.TooLong(p, e.Value, e.Max))
		case "TooMany":
			out = append(out, field.TooMany(p, int(e.Value.(float64)), e.Max))
		case "NotSupported":
			vs := make([]string, len(e.Valid))
			copy(vs, e.Valid)
			out = append(out, field.NotSupported(p, e.Value, vs))
		}
	}
	return out
}

func build(c kase) error {
	gr := schema.GroupResource{Group: c.Group, Resource: c.Resource}
	switch c.Fn {
	case "NewNotFound":
		return apierrors.NewNotFound(gr, c.Name)
	case "NewAlreadyExists":
		return apierrors.NewAlreadyExists(gr, c.Name)
	case "NewGenerateNameConflict":
		return apierrors.NewGenerateNameConflict(gr, c.Name, c.Retry)
	case "NewUnauthorized":
		return apierrors.NewUnauthorized(c.Msg)
	case "NewForbidden":
		return apierrors.NewForbidden(gr, c.Name, errors.New(c.Msg))
	case "NewConflict":
		return apierrors.NewConflict(gr, c.Name, errors.New(c.Msg))
	case "NewApplyConflict":
		cs := []metav1.StatusCause{}
		for _, x := range c.Causes {
			cs = append(cs, metav1.StatusCause{Type: metav1.CauseType(x.Type), Message: x.Message, Field: x.Field})
		}
		return apierrors.NewApplyConflict(cs, c.Msg)
	case "NewGone":
		return apierrors.NewGone(c.Msg)
	case "NewResourceExpired":
		return apierrors.NewResourceExpired(c.Msg)
	case "NewInvalid":
		return apierrors.NewInvalid(schema.GroupKind{Group: c.Group, Kind: c.Resource}, c.Name, list(c.Errs))
	case "NewBadRequest":
		return apierrors.NewBadRequest(c.Msg)
	case "NewTooManyRequests":
		return apierrors.NewTooManyRequests(c.Msg, c.Retry)
	case "NewServiceUnavailable":
		return apierrors.NewServiceUnavailable(c.Msg)
	case "NewMethodNotSupported":
		return apierrors.NewMethodNotSupported(gr, c.Msg)
	case "NewServerTimeout":
		return apierrors.NewServerTimeout(gr, c.Msg, c.Retry)
	case "NewServerTimeoutForKind":
		return apierrors.NewServerTimeoutForKind(schema.GroupKind{Group: c.Group, Kind: c.Resource}, c.Msg, c.Retry)
	case "NewInternalError":
		return apierrors.NewInternalError(errors.New(c.Msg))
	case "NewTimeoutError":
		return apierrors.NewTimeoutError(c.Msg, c.Retry)
	case "NewTooManyRequestsError":
		return apierrors.NewTooManyRequestsError(c.Msg)
	case "NewRequestEntityTooLargeError":
		return apierrors.NewRequestEntityTooLargeError(c.Msg)
	case "NewGenericServerResponse":
		return apierrors.NewGenericServerResponse(c.Code, c.Verb, gr, c.Name, c.Msg, c.Retry, c.Unexp)
	case "plain":
		return errors.New(c.Msg)
	case "wrapped":
		return fmt.Errorf("wrapped: %w", apierrors.NewNotFound(gr, c.Name))
	}
	panic("unknown fn " + c.Fn)
}

func run(c kase) result {
	err := build(c)
	r := result{ID: c.ID, Reason: string(apierrors.ReasonForError(err))}
	st := responsewriters.ErrorToAPIStatus(err)
	r.Status, _ = json.Marshal(st)
	var as apierrors.APIStatus
	if errors.As(err, &as) {
		raw := as.Status()
		r.Raw, _ = json.Marshal(raw)
	} else {
		r.Raw = json.RawMessage("null")
	}
	r.Is = map[string]bool{
		"NotFound": apierrors.IsNotFound(err), "AlreadyExists": apierrors.IsAlreadyExists(err),
		"Conflict": apierrors.IsConflict(err), "Invalid": apierrors.IsInvalid(err),
		"Gone": apierrors.IsGone(err), "ResourceExpired": apierrors.IsResourceExpired(err),
		"NotAcceptable": apierrors.IsNotAcceptable(err), "UnsupportedMediaType": apierrors.IsUnsupportedMediaType(err),
		"MethodNotSupported": apierrors.IsMethodNotSupported(err), "ServiceUnavailable": apierrors.IsServiceUnavailable(err),
		"BadRequest": apierrors.IsBadRequest(err), "Unauthorized": apierrors.IsUnauthorized(err),
		"Forbidden": apierrors.IsForbidden(err), "Timeout": apierrors.IsTimeout(err),
		"ServerTimeout": apierrors.IsServerTimeout(err), "InternalError": apierrors.IsInternalError(err),
		"TooManyRequests": apierrors.IsTooManyRequests(err),
		"RequestEntityTooLarge": apierrors.IsRequestEntityTooLargeError(err),
		"UnexpectedServerError": apierrors.IsUnexpectedServerError(err),
	}
	r.Delay, r.HasDely = apierrors.SuggestsClientDelay(err)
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
	json.NewEncoder(os.Stdout).Encode(out)
}
