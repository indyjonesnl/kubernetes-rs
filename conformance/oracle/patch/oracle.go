// Patch oracle: the three non-apply patchers of the apiserver PATCH handler
// (apiserver/pkg/endpoints/handlers/patch.go): jsonPatcher.applyJSPatch
// (JSON patch and JSON merge patch) and strategicPatchObject's
// StrategicMergeMapPatch step, each with the same error mapping the handler
// applies (NewBadRequest / NewGenericServerResponse(422) /
// interpretStrategicMergePatchError). The patch is sent as raw text, as on
// the wire. Output per case: {id, ok, result, status}.
package main

import (
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"strings"

	jsonpatch "gopkg.in/evanphx/json-patch.v4"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/util/mergepatch"
	"k8s.io/apimachinery/pkg/util/strategicpatch"
	kjson "sigs.k8s.io/json"
	"k8s.io/apiserver/pkg/endpoints/handlers/responsewriters"
	"k8s.io/client-go/kubernetes/scheme"
)

const maxJSONPatchOperations = 10000

type Case struct {
	ID       string          `json:"id"`
	Type     string          `json:"type"` // json | merge | strategic
	Group    string          `json:"group"`
	Version  string          `json:"version"`
	Kind     string          `json:"kind"`
	Original json.RawMessage `json:"original"`
	Patch    string          `json:"patch"`
	// Repeat > 0 replaces the patch with a JSON patch of Repeat copies of the
	// text in Patch (an operation), to reach the operation-count limit.
	Repeat int `json:"repeat"`
}

type Out struct {
	ID     string          `json:"id"`
	OK     bool            `json:"ok"`
	Result json.RawMessage `json:"result,omitempty"`
	Status json.RawMessage `json:"status,omitempty"`
	Error  string          `json:"error,omitempty"`
}

func interpretStrategicMergePatchError(err error) error {
	switch err {
	case mergepatch.ErrBadJSONDoc, mergepatch.ErrBadPatchFormatForPrimitiveList, mergepatch.ErrBadPatchFormatForRetainKeys, mergepatch.ErrBadPatchFormatForSetElementOrderList, mergepatch.ErrUnsupportedStrategicMergePatchFormat:
		return apierrors.NewBadRequest(err.Error())
	case mergepatch.ErrNoListOfLists, mergepatch.ErrPatchContentNotMatchRetainKeys:
		return apierrors.NewGenericServerResponse(http.StatusUnprocessableEntity, "", schema.GroupResource{}, "", err.Error(), 0, false)
	default:
		return err
	}
}

func run(c Case) Out {
	o := Out{ID: c.ID}
	var res []byte
	var err error
	patch := []byte(c.Patch)
	switch c.Type {
	case "json":
		if c.Repeat > 0 {
			patch = []byte("[" + strings.Repeat(c.Patch+",", c.Repeat-1) + c.Patch + "]")
		}
		p, derr := jsonpatch.DecodePatch(patch)
		if derr != nil {
			err = apierrors.NewBadRequest(derr.Error())
			break
		}
		if len(p) > maxJSONPatchOperations {
			err = apierrors.NewRequestEntityTooLargeError(fmt.Sprintf("The allowed maximum operations in a JSON patch is %d, got %d", maxJSONPatchOperations, len(p)))
			break
		}
		res, err = p.Apply([]byte(c.Original))
		if err != nil {
			err = apierrors.NewGenericServerResponse(http.StatusUnprocessableEntity, "", schema.GroupResource{}, "", err.Error(), 0, false)
		}
	case "merge":
		res, err = jsonpatch.MergePatch([]byte(c.Original), patch)
		if err == jsonpatch.ErrBadJSONPatch {
			err = apierrors.NewBadRequest(err.Error())
		}
	case "strategic":
		var orig, pm map[string]interface{}
		if e := kjson.UnmarshalCaseSensitivePreserveInts([]byte(c.Original), &orig); e != nil {
			o.Error = "original: " + e.Error()
			return o
		}
		pm = map[string]interface{}{}
		if e := kjson.UnmarshalCaseSensitivePreserveInts(patch, &pm); e != nil {
			err = apierrors.NewBadRequest(e.Error())
			break
		}
		ref, nerr := scheme.Scheme.New(schema.GroupVersionKind{Group: c.Group, Version: c.Version, Kind: c.Kind})
		if nerr != nil {
			o.Error = "kind: " + nerr.Error()
			return o
		}
		var m map[string]interface{}
		m, err = strategicpatch.StrategicMergeMapPatch(orig, pm, ref)
		if err != nil {
			err = interpretStrategicMergePatchError(err)
			break
		}
		res, err = json.Marshal(m)
	default:
		o.Error = "bad type " + c.Type
		return o
	}
	if err != nil {
		o.Status, _ = json.Marshal(responsewriters.ErrorToAPIStatus(err))
		return o
	}
	o.OK = true
	o.Result = res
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
