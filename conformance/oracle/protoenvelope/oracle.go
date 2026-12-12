// Oracle: the Kubernetes protobuf envelope, run through the real upstream
// code (nothing re-implemented):
//   - runtime/serializer/protobuf.Serializer.Decode into a *runtime.Unknown
//     (protobuf.go:115-140: prefix checks, Unknown.Unmarshal via the generated
//     code, RecognizesData content-type rule)
//   - runtime/serializer/protobuf.Serializer.Encode of a *runtime.Unknown
//     (protobuf.go doEncode -> Unknown.MarshalTo)
//
//   - authentication/v1 ExtraValue.Unmarshal (op "extravalue"): the other
//     generated Unmarshal that dispatches on int32(wire >> 3).
//
// Usage: oracle <cases.json>; prints JSON to stdout. Strings are hex so
// invalid UTF-8 (legal in Go strings) survives JSON.
package main

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"os"

	authnv1 "k8s.io/api/authentication/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/serializer/protobuf"
)

type Case struct {
	ID string `json:"id"`
	Op string `json:"op"` // decode | encode
	// decode: the whole message (hex).
	Hex string `json:"hex"`
	// encode: the Unknown (strings hex; RawHex null = nil Raw).
	APIVersion      string  `json:"apiVersion"`
	Kind            string  `json:"kind"`
	RawHex          *string `json:"rawHex"`
	ContentEncoding string  `json:"contentEncoding"`
	ContentType     string  `json:"contentType"`
}

type Out struct {
	ID              string  `json:"id"`
	Err             string  `json:"err"`
	APIVersion      string  `json:"apiVersion"`
	Kind            string  `json:"kind"`
	RawHex          *string `json:"rawHex"`
	ContentEncoding string  `json:"contentEncoding"`
	ContentType     string  `json:"contentType"`
	Hex             string  `json:"hex"`
	// extravalue: the decoded items (hex strings).
	Items []string `json:"items"`
}

func mustHex(s string) []byte {
	b, err := hex.DecodeString(s)
	if err != nil {
		panic(err)
	}
	return b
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
	s := protobuf.NewSerializer(nil, nil)
	outs := []Out{}
	for _, c := range cases {
		o := Out{ID: c.ID}
		switch c.Op {
		case "decode":
			unk := &runtime.Unknown{}
			_, _, err := s.Decode(mustHex(c.Hex), nil, unk)
			if err != nil {
				o.Err = err.Error()
			} else {
				o.APIVersion = hex.EncodeToString([]byte(unk.APIVersion))
				o.Kind = hex.EncodeToString([]byte(unk.Kind))
				if unk.Raw != nil {
					h := hex.EncodeToString(unk.Raw)
					o.RawHex = &h
				}
				o.ContentEncoding = hex.EncodeToString([]byte(unk.ContentEncoding))
				o.ContentType = hex.EncodeToString([]byte(unk.ContentType))
			}
		case "extravalue":
			// authentication/v1 ExtraValue.Unmarshal (generated.pb.go): the
			// value type of map<string, ExtraValue> (UserInfo.extra,
			// CertificateSigningRequestSpec.extra).
			var ev authnv1.ExtraValue
			if err := ev.Unmarshal(mustHex(c.Hex)); err != nil {
				o.Err = err.Error()
			} else {
				o.Items = []string{}
				for _, it := range ev {
					o.Items = append(o.Items, hex.EncodeToString([]byte(it)))
				}
			}
		case "encode":
			unk := &runtime.Unknown{
				TypeMeta:        runtime.TypeMeta{APIVersion: string(mustHex(c.APIVersion)), Kind: string(mustHex(c.Kind))},
				ContentEncoding: string(mustHex(c.ContentEncoding)),
				ContentType:     string(mustHex(c.ContentType)),
			}
			if c.RawHex != nil {
				unk.Raw = mustHex(*c.RawHex)
				if unk.Raw == nil {
					unk.Raw = []byte{}
				}
			}
			var buf bytes.Buffer
			if err := s.Encode(unk, &buf); err != nil {
				o.Err = err.Error()
			} else {
				o.Hex = hex.EncodeToString(buf.Bytes())
			}
		}
		outs = append(outs, o)
	}
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", " ")
	if err := enc.Encode(outs); err != nil {
		panic(err)
	}
}
