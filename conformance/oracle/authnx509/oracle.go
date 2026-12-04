// x509 authenticator oracle: the real CommonNameUserConversion (CN -> user,
// O -> groups, UID attribute, credential-id fingerprint) and the
// Verifier.verifySubject allowed-common-names rule (copied verbatim: it is
// unexported). A case describes the certificate subject as an ordered list of
// RDN attributes with explicit ASN.1 string types; the oracle builds a
// deterministic (ed25519, fixed serial/validity) self-signed certificate,
// parses it, and emits the DER so the Rust side converts the very same bytes.
package main

import (
	"encoding/hex"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/asn1"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"math/big"
	"os"
	"time"

	x509auth "k8s.io/apiserver/pkg/authentication/request/x509"
	"k8s.io/apiserver/pkg/authentication/user"
)

type Attr struct {
	T   string `json:"t"`   // cn | o | ou | c | uid
	V   string `json:"v"`
	Enc string `json:"enc"` // utf8 | printable | ia5 | int | bmp
	// Hex, when set, is the attribute's raw content bytes (hex) instead of V,
	// for strings that JSON text cannot carry (NUL, BMP code units).
	Hex string `json:"hex,omitempty"`
}

type Case struct {
	ID      string   `json:"id"`
	Attrs   []Attr   `json:"attrs"`
	Allowed []string `json:"allowed"`
}

type Out struct {
	ID            string              `json:"id"`
	DER           string              `json:"der"`
	ParseError    string              `json:"parseError,omitempty"`
	OK            bool                `json:"ok"`
	Error         string              `json:"error,omitempty"`
	User          string              `json:"user,omitempty"`
	UID           string              `json:"uid,omitempty"`
	Groups        []string            `json:"groups"`
	Extra         map[string][]string `json:"extra"`
	VerifySubject string              `json:"verifySubject,omitempty"`
}

var oids = map[string]asn1.ObjectIdentifier{
	"cn":  {2, 5, 4, 3},
	"c":   {2, 5, 4, 6},
	"o":   {2, 5, 4, 10},
	"ou":  {2, 5, 4, 11},
	"uid": {1, 3, 6, 1, 4, 1, 57683, 2},
}

func verifySubject(allowed []string, subject pkix.Name) error {
	// No CN restrictions
	if len(allowed) == 0 {
		return nil
	}
	// Enforce CN restrictions
	for _, allowedCommonName := range allowed {
		if allowedCommonName == subject.CommonName {
			return nil
		}
	}
	return fmt.Errorf("x509: subject with cn=%s is not in the allowed list", subject.CommonName)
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
	seed := make([]byte, ed25519.SeedSize)
	priv := ed25519.NewKeyFromSeed(seed)
	outs := []Out{}
	for _, c := range cases {
		var seq pkix.RDNSequence
		for _, a := range c.Attrs {
			var v interface{}
			content := []byte(a.V)
			if a.Hex != "" {
				var herr error
				if content, herr = hex.DecodeString(a.Hex); herr != nil {
					panic(herr)
				}
			}
			switch a.Enc {
			case "utf8":
				v = asn1.RawValue{Tag: asn1.TagUTF8String, Bytes: content}
			case "printable":
				v = asn1.RawValue{Tag: asn1.TagPrintableString, Bytes: content}
			case "ia5":
				v = asn1.RawValue{Tag: asn1.TagIA5String, Bytes: content}
			case "bmp":
				v = asn1.RawValue{Tag: asn1.TagBMPString, Bytes: content}
			case "int":
				v = 5
			default:
				panic("bad enc " + a.Enc)
			}
			seq = append(seq, pkix.RelativeDistinguishedNameSET{{Type: oids[a.T], Value: v}})
		}
		rawSubject, err := asn1.Marshal(seq)
		if err != nil {
			panic(err)
		}
		tmpl := &x509.Certificate{
			SerialNumber: big.NewInt(1),
			RawSubject:   rawSubject,
			NotBefore:    time.Unix(0, 0).UTC(),
			NotAfter:     time.Unix(4102444800, 0).UTC(),
		}
		_ = rand.Reader
		der, err := x509.CreateCertificate(nil, tmpl, tmpl, priv.Public(), priv)
		if err != nil {
			panic(err)
		}
		o := Out{ID: c.ID, DER: base64.StdEncoding.EncodeToString(der), Groups: []string{}, Extra: map[string][]string{}}
		cert, err := x509.ParseCertificate(der)
		if err != nil {
			o.ParseError = err.Error()
			outs = append(outs, o)
			continue
		}
		resp, ok, err := x509auth.CommonNameUserConversion.User([]*x509.Certificate{cert})
		o.OK = ok
		if err != nil {
			o.Error = err.Error()
		}
		if resp != nil {
			o.User = resp.User.GetName()
			o.UID = resp.User.GetUID()
			o.Groups = append([]string{}, resp.User.GetGroups()...)
			o.Extra = resp.User.GetExtra()
		}
		if e := verifySubject(c.Allowed, cert.Subject); e != nil {
			o.VerifySubject = e.Error()
		}
		outs = append(outs, o)
	}
	_ = user.CredentialIDKey
	b, _ := json.Marshal(outs)
	fmt.Println(string(b))
}
