// Oracle: discovery document CONTENT served by the real kube-apiserver.
//
// Upstream (all real, nothing re-implemented here):
//   - k8s.io/apiserver/pkg/endpoints/discovery        root.go (GET /apis),
//     group.go (GET /apis/<g>), version.go (GET /apis/<g>/<v>, /api/v1),
//     legacy.go (GET /api), storageversionhash.go
//   - k8s.io/apiserver/pkg/endpoints/installer.go     APIResource generation
//     (name, singularName, namespaced, kind, verbs, shortNames, categories,
//     storageVersionHash, group/version of subresources)
//   - k8s.io/apiserver/pkg/endpoints/discovery/aggregated  GET /api and /apis
//     served as apidiscovery.k8s.io/v2 APIGroupDiscoveryList (ordering,
//     merging, scope, responseKind, subresources, freshness)
//   - cmd/kube-apiserver/app/testing.StartTestServer  the full server chain
//     (kube-apiserver + apiextensions + aggregator) over an embedded etcd.
//
// The registered resources are therefore the real kube-apiserver registry
// (pkg/registry/*/rest, default runtime-config, default feature gates).
//
// Usage: oracle <cases.json>; prints JSON to stdout.
//
// The server needs a *testing.T (embedded etcd and StartTestServer take a
// testing.TB), so main drives a single test through testing.Main. testing
// prints PASS to os.Stdout, so os.Stdout is pointed at stderr for the run and
// the JSON is written to the saved original.
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"regexp"
	"sort"
	"testing"

	"k8s.io/apiserver/pkg/storage/storagebackend"
	etcd3testing "k8s.io/apiserver/pkg/storage/etcd3/testing"
	"k8s.io/client-go/rest"
	kubeapiservertesting "k8s.io/kubernetes/cmd/kube-apiserver/app/testing"
)

const aggregatedV2 = "application/json;g=apidiscovery.k8s.io;v=v2;as=APIGroupDiscoveryList"

type input struct {
	// Paths fetched in addition to the ones the walk discovers (negative
	// cases, trailing slashes, unknown groups).
	ExtraPaths []string `json:"extraPaths"`
}

// request is one GET: path plus the Accept header ("" = application/json).
type request struct {
	Path   string `json:"path"`
	Accept string `json:"accept,omitempty"`
}

type result struct {
	Path        string `json:"path"`
	Accept      string `json:"accept,omitempty"`
	Status      int    `json:"status"`
	ContentType string `json:"contentType,omitempty"`
	// Body is the parsed JSON document, or null when not JSON.
	Body interface{} `json:"body"`
}

// loopbackAddr matches the host:port the test server advertises as the
// serverAddress of serverAddressByClientCIDRs.
var loopbackAddr = regexp.MustCompile(`^[0-9.]+:[0-9]+$`)

func main() {
	testing.Init()
	flag.Parse()
	if flag.NArg() < 1 {
		fmt.Fprintln(os.Stderr, "usage: oracle <cases.json>")
		os.Exit(2)
	}
	casesPath := flag.Arg(0)
	stdout := os.Stdout
	os.Stdout = os.Stderr

	// testing.Main ends in os.Exit, so the JSON is written from inside the test.
	tests := []testing.InternalTest{{Name: "TestDiscoveryOracle", F: func(t *testing.T) {
		out, err := run(t, casesPath)
		if err != nil {
			t.Fatal(err)
		}
		enc := json.NewEncoder(stdout)
		enc.SetEscapeHTML(false)
		enc.SetIndent("", " ")
		if err := enc.Encode(out); err != nil {
			t.Fatal(err)
		}
	}}}
	testing.Main(func(pat, str string) (bool, error) { return true, nil }, tests, nil, nil)
}

func run(t *testing.T, casesPath string) ([]result, error) {
	data, err := os.ReadFile(casesPath)
	if err != nil {
		return nil, err
	}
	var in input
	if err := json.Unmarshal(data, &in); err != nil {
		return nil, err
	}

	_, storageConfig := etcd3testing.NewUnsecuredEtcd3TestClientServer(t)
	srv, err := startServer(t, storageConfig)
	if err != nil {
		return nil, err
	}
	defer srv.TearDownFn()

	client, err := rest.HTTPClientFor(srv.ClientConfig)
	if err != nil {
		return nil, err
	}
	host := srv.ClientConfig.Host

	get := func(r request) (result, error) {
		req, err := http.NewRequest("GET", host+r.Path, nil)
		if err != nil {
			return result{}, err
		}
		if r.Accept != "" {
			req.Header.Set("Accept", r.Accept)
		} else {
			req.Header.Set("Accept", "application/json")
		}
		resp, err := client.Do(req)
		if err != nil {
			return result{}, err
		}
		defer resp.Body.Close()
		body, err := io.ReadAll(resp.Body)
		if err != nil {
			return result{}, err
		}
		res := result{Path: r.Path, Accept: r.Accept, Status: resp.StatusCode, ContentType: resp.Header.Get("Content-Type")}
		var doc interface{}
		if json.Unmarshal(body, &doc) == nil {
			res.Body = normalise(doc)
		}
		return res, nil
	}

	var out []result
	do := func(r request) (result, error) {
		res, err := get(r)
		if err != nil {
			return res, fmt.Errorf("%s: %w", r.Path, err)
		}
		out = append(out, res)
		return res, nil
	}

	// Legacy and group roots, plain JSON, then aggregated discovery v2.
	if _, err := do(request{Path: "/api"}); err != nil {
		return nil, err
	}
	if _, err := do(request{Path: "/api/"}); err != nil {
		return nil, err
	}
	if _, err := do(request{Path: "/api", Accept: aggregatedV2}); err != nil {
		return nil, err
	}
	if _, err := do(request{Path: "/api/v1"}); err != nil {
		return nil, err
	}
	groups, err := do(request{Path: "/apis"})
	if err != nil {
		return nil, err
	}
	if _, err := do(request{Path: "/apis/"}); err != nil {
		return nil, err
	}
	if _, err := do(request{Path: "/apis", Accept: aggregatedV2}); err != nil {
		return nil, err
	}

	// Walk every group and version the server advertised.
	doc, _ := groups.Body.(map[string]interface{})
	list, _ := doc["groups"].([]interface{})
	var gvPaths []string
	for _, g := range list {
		gm := g.(map[string]interface{})
		name := gm["name"].(string)
		gvPaths = append(gvPaths, "/apis/"+name)
		for _, v := range gm["versions"].([]interface{}) {
			gvPaths = append(gvPaths, "/apis/"+v.(map[string]interface{})["groupVersion"].(string))
		}
	}
	sort.Strings(gvPaths)
	for _, p := range gvPaths {
		if _, err := do(request{Path: p}); err != nil {
			return nil, err
		}
	}
	for _, p := range in.ExtraPaths {
		if _, err := do(request{Path: p}); err != nil {
			return nil, err
		}
	}
	return out, nil
}

func startServer(t *testing.T, storageConfig *storagebackend.Config) (kubeapiservertesting.TestServer, error) {
	// Default runtime-config and feature gates: the served registry is what
	// a stock kube-apiserver serves.
	return kubeapiservertesting.StartTestServer(t, nil, []string{"--disable-admission-plugins=ServiceAccount"}, storageConfig)
}

// normalise rewrites the values that depend on where the test server runs
// (its listen address) so the committed JSON is stable.
func normalise(v interface{}) interface{} {
	switch x := v.(type) {
	case map[string]interface{}:
		if addr, ok := x["serverAddress"].(string); ok && loopbackAddr.MatchString(addr) {
			x["serverAddress"] = "<server-address>"
		}
		for k, vv := range x {
			x[k] = normalise(vv)
		}
		return x
	case []interface{}:
		for i := range x {
			x[i] = normalise(x[i])
		}
		return x
	}
	return v
}
