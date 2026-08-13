package api

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"

	"objectlab/internal/objectstore"
)

func newTestAPI() *API {
	store := objectstore.New(3, 2, 2, 100)
	for _, id := range []string{"node-a", "node-b", "node-c"} {
		store.AddNode(id)
	}
	return New(store)
}

func TestHandlePutThenGet_RoundTrips(t *testing.T) {
	a := newTestAPI()
	srv := httptest.NewServer(a.Routes())
	defer srv.Close()

	req, _ := http.NewRequest(http.MethodPut, srv.URL+"/api/objects/hello", strings.NewReader("world"))
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("PUT: %v", err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("PUT status = %d, want 200", resp.StatusCode)
	}
	resp.Body.Close()

	getResp, err := http.Get(srv.URL + "/api/objects/hello")
	if err != nil {
		t.Fatalf("GET: %v", err)
	}
	defer getResp.Body.Close()
	var body opResponse
	if err := json.NewDecoder(getResp.Body).Decode(&body); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if body.Value != "world" {
		t.Fatalf("GET value = %q, want %q", body.Value, "world")
	}
}

func TestHandleGet_MissingKeyReturns404(t *testing.T) {
	a := newTestAPI()
	srv := httptest.NewServer(a.Routes())
	defer srv.Close()

	resp, err := http.Get(srv.URL + "/api/objects/nope")
	if err != nil {
		t.Fatalf("GET: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("status = %d, want 404", resp.StatusCode)
	}
}

// TestHandleGet_SurvivesNodeFailure is the HTTP-level echo of the store's
// quorum invariant test: killing a node through the API must not break
// reads for keys already written.
func TestHandleGet_SurvivesNodeFailure(t *testing.T) {
	a := newTestAPI()
	srv := httptest.NewServer(a.Routes())
	defer srv.Close()

	putReq, _ := http.NewRequest(http.MethodPut, srv.URL+"/api/objects/k1", strings.NewReader("v1"))
	if _, err := http.DefaultClient.Do(putReq); err != nil {
		t.Fatalf("PUT: %v", err)
	}

	getResp, err := http.Get(srv.URL + "/api/objects/k1")
	if err != nil {
		t.Fatalf("GET: %v", err)
	}
	var got opResponse
	json.NewDecoder(getResp.Body).Decode(&got)
	getResp.Body.Close()
	if len(got.Acked) == 0 {
		t.Fatalf("expected at least one acked node in %+v", got)
	}
	killTarget := got.Acked[0]

	failResp, err := http.Post(srv.URL+"/api/nodes/"+killTarget+"/fail", "application/json", nil)
	if err != nil {
		t.Fatalf("fail node: %v", err)
	}
	failResp.Body.Close()

	getResp2, err := http.Get(srv.URL + "/api/objects/k1")
	if err != nil {
		t.Fatalf("GET after failure: %v", err)
	}
	defer getResp2.Body.Close()
	if getResp2.StatusCode != http.StatusOK {
		t.Fatalf("GET after killing %s status = %d, want 200", killTarget, getResp2.StatusCode)
	}
	var got2 opResponse
	json.NewDecoder(getResp2.Body).Decode(&got2)
	if got2.Value != "v1" {
		t.Fatalf("GET after node failure = %q, want v1", got2.Value)
	}
}

func TestHandleAddNode_ReportsRemapStats(t *testing.T) {
	a := newTestAPI()
	srv := httptest.NewServer(a.Routes())
	defer srv.Close()

	for i := 0; i < 50; i++ {
		req, err := http.NewRequest(http.MethodPut, srv.URL+"/api/objects/key-"+strconv.Itoa(i), strings.NewReader("v"))
		if err != nil {
			t.Fatalf("NewRequest: %v", err)
		}
		if _, err := http.DefaultClient.Do(req); err != nil {
			t.Fatalf("PUT key-%d: %v", i, err)
		}
	}

	resp, err := http.Post(srv.URL+"/api/nodes", "application/json", strings.NewReader(`{"id":"node-d"}`))
	if err != nil {
		t.Fatalf("add node: %v", err)
	}
	defer resp.Body.Close()
	var got addNodeResponse
	json.NewDecoder(resp.Body).Decode(&got)
	if got.TotalKeys == 0 {
		t.Fatalf("expected tracked keys, got %+v", got)
	}
	if got.Moved > got.NaiveMoved {
		t.Fatalf("consistent-hash moved (%d) exceeded naive moved (%d)", got.Moved, got.NaiveMoved)
	}
}

func TestHandleRing_ReportsNodesAndConfig(t *testing.T) {
	a := newTestAPI()
	srv := httptest.NewServer(a.Routes())
	defer srv.Close()

	resp, err := http.Get(srv.URL + "/api/ring")
	if err != nil {
		t.Fatalf("GET /api/ring: %v", err)
	}
	defer resp.Body.Close()
	var got ringResponse
	json.NewDecoder(resp.Body).Decode(&got)
	if len(got.Nodes) != 3 || got.N != 3 || got.W != 2 || got.R != 2 {
		t.Fatalf("ring response = %+v, want 3 nodes with N=3,W=2,R=2", got)
	}
}
