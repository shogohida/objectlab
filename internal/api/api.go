// Package api exposes objectstore.Store over HTTP: a small S3-like REST
// surface (PUT/GET/DELETE/list objects) plus endpoints for driving the
// demo — inspecting ring topology, adding a node, and failing/recovering
// one to simulate an outage.
package api

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"sort"

	"objectlab/internal/objectstore"
)

const maxObjectBytes = 1 << 20 // 1MB, plenty for a demo

// API wraps a single objectstore.Store with HTTP handlers.
type API struct {
	store *objectstore.Store
}

// New creates an API over store.
func New(store *objectstore.Store) *API {
	return &API{store: store}
}

// Routes returns the mux for this API, ready to be mounted under /api/.
func (a *API) Routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("PUT /api/objects/{key}", a.handlePut)
	mux.HandleFunc("GET /api/objects/{key}", a.handleGet)
	mux.HandleFunc("DELETE /api/objects/{key}", a.handleDelete)
	mux.HandleFunc("GET /api/objects", a.handleListKeys)
	mux.HandleFunc("GET /api/ring", a.handleRing)
	mux.HandleFunc("POST /api/nodes", a.handleAddNode)
	mux.HandleFunc("POST /api/nodes/{id}/fail", a.handleFailNode)
	mux.HandleFunc("POST /api/nodes/{id}/recover", a.handleRecoverNode)
	return mux
}

type opResponse struct {
	Key       string   `json:"key"`
	Value     string   `json:"value,omitempty"`
	Contacted []string `json:"contacted"`
	Acked     []string `json:"acked"`
	ElapsedUs int64    `json:"elapsedUs"`
	QuorumMet bool     `json:"quorumMet"`
	Required  int      `json:"required"`
	N         int      `json:"n"`
	Error     string   `json:"error,omitempty"`
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func (a *API) handlePut(w http.ResponseWriter, r *http.Request) {
	key := r.PathValue("key")
	body, err := io.ReadAll(io.LimitReader(r.Body, maxObjectBytes+1))
	if err != nil {
		writeJSON(w, http.StatusBadRequest, opResponse{Key: key, Error: "could not read body"})
		return
	}
	if len(body) > maxObjectBytes {
		writeJSON(w, http.StatusRequestEntityTooLarge, opResponse{Key: key, Error: "object too large"})
		return
	}

	n, wq, _ := a.store.Config()
	metrics, err := a.store.Put(key, body)
	resp := opResponse{
		Key: key, Contacted: metrics.Contacted, Acked: metrics.Acked,
		ElapsedUs: metrics.Elapsed.Microseconds(), Required: wq, N: n,
		QuorumMet: err == nil,
	}
	if err != nil {
		resp.Error = err.Error()
		status := http.StatusInternalServerError
		if errors.Is(err, objectstore.ErrQuorumNotMet) {
			status = http.StatusServiceUnavailable
		}
		writeJSON(w, status, resp)
		return
	}
	writeJSON(w, http.StatusOK, resp)
}

func (a *API) handleGet(w http.ResponseWriter, r *http.Request) {
	key := r.PathValue("key")
	n, _, rq := a.store.Config()
	value, metrics, err := a.store.Get(key)
	resp := opResponse{
		Key: key, Contacted: metrics.Contacted, Acked: metrics.Acked,
		ElapsedUs: metrics.Elapsed.Microseconds(), Required: rq, N: n,
		QuorumMet: err == nil || errors.Is(err, objectstore.ErrNotFound),
	}
	if err != nil {
		resp.Error = err.Error()
		status := http.StatusInternalServerError
		switch {
		case errors.Is(err, objectstore.ErrNotFound):
			status = http.StatusNotFound
		case errors.Is(err, objectstore.ErrQuorumNotMet):
			status = http.StatusServiceUnavailable
		}
		writeJSON(w, status, resp)
		return
	}
	resp.Value = string(value)
	writeJSON(w, http.StatusOK, resp)
}

func (a *API) handleDelete(w http.ResponseWriter, r *http.Request) {
	key := r.PathValue("key")
	n, wq, _ := a.store.Config()
	metrics, err := a.store.Delete(key)
	resp := opResponse{
		Key: key, Contacted: metrics.Contacted, Acked: metrics.Acked,
		ElapsedUs: metrics.Elapsed.Microseconds(), Required: wq, N: n,
		QuorumMet: err == nil,
	}
	if err != nil {
		resp.Error = err.Error()
		status := http.StatusInternalServerError
		if errors.Is(err, objectstore.ErrQuorumNotMet) {
			status = http.StatusServiceUnavailable
		}
		writeJSON(w, status, resp)
		return
	}
	writeJSON(w, http.StatusOK, resp)
}

func (a *API) handleListKeys(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{"keys": a.store.Keys()})
}

type nodeInfo struct {
	ID string `json:"id"`
	Up bool   `json:"up"`
}

type ringResponse struct {
	Nodes []nodeInfo `json:"nodes"`
	N     int        `json:"n"`
	W     int        `json:"w"`
	R     int        `json:"r"`
}

func (a *API) handleRing(w http.ResponseWriter, r *http.Request) {
	status := a.store.NodeStatus()
	ids := make([]string, 0, len(status))
	for id := range status {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	nodes := make([]nodeInfo, 0, len(ids))
	for _, id := range ids {
		nodes = append(nodes, nodeInfo{ID: id, Up: status[id]})
	}
	n, wq, rq := a.store.Config()
	writeJSON(w, http.StatusOK, ringResponse{Nodes: nodes, N: n, W: wq, R: rq})
}

type addNodeRequest struct {
	ID string `json:"id"`
}

type addNodeResponse struct {
	ID         string `json:"id"`
	TotalKeys  int    `json:"totalKeys"`
	Moved      int    `json:"moved"`
	NaiveMoved int    `json:"naiveMoved"`
}

func (a *API) handleAddNode(w http.ResponseWriter, r *http.Request) {
	var req addNodeRequest
	if r.Body != nil {
		_ = json.NewDecoder(io.LimitReader(r.Body, 4096)).Decode(&req)
	}
	if req.ID == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "id is required"})
		return
	}
	stats := a.store.AddNodeWithStats(req.ID)
	writeJSON(w, http.StatusOK, addNodeResponse{
		ID: req.ID, TotalKeys: stats.TotalKeys, Moved: stats.Moved, NaiveMoved: stats.NaiveMoved,
	})
}

func (a *API) handleFailNode(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if err := a.store.Fail(id); err != nil {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"id": id, "up": false})
}

func (a *API) handleRecoverNode(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if err := a.store.Recover(id); err != nil {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"id": id, "up": true})
}
