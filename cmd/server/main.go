// Command server runs the objectlab demo: a Dynamo-style replicated object
// store (consistent hashing + sloppy quorum reads/writes) behind a small
// HTTP API, with the browser demo served from the embedded web/ directory.
package main

import (
	"log"
	"net/http"
	"os"

	"objectlab/internal/api"
	"objectlab/internal/objectstore"
	"objectlab/web"
)

// N=3 (replication factor), W=2, R=2: W+R>N guarantees every read overlaps
// at least one node from every prior successful write, so a single node
// failure can never make data unavailable or stale.
const (
	replicationFactor = 3
	writeQuorum       = 2
	readQuorum        = 2
	vnodesPerNode     = 150
)

var initialNodes = []string{"node-1", "node-2", "node-3", "node-4", "node-5", "node-6"}

func main() {
	store := objectstore.New(replicationFactor, writeQuorum, readQuorum, vnodesPerNode)
	for _, id := range initialNodes {
		store.AddNode(id)
	}

	a := api.New(store)
	mux := http.NewServeMux()
	mux.Handle("/api/", a.Routes())
	mux.Handle("/", http.FileServer(http.FS(web.Assets)))

	port := os.Getenv("PORT")
	if port == "" {
		port = "8080"
	}
	log.Printf("objectlab listening on :%s", port)
	if err := http.ListenAndServe(":"+port, mux); err != nil {
		log.Fatal(err)
	}
}
