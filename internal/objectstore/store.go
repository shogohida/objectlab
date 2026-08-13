// Package objectstore implements a minimal Dynamo-style replicated object
// store: objects are placed on a preference list of storage nodes via
// consistent hashing (internal/ring), and reads/writes only need a quorum
// of those nodes to succeed. There is no leader and no consensus round —
// durability and availability come from the W+R>N quorum overlap instead.
package objectstore

import (
	"errors"
	"sort"
	"sync"
	"time"

	"objectlab/internal/ring"
)

var (
	ErrNotFound     = errors.New("objectstore: key not found")
	ErrQuorumNotMet = errors.New("objectstore: quorum not met")
	ErrNoNodes      = errors.New("objectstore: no storage nodes available")
	ErrUnknownNode  = errors.New("objectstore: unknown node")
)

type versionedValue struct {
	value   []byte
	version uint64
	deleted bool
}

type physicalNode struct {
	mu   sync.Mutex
	data map[string]versionedValue
	up   bool
}

// Metrics reports what actually happened during one Put/Get/Delete call —
// measured, not simulated — so the demo UI can show real quorum behavior.
type Metrics struct {
	Contacted []string
	Acked     []string
	Elapsed   time.Duration
}

// RemapStats reports how many previously-stored keys moved to a different
// primary node after a topology change, alongside what a naive hash(key)%n
// scheme would have moved for the same change — the payoff of consistent
// hashing, measured rather than asserted.
type RemapStats struct {
	TotalKeys  int
	Moved      int
	NaiveMoved int
}

// Store is a simulated Dynamo-style replicated object store: N is the
// preference-list size (replication factor), W is the write quorum, and R
// is the read quorum. Standard practice (and this project's demo config) is
// W+R>N, which guarantees every read overlaps at least one node from every
// prior successful write.
type Store struct {
	mu      sync.RWMutex
	ring    *ring.Ring
	nodes   map[string]*physicalNode
	n, w, r int
	version uint64
}

// New creates an empty Store with no nodes yet; call AddNode to populate it.
func New(n, w, r, vnodesPerPhy int) *Store {
	return &Store{
		ring:  ring.New(vnodesPerPhy),
		nodes: make(map[string]*physicalNode),
		n:     n, w: w, r: r,
	}
}

// Config returns the store's replication factor and quorum sizes.
func (s *Store) Config() (n, w, r int) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.n, s.w, s.r
}

// AddNode brings a new physical storage node online and onto the ring.
func (s *Store) AddNode(id string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, exists := s.nodes[id]; exists {
		return
	}
	s.nodes[id] = &physicalNode{data: make(map[string]versionedValue), up: true}
	s.ring.Add(id)
}

// Fail marks a node as down: it stops acking reads and writes, but stays on
// the ring (its data is not evicted, and its place in preference lists is
// unchanged — a real outage, not a graceful departure).
func (s *Store) Fail(id string) error {
	s.mu.RLock()
	node, ok := s.nodes[id]
	s.mu.RUnlock()
	if !ok {
		return ErrUnknownNode
	}
	node.mu.Lock()
	node.up = false
	node.mu.Unlock()
	return nil
}

// Recover brings a previously-failed node back up with whatever data it
// still holds (possibly stale — this store does no anti-entropy/read-repair
// background process, only LWW reconciliation at read time).
func (s *Store) Recover(id string) error {
	s.mu.RLock()
	node, ok := s.nodes[id]
	s.mu.RUnlock()
	if !ok {
		return ErrUnknownNode
	}
	node.mu.Lock()
	node.up = true
	node.mu.Unlock()
	return nil
}

// NodeStatus reports every physical node ID and whether it's currently up.
func (s *Store) NodeStatus() map[string]bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make(map[string]bool, len(s.nodes))
	for id, n := range s.nodes {
		n.mu.Lock()
		out[id] = n.up
		n.mu.Unlock()
	}
	return out
}

func (s *Store) nextVersion() uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.version++
	return s.version
}

func (s *Store) preferenceList(key string) []string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.ring.Get(key, s.n)
}

// Put writes value to key's preference list, succeeding once W replicas
// have acked. It still writes best-effort to every reachable node in the
// list, not just the first W — sloppy quorum, matching Dynamo.
func (s *Store) Put(key string, value []byte) (Metrics, error) {
	start := time.Now()
	pref := s.preferenceList(key)
	if len(pref) == 0 {
		return Metrics{Elapsed: time.Since(start)}, ErrNoNodes
	}
	ver := s.nextVersion()

	var contacted, acked []string
	for _, id := range pref {
		contacted = append(contacted, id)
		s.mu.RLock()
		node := s.nodes[id]
		s.mu.RUnlock()
		node.mu.Lock()
		if node.up {
			node.data[key] = versionedValue{value: value, version: ver}
			acked = append(acked, id)
		}
		node.mu.Unlock()
	}

	m := Metrics{Contacted: contacted, Acked: acked, Elapsed: time.Since(start)}
	if len(acked) < s.w {
		return m, ErrQuorumNotMet
	}
	return m, nil
}

// Get reads key from up to R nodes in its preference list and returns the
// highest-version (last-write-wins) non-deleted value found. Returns
// ErrQuorumNotMet if fewer than R nodes responded, ErrNotFound if a quorum
// responded but none held the key (or its latest version is a tombstone).
func (s *Store) Get(key string) ([]byte, Metrics, error) {
	start := time.Now()
	_, _, r := s.Config()
	pref := s.preferenceList(key)
	if len(pref) == 0 {
		return nil, Metrics{Elapsed: time.Since(start)}, ErrNoNodes
	}

	var contacted, acked []string
	var best versionedValue
	haveBest := false

	for _, id := range pref {
		if len(acked) >= r {
			break
		}
		contacted = append(contacted, id)
		s.mu.RLock()
		node := s.nodes[id]
		s.mu.RUnlock()
		node.mu.Lock()
		if node.up {
			acked = append(acked, id)
			if v, ok := node.data[key]; ok && (!haveBest || v.version > best.version) {
				best = v
				haveBest = true
			}
		}
		node.mu.Unlock()
	}

	m := Metrics{Contacted: contacted, Acked: acked, Elapsed: time.Since(start)}
	if len(acked) < r {
		return nil, m, ErrQuorumNotMet
	}
	if !haveBest || best.deleted {
		return nil, m, ErrNotFound
	}
	return best.value, m, nil
}

// Delete writes a tombstone to key's preference list, requiring W acks like
// Put. Deleted keys are excluded from Keys() and from future Gets.
func (s *Store) Delete(key string) (Metrics, error) {
	start := time.Now()
	pref := s.preferenceList(key)
	if len(pref) == 0 {
		return Metrics{Elapsed: time.Since(start)}, ErrNoNodes
	}
	ver := s.nextVersion()

	var contacted, acked []string
	for _, id := range pref {
		contacted = append(contacted, id)
		s.mu.RLock()
		node := s.nodes[id]
		s.mu.RUnlock()
		node.mu.Lock()
		if node.up {
			node.data[key] = versionedValue{version: ver, deleted: true}
			acked = append(acked, id)
		}
		node.mu.Unlock()
	}

	m := Metrics{Contacted: contacted, Acked: acked, Elapsed: time.Since(start)}
	if len(acked) < s.w {
		return m, ErrQuorumNotMet
	}
	return m, nil
}

// Keys returns the deduplicated set of currently-live (non-deleted) keys
// across every node, for demo/inspection purposes.
func (s *Store) Keys() []string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	seen := make(map[string]bool)
	for _, node := range s.nodes {
		node.mu.Lock()
		for k, v := range node.data {
			if !v.deleted {
				seen[k] = true
			}
		}
		node.mu.Unlock()
	}
	keys := make([]string, 0, len(seen))
	for k := range seen {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

// AddNodeWithStats adds a new physical node and reports how many
// currently-live keys changed primary node as a result, compared to what a
// naive hash(key)%n scheme would have moved for the same topology change.
func (s *Store) AddNodeWithStats(newNodeID string) RemapStats {
	keys := s.Keys()

	s.mu.RLock()
	beforeNodes := s.ring.Nodes()
	before := make(map[string]string, len(keys))
	naiveBefore := make(map[string]string, len(keys))
	for _, k := range keys {
		before[k] = s.ring.Get(k, 1)[0]
		naiveBefore[k] = ring.NaiveNode(k, beforeNodes)
	}
	s.mu.RUnlock()

	s.AddNode(newNodeID)

	s.mu.RLock()
	afterNodes := s.ring.Nodes()
	stats := RemapStats{TotalKeys: len(keys)}
	for _, k := range keys {
		if s.ring.Get(k, 1)[0] != before[k] {
			stats.Moved++
		}
		if ring.NaiveNode(k, afterNodes) != naiveBefore[k] {
			stats.NaiveMoved++
		}
	}
	s.mu.RUnlock()

	return stats
}

// Ring exposes read-only topology info for the demo UI (node preference
// lists per key, etc.) without leaking mutation access to the ring itself.
func (s *Store) PreferenceListFor(key string) []string {
	return s.preferenceList(key)
}
