// Package ring implements a consistent hash ring with virtual nodes, used to
// place objects onto a small set of storage nodes so that adding or removing
// a node only remaps a small fraction of keys instead of nearly all of them.
package ring

import (
	"hash/crc32"
	"sort"
	"strconv"
	"sync"
)

// Ring maps keys onto a fixed set of physical node IDs via consistent
// hashing. Each physical node owns many virtual points on the ring so that
// load stays roughly balanced even with a small number of physical nodes.
type Ring struct {
	mu           sync.RWMutex
	vnodesPerPhy int
	hashes       []uint32          // sorted virtual-node positions
	owner        map[uint32]string // vnode position -> physical node ID
	nodes        map[string]bool   // physical node ID -> present
}

// New creates a Ring with vnodesPerPhy virtual nodes per physical node
// added. More virtual nodes give better load balance at the cost of more
// bookkeeping; 100-300 is a typical real-world range.
func New(vnodesPerPhy int) *Ring {
	if vnodesPerPhy < 1 {
		vnodesPerPhy = 1
	}
	return &Ring{
		vnodesPerPhy: vnodesPerPhy,
		owner:        make(map[uint32]string),
		nodes:        make(map[string]bool),
	}
}

func vnodeHash(nodeID string, i int) uint32 {
	return crc32.ChecksumIEEE([]byte(nodeID + "#" + strconv.Itoa(i)))
}

// Add places nodeID's virtual nodes onto the ring. A no-op if nodeID is
// already present.
func (r *Ring) Add(nodeID string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.nodes[nodeID] {
		return
	}
	r.nodes[nodeID] = true
	for i := 0; i < r.vnodesPerPhy; i++ {
		h := vnodeHash(nodeID, i)
		if _, exists := r.owner[h]; exists {
			continue // hash collision on a vnode point; skip rather than clobber
		}
		r.owner[h] = nodeID
		r.hashes = append(r.hashes, h)
	}
	sort.Slice(r.hashes, func(i, j int) bool { return r.hashes[i] < r.hashes[j] })
}

// Remove takes nodeID and all its virtual nodes off the ring.
func (r *Ring) Remove(nodeID string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.nodes[nodeID] {
		return
	}
	delete(r.nodes, nodeID)
	kept := r.hashes[:0]
	for _, h := range r.hashes {
		if r.owner[h] == nodeID {
			delete(r.owner, h)
			continue
		}
		kept = append(kept, h)
	}
	r.hashes = kept
}

// Get returns a preference list of up to n distinct physical node IDs for
// key, walking clockwise from key's position on the ring. The list may be
// shorter than n if fewer than n physical nodes are present.
func (r *Ring) Get(key string, n int) []string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if len(r.hashes) == 0 || n <= 0 {
		return nil
	}
	h := crc32.ChecksumIEEE([]byte(key))
	start := sort.Search(len(r.hashes), func(i int) bool { return r.hashes[i] >= h })

	seen := make(map[string]bool, n)
	pref := make([]string, 0, n)
	for i := 0; i < len(r.hashes) && len(pref) < n && len(seen) < len(r.nodes); i++ {
		idx := (start + i) % len(r.hashes)
		nodeID := r.owner[r.hashes[idx]]
		if seen[nodeID] {
			continue
		}
		seen[nodeID] = true
		pref = append(pref, nodeID)
	}
	return pref
}

// Nodes returns the set of physical node IDs currently on the ring, in no
// particular order.
func (r *Ring) Nodes() []string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]string, 0, len(r.nodes))
	for id := range r.nodes {
		out = append(out, id)
	}
	sort.Strings(out)
	return out
}

// NaiveNode maps key onto one of n physical nodes with plain hash(key) % n,
// the scheme every consistent-hash ring exists to avoid. It exists only so
// tests (and the demo UI) can measure how much worse naive remapping is.
func NaiveNode(key string, nodeIDs []string) string {
	if len(nodeIDs) == 0 {
		return ""
	}
	sorted := append([]string(nil), nodeIDs...)
	sort.Strings(sorted)
	h := crc32.ChecksumIEEE([]byte(key))
	return sorted[int(h)%len(sorted)]
}
