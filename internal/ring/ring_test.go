package ring

import (
	"fmt"
	"testing"
)

func sampleKeys(n int) []string {
	keys := make([]string, n)
	for i := 0; i < n; i++ {
		keys[i] = fmt.Sprintf("object-%d", i)
	}
	return keys
}

// TestConsistentHashing_MinimizesRemappingOnNodeChange is the shape-guard
// test for this whole project: it proves, rather than asserts, that
// consistent hashing remaps far fewer keys on a node-count change than the
// naive hash(key) % n scheme it replaces.
func TestConsistentHashing_MinimizesRemappingOnNodeChange(t *testing.T) {
	initial := []string{"node-a", "node-b", "node-c", "node-d", "node-e", "node-f"}
	keys := sampleKeys(10000)

	r := New(200)
	for _, id := range initial {
		r.Add(id)
	}
	before := make(map[string]string, len(keys))
	for _, k := range keys {
		before[k] = r.Get(k, 1)[0]
	}
	naiveBefore := make(map[string]string, len(keys))
	for _, k := range keys {
		naiveBefore[k] = NaiveNode(k, initial)
	}

	r.Add("node-g")
	withSeven := append(append([]string(nil), initial...), "node-g")

	ringMoved, naiveMoved := 0, 0
	for _, k := range keys {
		if r.Get(k, 1)[0] != before[k] {
			ringMoved++
		}
		if NaiveNode(k, withSeven) != naiveBefore[k] {
			naiveMoved++
		}
	}

	ringFrac := float64(ringMoved) / float64(len(keys))
	naiveFrac := float64(naiveMoved) / float64(len(keys))

	// Adding a 7th node to 6 should move close to 1/7 of keys under
	// consistent hashing. Allow generous slack for hash-distribution noise.
	if ringFrac > 0.30 {
		t.Errorf("consistent hashing remapped %.1f%% of keys on node add, want <30%%", ringFrac*100)
	}
	// Naive modulo hashing is expected to scatter almost everything.
	if naiveFrac < 0.70 {
		t.Errorf("naive hashing only remapped %.1f%% of keys on node add, want >70%% (weak test fixture)", naiveFrac*100)
	}
	if ringFrac >= naiveFrac {
		t.Errorf("consistent hashing (%.1f%%) did not clearly beat naive hashing (%.1f%%) on remapping", ringFrac*100, naiveFrac*100)
	}
	t.Logf("remapped on node add: consistent-hash=%.1f%%, naive=%.1f%%", ringFrac*100, naiveFrac*100)
}

func TestGet_IsDeterministicForStableRing(t *testing.T) {
	r := New(100)
	for _, id := range []string{"n1", "n2", "n3"} {
		r.Add(id)
	}
	for _, k := range sampleKeys(50) {
		first := r.Get(k, 2)
		second := r.Get(k, 2)
		if len(first) != len(second) || first[0] != second[0] || first[1] != second[1] {
			t.Fatalf("Get(%q) not deterministic: %v vs %v", k, first, second)
		}
	}
}

func TestGet_ReturnsDistinctPhysicalNodes(t *testing.T) {
	r := New(150)
	for _, id := range []string{"n1", "n2", "n3", "n4"} {
		r.Add(id)
	}
	for _, k := range sampleKeys(200) {
		pref := r.Get(k, 3)
		if len(pref) != 3 {
			t.Fatalf("Get(%q, 3) returned %d nodes, want 3", k, len(pref))
		}
		seen := map[string]bool{}
		for _, id := range pref {
			if seen[id] {
				t.Fatalf("Get(%q, 3) returned duplicate node %q in %v", k, id, pref)
			}
			seen[id] = true
		}
	}
}

func TestGet_ShrinksWhenFewerNodesThanRequested(t *testing.T) {
	r := New(100)
	r.Add("only-node")
	pref := r.Get("some-key", 3)
	if len(pref) != 1 || pref[0] != "only-node" {
		t.Fatalf("Get with 1 node on ring = %v, want [only-node]", pref)
	}
}

func TestRemove_TakesNodeOffRing(t *testing.T) {
	r := New(100)
	r.Add("n1")
	r.Add("n2")
	r.Remove("n1")
	for _, k := range sampleKeys(50) {
		if got := r.Get(k, 1)[0]; got != "n2" {
			t.Fatalf("Get(%q) after removing n1 = %q, want n2", k, got)
		}
	}
}
