package objectstore

import (
	"errors"
	"testing"
)

func newTestStore(t *testing.T) *Store {
	t.Helper()
	s := New(3, 2, 2, 100) // N=3, W=2, R=2: W+R>N guarantees read/write overlap
	for _, id := range []string{"node-a", "node-b", "node-c"} {
		s.AddNode(id)
	}
	return s
}

func TestPutGet_RoundTrip(t *testing.T) {
	s := newTestStore(t)
	if _, err := s.Put("k1", []byte("hello")); err != nil {
		t.Fatalf("Put: %v", err)
	}
	got, _, err := s.Get("k1")
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if string(got) != "hello" {
		t.Fatalf("Get returned %q, want %q", got, "hello")
	}
}

func TestGet_UnknownKeyReturnsNotFound(t *testing.T) {
	s := newTestStore(t)
	if _, _, err := s.Get("missing"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("Get(missing) err = %v, want ErrNotFound", err)
	}
}

// TestQuorumReadWrite_SurvivesMinorityNodeFailure is the key correctness
// invariant of the whole project: with N=3, W=2, R=2, killing any single
// node must not affect reads or writes, because W+R>N guarantees the
// surviving nodes still form a valid quorum for both operations.
func TestQuorumReadWrite_SurvivesMinorityNodeFailure(t *testing.T) {
	s := newTestStore(t)
	if _, err := s.Put("k1", []byte("v1")); err != nil {
		t.Fatalf("Put before failure: %v", err)
	}

	pref := s.PreferenceListFor("k1")
	killed := pref[0]
	if err := s.Fail(killed); err != nil {
		t.Fatalf("Fail(%s): %v", killed, err)
	}

	got, m, err := s.Get("k1")
	if err != nil {
		t.Fatalf("Get after killing %s: %v (metrics=%+v)", killed, err, m)
	}
	if string(got) != "v1" {
		t.Fatalf("Get after node failure = %q, want v1", got)
	}

	if _, err := s.Put("k2", []byte("v2")); err != nil {
		t.Fatalf("Put after killing %s: %v", killed, err)
	}
}

func TestPut_FailsQuorumWhenTooManyNodesDown(t *testing.T) {
	s := newTestStore(t)
	pref := s.PreferenceListFor("k1")
	// Kill 2 of the 3 preference-list nodes; only 1 remains, below W=2.
	if err := s.Fail(pref[0]); err != nil {
		t.Fatal(err)
	}
	if err := s.Fail(pref[1]); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Put("k1", []byte("v1")); !errors.Is(err, ErrQuorumNotMet) {
		t.Fatalf("Put with 2/3 nodes down err = %v, want ErrQuorumNotMet", err)
	}
}

// TestReadAfterWrite_AlwaysSeesLatestVersion proves last-write-wins
// reconciliation actually resolves stale replicas correctly: a node that
// missed the second write (because it was down) must never cause Get to
// return the stale first value once quorum overlap guarantees at least one
// up-to-date replica is read.
func TestReadAfterWrite_AlwaysSeesLatestVersion(t *testing.T) {
	s := newTestStore(t)
	if _, err := s.Put("k1", []byte("v1")); err != nil {
		t.Fatalf("first Put: %v", err)
	}

	pref := s.PreferenceListFor("k1")
	staleNode := pref[len(pref)-1] // will miss the second write
	if err := s.Fail(staleNode); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Put("k1", []byte("v2")); err != nil {
		t.Fatalf("second Put while %s down: %v", staleNode, err)
	}
	if err := s.Recover(staleNode); err != nil {
		t.Fatal(err)
	}

	got, _, err := s.Get("k1")
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if string(got) != "v2" {
		t.Fatalf("Get returned %q, want latest value v2 (stale replica should not win)", got)
	}
}

func TestDelete_RemovesKeyFromFutureGets(t *testing.T) {
	s := newTestStore(t)
	if _, err := s.Put("k1", []byte("v1")); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Delete("k1"); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	if _, _, err := s.Get("k1"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("Get after Delete err = %v, want ErrNotFound", err)
	}
	for _, k := range s.Keys() {
		if k == "k1" {
			t.Fatalf("Keys() still lists deleted key k1")
		}
	}
}

// TestAddNodeWithStats_MovesFarFewerKeysThanNaive is the store-level
// integration echo of the ring package's shape-guard test, proving the
// payoff holds for keys that were actually Put through the store, not just
// synthetic ring lookups.
func TestAddNodeWithStats_MovesFarFewerKeysThanNaive(t *testing.T) {
	s := New(3, 2, 2, 200)
	for _, id := range []string{"a", "b", "c", "d", "e", "f"} {
		s.AddNode(id)
	}
	for i := 0; i < 2000; i++ {
		key := "key-" + string(rune('a'+i%26)) + string(rune(i))
		if _, err := s.Put(key, []byte("v")); err != nil {
			t.Fatalf("Put(%s): %v", key, err)
		}
	}

	stats := s.AddNodeWithStats("g")
	if stats.TotalKeys == 0 {
		t.Fatal("no keys tracked before add — test fixture broken")
	}
	movedFrac := float64(stats.Moved) / float64(stats.TotalKeys)
	naiveFrac := float64(stats.NaiveMoved) / float64(stats.TotalKeys)
	if movedFrac >= naiveFrac {
		t.Fatalf("consistent-hash moved %.1f%%, naive moved %.1f%% — expected consistent hashing to move far fewer", movedFrac*100, naiveFrac*100)
	}
	t.Logf("AddNodeWithStats: moved=%.1f%% naiveMoved=%.1f%% of %d keys", movedFrac*100, naiveFrac*100, stats.TotalKeys)
}
