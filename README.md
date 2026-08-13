# objectlab

A minimal S3-like object store with no leader and no single point of failure.
Every object is placed on a ring of storage nodes by **consistent hashing**, and reads
and writes only need a **quorum** of replicas to succeed — Dynamo-style, not
Raft-style. Kill a node in the live demo and watch reads keep working anyway.

## Why this project

`raftkv` proves the other half of this problem: a leader and a consensus protocol
guaranteeing strict, agreed-upon order across replicas — the approach behind etcd,
Consul, and CockroachDB. Real object stores — DynamoDB, Cassandra, and (per the
original Dynamo paper) Amazon's own early S3-era thinking — bet the opposite way: no
leader, no consensus round, durability instead from **quorum overlap** across
replicas that don't have to agree on anything except "the higher version wins."

This project implements and tests that side of the CAP trade-off space:

- **`internal/ring`** — a consistent hash ring with virtual nodes, so adding or
  removing a physical node only remaps the small slice of the ring it now owns,
  instead of scattering nearly everything the way `hash(key) % n` does.
- **`internal/objectstore`** — Put/Get/Delete against a preference list of N
  replicas, succeeding once W (write) or R (read) of them respond. With `W=2, R=2,
  N=3`, `W+R>N` guarantees every read overlaps at least one replica from every prior
  successful write — the core Dynamo correctness argument, proven with a test that
  actually kills a node and checks the read, not just asserted in prose.

Not tied to a résumé line. Like `raftkv`, `inferlab`, and `feedlab`, this exists to
prove systems fundamentals directly — the algorithm family behind every "design a
key-value store" or "design S3" system-design interview question.

## Live demo

```
go run ./cmd/server
# open http://localhost:8080
```

Click any node on the ring to fail or recover it, put an object, then read it back
after killing one of its three replicas — the read still succeeds. Add a 7th node and
watch the remap panel report, from real measurements against the objects you've
actually written, how few keys moved compared to what naive `hash(key) % n` hashing
would have moved.

## Design decisions & trade-offs

- **Consistent hashing with virtual nodes**: each physical node owns ~150 points on
  the ring instead of one, so load stays roughly balanced even with a handful of
  nodes. `internal/ring`'s `NaiveNode` helper exists purely so the demo and tests can
  measure the naive alternative's remap cost for comparison — it's not part of the
  store's actual read/write path.
- **Sloppy quorum, not strict membership**: `Put`/`Delete` write best-effort to every
  reachable node in the preference list, not just the first W — a temporarily-down
  node doesn't block writes to the others.
- **Last-write-wins conflict resolution**: each write gets a strictly increasing
  version number; `Get` returns the highest version seen among the replicas it reads.
  Real Dynamo used vector clocks and app-level conflict resolution for the cases LWW
  gets wrong (concurrent writes with no causal order) — this project takes the
  simpler, honestly-simpler LWW approach and says so here rather than pretending
  otherwise.
- **Fail is an outage, not a departure**: a failed node stays on the ring (its
  preference-list membership doesn't change) — it just stops acking. That's a real
  outage. Actually leaving the ring (`ring.Remove`) is a different operation this
  project doesn't wire up to the demo, since simulating true data migration on
  node departure was out of scope.
- **Real measurement, not simulation**: every `Contacted`/`Acked`/`Elapsed` number in
  the demo comes from actually executing the operation against the in-memory
  simulated nodes (`internal/objectstore`). Nothing is a canned or estimated figure.

## Running the tests

```bash
go test ./... -v
```

The two invariant tests that matter most:
- `TestConsistentHashing_MinimizesRemappingOnNodeChange`
  (`internal/ring/ring_test.go`) — proves, rather than asserts, that consistent
  hashing remaps roughly `1/n` of keys on a node-count change versus the ~85%+ a naive
  modulo scheme scatters.
- `TestQuorumReadWrite_SurvivesMinorityNodeFailure`
  (`internal/objectstore/store_test.go`) — kills one of three replicas mid-test and
  proves both `Get` and a subsequent `Put` still succeed, and that a replica which
  missed a write while down never causes a stale read once it's back
  (`TestReadAfterWrite_AlwaysSeesLatestVersion`).

## Known limitations / roadmap

- Single process, in-memory only — no real network calls between "nodes" (they're
  simulated in one Go process), no persistence, no real distribution across multiple
  machines.
- No anti-entropy or background read-repair — a stale replica only gets corrected the
  next time a client happens to read through it and a newer version wins locally; it
  doesn't get proactively fixed.
- Last-write-wins, not vector clocks — concurrent writes with no causal order will
  silently pick the "later" one by version number rather than surfacing the conflict.
- Node departure (`ring.Remove`) exists in `internal/ring` and is tested there, but
  isn't wired into the live demo or `objectstore`, since simulating actual data
  migration off a departing node was out of scope for a minimal demo.

## What each package proves

- `internal/ring` — a consistent hash ring with virtual nodes; the remap-on-change
  invariant is its core test.
- `internal/objectstore` — the quorum read/write/delete logic and LWW reconciliation
  over simulated storage nodes; the failure-survival invariant is its core test.
- `internal/api` — HTTP handlers over both, mirroring quorum and remap metrics
  straight through to JSON so the browser demo shows real numbers, not canned ones.
