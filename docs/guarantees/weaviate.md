# Weaviate Distributed Consistency & Replication Guarantees

> **Status:** Signed off by Danny Zheng (2026-12-08) — Milestone 0 approved.
> **Pinned target version:** `cr.weaviate.io/semitechnologies/weaviate:1.41.2` (Blueprint baseline `1.40.4`; updated to latest `v1.41.x` patch released 2026-12-08).
> **Hard Rule #8:** Never edit this file without asking the human first.

---

## Numbered Claims

### `W1` (Seed `W-a`) — Raft for Metadata Only; Leaderless Data Objects
- **Setting:** Clustered Weaviate (`RAFT_JOIN`, `RAFT_BOOTSTRAP_EXPECT=3`, `CLUSTER_JOIN`) with collection `replicationConfig.factor >= 2`. Raft replicates schema/collection metadata and shard topology; data object writes and reads use a Dynamo-style leaderless coordinator path.
- **Doc link:** https://docs.weaviate.io/weaviate/concepts/replication-architecture/cluster-architecture
- **Label:** `promise`
- **Testability:** Testable via `W-01`–`W-05`. Data-path experiments target the leaderless coordinator path (isolated nodes, partial quorum writes/reads) rather than assuming a single data leader.

### `W2` (Seed `W-b`) — Tunable Consistency Levels (`ONE`, `QUORUM`, `ALL`)
- **Setting:** Query parameter `?consistency_level=ONE|QUORUM|ALL` on object writes, deletes, and reads (`QUORUM` = `floor(n/2) + 1` replicas; default `QUORUM` when replication is enabled).
- **Doc link:** https://docs.weaviate.io/weaviate/concepts/replication-architecture/consistency
- **Label:** `promise`
- **Testability:** Testable via `W-01`, `W-02`. At `ALL` on RF=3 with 1 node killed (`W-02`), writes must fail cleanly rather than returning `200` without all `n` replicas, and any acknowledged write must survive.

### `W3` (Seed `W-c`) — `r + w > n` Overlap Claim vs Eventual Consistency
- **Setting:** `replicationConfig.factor=3` with `consistency_level=QUORUM` (`w=2`, `r=2`, `r+w=4 > 3`) for both writes and reads.
- **Doc link:** https://docs.weaviate.io/weaviate/concepts/replication-architecture/consistency
- **Label:** `promise` (qualified by same-page `warning` — see Contradictions)
- **Testability:** Primary target of `W-01`. RIFT runs per-key Porcupine linearizability checking at `QUORUM`/`QUORUM` with 3 replicas while isolating 1 node under concurrent hot-key writes.

### `W4` (Seed `W-d`) — Local Index Used for Search Result Lists
- **Setting:** Vector searches (`nearVector` via GraphQL/gRPC) on a replicated collection, regardless of read `consistency_level`. Candidate result IDs come from the coordinator node's local index (though object hydration may respect consistency/read repair).
- **Doc link:** https://docs.weaviate.io/weaviate/concepts/replication-architecture/consistency
- **Label:** `warning`
- **Testability:** Testable via `X-01`, `X-02`, and `W-01`. Stale search candidate lists during active writes/faults are documented (`index-lag` or `documented-staleness`); RIFT flags them as `candidate-violation` only if staleness persists after full quiesce.

### `W5` (Seed `W-e`) — Deletion Conflict Resolution Strategies
- **Setting:** Collection `replicationConfig.deletionStrategy` set to `NoAutomatedResolution`, `DeleteOnConflict`, or `TimeBasedResolution` (default since v1.36).
- **Doc link:** https://docs.weaviate.io/weaviate/configuration/replication
- **Label:** `promise` (`DeleteOnConflict`) / `warning` (`NoAutomatedResolution`, `TimeBasedResolution`)
- **Testability:**
  - `W-03` (`DeleteOnConflict`): Deleted objects must never resurrect after partition heal and quiesce (`candidate-violation` if resurrected).
  - `W-04` (`NoAutomatedResolution`): Resurrection is documented; RIFT classifies it as `documented-staleness` and reports the rate.
  - `W-06` (`TimeBasedResolution` + `epochd` clock skew): Measures how wall-clock skew flips delete-vs-recreate outcomes.

### `W6` (Seed `W-f`) — Asynchronous Merkle-Tree Replication
- **Setting:** `replicationConfig.asyncEnabled=true` (default above `factor=1` since v1.38). Compares Merkle hash trees built from object update timestamps in background sync intervals.
- **Doc link:** https://docs.weaviate.io/weaviate/concepts/replication-architecture/consistency
- **Label:** `default`
- **Testability:** Testable via `W-01`, `W-03`, `X-02`. RIFT waits longer than the configured async sync interval during quiesce before dumping `S`. Disagreement resolving within quiesce is `convergence-delay`; persistent divergence after quiesce is `candidate-violation`.

### `W7` (Seed `W-g`) — Stale Reads Allowed at `ONE`
- **Setting:** Read `consistency_level=ONE` on a replicated collection (`factor >= 2`).
- **Doc link:** https://docs.weaviate.io/weaviate/concepts/replication-architecture/consistency
- **Label:** `warning`
- **Testability:** When `read_opts.consistency=ONE`, stale reads are `documented-staleness` (frequency measured only, never flagged as `candidate-violation`).

### `W8` (Seed `W-h`) — Replica Movement Durability (`INTEGRATING` State)
- **Setting:** Cluster env `REPLICA_MOVEMENT_ENABLED=true` (hard-link-capable volume required in `v1.41+`); replica moved via `POST /v1/replication/replicate` (`type: "MOVE"`). Introduced `INTEGRATING` state in v1.38 so writes accepted during a move are not lost.
- **Doc link:** https://docs.weaviate.io/weaviate/configuration/replication
- **Label:** `promise`
- **Testability:** Testable via `W-05`. Moves a shard replica under concurrent load and checks every acknowledged write and delete in `E` against final `S`.

---

## Flagged Contradictions & Tensions

1. **`W3` Internal Contradiction (Strong Consistency vs Eventual Consistency):**
   The Weaviate consistency page states that `r + w > n` provides "strong consistency," while the very same page states that replicated data objects are "eventually consistent." Without consensus or version-vector/Paxos coordination on concurrent writes, overlapping quorums (`QUORUM`/`QUORUM`) are NOT strictly linearizable under concurrent writers and partial failures (last-write-wins / read-repair races can reorder or overwrite concurrent writes). `W-01` explicitly tests this tension with Porcupine.
2. **`W2` vs `W4` (Search Does Not Honor Quorum Consistency):**
   Even when `consistency_level=ALL` or `QUORUM` is configured (`W2`), vector search candidate lists come from the coordinator's local HNSW index (`W4`), which can omit newly written objects or include deleted objects until async sync / local indexing catches up. (Also note open issue `#13302` below.)
3. **`W5` (`TimeBasedResolution`) vs Physical Clock Skew:**
   `TimeBasedResolution` relies on wall-clock timestamps across nodes (`lastUpdateTimeUnix`), which are not synchronized across machines without atomic/logical clocks (see open issue `#14110` and experiment `W-06`).

---

## Recent Upstream GitHub Issues (Last 12 Months, Checked 2026-12-08)

Listed for duplicate avoidance during finding triage:

- **#14133** (open, 2026-12-01) — *Deleting a nonexistent object returns 204/True instead of the documented 404/False*: https://github.com/weaviate/weaviate/issues/14133
- **#14110** (open, 2026-11-30) — *With `TimeBasedResolution`, a re-insert answered 200 at `QUORUM` is later deleted on every replica when the deleting node's clock is 20 ms ahead*: https://github.com/weaviate/weaviate/issues/14110
- **#14107** (open, 2026-11-30) — *A power loss within ~30 s of creating a shard leaves it unloadable for good (`proplengths` renamed without `fsync`)*: https://github.com/weaviate/weaviate/issues/14107
- **#14022** (open, 2026-11-25) — *Setting `GRPC_CERT_FILE` breaks replica movement: nodes dial peers' internal cluster API port with TLS*: https://github.com/weaviate/weaviate/issues/14022
- **#13609** (open, 2026-10-26) — *HNSW `nearVector` returns 0–2 hits for 3–9 readable objects across replicas on v1.38.15*: https://github.com/weaviate/weaviate/issues/13609
- **#13302** (open, 2026-09-28) — *Consistency level `ALL`/`QUORUM` succeeds with replicas down: level computed over reachable replicas since v1.31, searches never enforce it*: https://github.com/weaviate/weaviate/issues/13302
