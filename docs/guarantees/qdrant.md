# Qdrant Distributed Consistency & Replication Guarantees

> **Status:** Signed off by Danny Zheng (2026-12-08) — Milestone 0 approved.
> **Pinned target version:** `qdrant/qdrant:v1.20.3` (Blueprint baseline `v1.20.2`; updated to latest `v1.20.x` patch verified 2026-12-08).
> **Hard Rule #8:** Never edit this file without asking the human first.

---

## Numbered Claims

### `Q1` (Seed `Q-a`) — Availability-First Defaults and Eventual Convergence
- **Setting:** Default collection/request settings (`replication_factor >= 2`, `write_consistency_factor=1`, `ordering=weak`, default read `consistency`).
- **Doc link:** https://qdrant.tech/documentation/scaling/consistency-guarantees/
- **Label:** `default`
- **Testability:** Testable via `Q-02`, `X-01`, `X-02`. RIFT allows replica divergence and stale reads during faults (`documented-staleness` / `convergence-delay`), and flags divergence only if replicas fail to converge after the post-heal quiesce period (`candidate-violation`).

### `Q2` (Seed `Q-b`) — Write Consistency Factor & Durability Against Crashes
- **Setting:** Collection created with `replication_factor=N` and `write_consistency_factor=W` (specifically `W = N`, e.g., `replication_factor=3`, `write_consistency_factor=3`), plus `wait=true` on writes (`Q6`).
- **Doc link:** https://qdrant.tech/documentation/scaling/consistency-guarantees/
- **Label:** `promise`
- **Testability:** Testable via `Q-01`, `Q-04`, `Q-05`, `Q-06`. Writes must fail when fewer than `W` replicas are active; any write acknowledged as `ok` when `W = N` must survive crashes/restarts and remain durable in `S`.

### `Q3` (Seed `Q-c`) — Tunable Read Consistency (`majority`, `quorum`, `all`, integer)
- **Setting:** Read/search request query parameter `?consistency=majority|quorum|all|<k>` paired with `write_consistency_factor` (`Q2`). With `write_consistency_factor=3` and `consistency=majority` or `quorum` on a 3-node RF=3 cluster, read quorums intersect write acks.
- **Doc link:** https://qdrant.tech/documentation/scaling/consistency-guarantees/
- **Label:** `promise`
- **Testability:** Testable via `Q-05` (and Porcupine checks when paired with `Q2` and `Q6`). `majority` queries all active replicas and returns the majority version; `quorum` requires majority agreement; `all` requires all active replicas.

### `Q4` (Seed `Q-d`) — Per-Request Write Ordering (`weak`, `medium`, `strong`)
- **Setting:** Request query parameter `?ordering=weak|medium|strong` on point upsert/delete requests. `medium` and `strong` serialize writes through an elected shard leader; `strong` refuses writes when the elected leader is unavailable.
- **Doc link:** https://qdrant.tech/documentation/scaling/consistency-guarantees/
- **Label:** `promise`
- **Testability:** Testable via `Q-03` (kill the elected Raft/shard leader during `ordering=strong` writes). Unavailability (rejected/timed-out writes) is documented and allowed; lost acknowledged writes or out-of-order application across replicas are violations.

### `Q5` (Seed `Q-e`) — Point Operations Bypass Raft Consensus
- **Setting:** Distributed cluster mode (`QDRANT__CLUSTER__ENABLED=true`); applies regardless of write factor unless paired with `ordering=strong` and `write_consistency_factor`. Raft replicates cluster topology, shard state, and collection schema only, not individual point updates.
- **Doc link:** https://qdrant.tech/documentation/scaling/distributed_deployment/
- **Label:** `warning`
- **Testability:** Testable via `Q-02`. Concurrent point updates under `weak` ordering / `write_consistency_factor=1` can diverge across replicas even while `/cluster` Raft status reports healthy.

### `Q6` (Seed `Q-f`) — No Atomic Distributed Updates; `wait=true` Required for Application
- **Setting:** Request query parameter `?wait=true` (vs default `wait=false`) on `PUT /collections/{name}/points` and `POST /collections/{name}/points/delete`. Qdrant does not provide cross-node atomic transactions; `wait=true` blocks until the operation is applied on acknowledging replicas.
- **Doc link:** https://qdrant.tech/documentation/scaling/consistency-guarantees/
- **Label:** `warning`
- **Testability:** Partially testable (`Q-01`–`Q-06` always set `wait=true` for durability/linearizability tests). Cross-request multi-point atomicity is **untestable** as an invariant because Qdrant explicitly disclaims atomic distributed updates.

### `Q7` (Seed `Q-g`) — Minimum Fault-Tolerant Topology
- **Setting:** Cluster with `>= 3` nodes (`qdrant-node1..3`) and collection `replication_factor >= 2` (3 for majority/full-quorum tests).
- **Doc link:** https://qdrant.tech/documentation/scaling/distributed_deployment/
- **Label:** `promise`
- **Testability:** Enforced as the topology precondition for `Q-01`–`Q-06` (and `Q-04` RF=2 on 3 nodes during `move_shard` with sender killed mid-transfer).

---

## Flagged Contradictions & Tensions

1. **`Q2`/`Q3`/`Q4` vs `Q5`/`Q6` (No Global Point Raft + No Atomic Distributed Updates):**
   Even with `write_consistency_factor=RF` (`Q2`) and `ordering=strong` (`Q4`), point writes still do not go through Raft (`Q5`) and are not atomic distributed commits (`Q6`). Under a leader crash or network partition right after partial replica application, a write that returns an error or timeout may still be applied on a subset of replicas (indeterminate outcome). RIFT MUST treat every non-validation write error as indeterminate so partial-application recoveries are not mislabeled as violations.
2. **Release-note nuance (`v1.19.2`, `v1.20.2`, `v1.20.3`):**
   Recent Qdrant releases patched torn-write storage corruption (`v1.19.2`), new peer join failures right after leader election (`v1.20.2`), and deleted points reappearing after shard snapshot transfers (`v1.20.3`). Experiments `Q-01`, `Q-04`, and `Q-06` target these exact transitions.

---

## Recent Upstream GitHub Issues (Last 12 Months, Checked 2026-12-08)

Listed for duplicate avoidance during finding triage:

- **#11897** (open, 2026-12-02) — *Writes to a shard block for 15-57 s while a restarted node catches up (queue proxy transfer holds `update_lock` for its last batch)*: https://github.com/qdrant/qdrant/issues/11897
- **#11803** (open, 2026-11-29) — *RRF silently merges points with identical IDs across custom shard keys, causing missing search results*: https://github.com/qdrant/qdrant/issues/11803
- **#11720** (open, 2026-11-25) — *Async vector updates bypass dimension validation: 200 acknowledged but the update is silently dropped*: https://github.com/qdrant/qdrant/issues/11720
- **#11719** (open, 2026-11-25) — *gRPC batch `update_vectors` accepts an empty dense vector for `wait=false` and silently drops the operation*: https://github.com/qdrant/qdrant/issues/11719
- **#11556** (closed, 2026-11-15) — *Collections deleted during Raft snapshot reconciliation when local UUID is None*: https://github.com/qdrant/qdrant/issues/11556
- **#10894** (open, 2026-10-01) — *Flaky test `content_manager::consensus_state_machine::tests::replay::replay_after_crash_converges`*: https://github.com/qdrant/qdrant/issues/10894
- **Changelog (`v1.20.2` / `v1.20.3`)** — https://qdrant.tech/changelog/ (peer join after election fix in `v1.20.2`; deleted point resurrection after shard snapshot transfer & standalone-to-cluster data deletion fix in `v1.20.3`).
