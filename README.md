# RIFT — Reproducible Invariant and Fault Testing

**Author:** Danny Zheng  
**Targets:** Qdrant `v1.20.3` · Weaviate `1.41.2`  
**Stack:** Go `1.27.5` · Porcupine `v1.3.1` · Docker Compose · Pumba `1.6.0` · `iptables` · `epochd v0.9.0` · Python (NumPy, Matplotlib, Jinja2) · GitHub Actions (`$0` public runner CI)

RIFT runs seeded concurrent clients against three-node **Qdrant** and **Weaviate** clusters in Docker while injecting crashes, pauses, peer-only network partitions, packet loss/jitter, shard/replica movement, and x86-64 vDSO wall-clock skew. Every operation is recorded with an atomic monotonic clock, checked strictly against documented database guarantees ([docs/guarantees/](docs/guarantees/)), and classified into five non-overlapping buckets so ANN approximation error and async index lag are never confused with data loss.

---

## Architecture

```text
experiments/<name>.yaml
        │
        ▼
Controller (cmd/rift — Go CLI)
  ├── Workload Runner       10k-point Gaussian-mixture vectors, 50-key hot set, pinned clients
  ├── Fault Scheduler       kill/restart, kill_all_restart, pause, iptables DROP (full/asym/bridge), Pumba netem, shard move, epochd clock skew
  └── Atomic Recorder       shared MonotonicClock -> history.jsonl, run.json, stored_state.json, served_queries.json
        │
        ├── Adapters: qdrant (v1.20.3) | weaviate (1.41.2) | toyrep (in-process fake store)
        │
        ▼
Checker & Analysis
  ├── Porcupine per key     indeterminate writes extended to end of history (Return = max + 1000)
  ├── Three-state compare   E (history) vs S (post-quiesce strong/node dumps) vs R (200 fixed queries)
  ├── Extra Oracles         ALL/kill_all_restart write-ack legality, ghost search hits, vector-to-rev integrity
  ├── Parallel Exact-kNN    Go min-heap brute-force cosine top-k -> recall.csv (+ NumPy fallback in analysis/recall.py)
  └── 5-Bucket Classifier   verdicts.json, timeline.png, recall.csv, report.html, porcupine_key_<k>.html
```

---

## Correctness Model & Five-Bucket Classification

1. **Claim-backed checks ([docs/guarantees/](docs/guarantees/)):** Every experiment cites numbered claims (`Q1`–`Q7`, `W1`–`W8`) verified against official docs and recent upstream issues.
2. **Indeterminate write handling:** Any write error other than pre-DB validation (`ErrDefinite`) is recorded as `"indeterminate"`, extended to the end of history in Porcupine, and treated as possible (never required to survive) in `E`. Failed reads are dropped before linearizability checking.
3. **Three-state separation (`E` vs `S` vs `R`):**
   - `E` vs `S` detects lost acknowledged writes, resurrected deletes, illegal `ALL`/`kill_all_restart` acknowledgments during unavailability, vector-to-revision mismatches, and persistent replica divergence.
   - `S` vs `R` evaluates baseline/fault/post-quiesce exact brute-force cosine kNN over point-in-time `S` (parallel min-heap in Go writing `recall.csv`, with NumPy fallback) to separate ANN `approximation`, transient `index-lag`, and ghost deleted search hits from data loss.
4. **Five buckets ([docs/classification.md](docs/classification.md)):** `approximation` · `index-lag` · `documented-staleness` · `convergence-delay` · `candidate-violation` (plus `harness-error` if fault injection or post-run dumps fail; never declared a bug until reproduced and triaged per [.agents/skills/triage-finding/SKILL.md](.agents/skills/triage-finding/SKILL.md)).
5. **Checker self-test ([internal/adapter/toyrep](internal/adapter/toyrep/toyrep.go)):** `TestSelfTest` (11 subtests) proves the checker catches all 9 planted bugs (`DropAckWrite`, `ResurrectDelete`, `StaleReadQuorum`, `StaleReadOne`, `DelayConvergence5s`, `SearchIndexLag`, `IllegalAckDuringFault`, `GhostSearchHit`, `TornVector`) while reporting zero `candidate-violation`s on clean and indeterminate-heavy `toyrep` histories.

---

## Live Cluster Results (330 Runs on Fresh 10,000-Point Clusters)

Executed at `$0` on public GitHub Actions `ubuntu-latest` x86-64 runners on commit `c695af4` with `--fresh-cluster` container/volume reset per seed (`0` harness errors across all `330` runs):
- **Nightly Matrix (`320` runs — 16 experiments × 20 seeds × 10,000 points):** [Run #48425336316](https://github.com/dannyz30w/rift/actions/runs/48425336316)
- **Weekly Clock Skew (`10` runs — `W-06` × 10 seeds × 10,000 points + `epochd`):** [Run #48425342730](https://github.com/dannyz30w/rift/actions/runs/48425342730)

| ID | Target | Setup & Fault | Clean | Candidate Violations | Conv. Delay | Index Lag | Doc. Staleness | Total Indet. Writes | Mean Recall@10 (Quiesce) |
|---|---|---|---|---|---|---|---|---|---|
| `Q-01` | Qdrant `v1.20.3` | RF=3, WF=3, `wait=true`, `weak`, kill/restart | `0/20` | `20/20` (`100.0%`) | `0/20` | `0/20` | `0/20` | `7,078` | `1.0000` |
| `Q-02` | Qdrant `v1.20.3` | RF=3, WF=1, `weak`, 1v2 partition | `11/20` | `9/20` (`45.0%`) | `2/20` (`10.0%`) | `0/20` | `15/20` (`75.0%`) | `157` | `0.9999` |
| `Q-03` | Qdrant `v1.20.3` | RF=3, `ordering=strong`, kill Raft leader | `20/20` | `0/20` (`0.0%`) | `0/20` | `0/20` | `0/20` | `10,978` | `1.0000` |
| `Q-04` | Qdrant `v1.20.3` | RF=2 on 3 nodes, `medium`, shard move + kill sender | `14/20` | `6/20` (`30.0%`) | `0/20` | `0/20` | `0/20` | `11,183` | `1.0000` |
| `Q-05` | Qdrant `v1.20.3` | RF=3, WF=3, `strong`, `majority` reads, 30s pause | `14/20` | `6/20` (`30.0%`) | `0/20` | `0/20` | `0/20` | `266` | `1.0000` |
| `Q-06` | Qdrant `v1.20.3` | RF=3, WF=3, `weak`, delete-heavy + crash/restart | `0/20` | `20/20` (`100.0%`) | `0/20` | `0/20` | `0/20` | `5,754` | `1.0000` |
| `Q-07` | Qdrant `v1.20.3` | RF=3, WF=2, `medium`, simultaneous `kill_all_restart` | `19/20` | `1/20` (`5.0%`) | `0/20` | `0/20` | `0/20` | `36,442` | `1.0000` |
| `X-01` | Qdrant `v1.20.3` | Baseline (no faults, `weak`, 5s quiesce) | `17/20` | `3/20` (`15.0%`) | `0/20` | `0/20` | `0/20` | `28` | `1.0000` |
| `X-02` | Qdrant `v1.20.3` | 2% packet loss + 100 ms jitter (`pumba` + `iptables`) | `12/20` | `8/20` (`40.0%`) | `0/20` | `0/20` | `0/20` | `40` | `1.0000` |
| `W-01` | Weaviate `1.41.2` | RF=3, `QUORUM`/`QUORUM`, `DeleteOnConflict`, partition | `4/20` | `16/20` (`80.0%`) | `13/20` (`65.0%`) | `9/20` (`45.0%`) | `0/20` | `116` | `0.9447` |
| `W-02` | Weaviate `1.41.2` | RF=3, `ALL` writes, kill/restart node | `17/20` | `3/20` (`15.0%`) | `3/20` (`15.0%`) | `0/20` | `0/20` | `11,316` | `0.9441` |
| `W-03` | Weaviate `1.41.2` | RF=3, `DeleteOnConflict`, delete during partition + heal | `15/20` | `5/20` (`25.0%`) | `11/20` (`55.0%`) | `10/20` (`50.0%`) | `0/20` | `89` | `0.9452` |
| `W-04` | Weaviate `1.41.2` | RF=3, `NoAutomatedResolution`, partition + heal | `10/20` | `10/20` (`50.0%`) | `0/20` | `12/20` (`60.0%`) | `20/20` (`100.0%`) | `107` | `0.9440` |
| `W-05` | Weaviate `1.41.2` | RF=2, `REPLICA_MOVEMENT_ENABLED`, move under load | `19/20` | `1/20` (`5.0%`) | `0/20` | `0/20` | `0/20` | `45` | `0.9412` |
| `W-06` | Weaviate `1.41.2` | RF=3, `TimeBasedResolution`, +5s `epochd` vDSO skew | `8/10` | `2/10` (`20.0%`) | `0/10` | `0/10` | `2/10` (`20.0%`) | `24` | `0.9524` |
| `W-07` | Weaviate `1.41.2` | RF=3, `ALL` writes, simultaneous `kill_all_restart` | `16/20` | `4/20` (`20.0%`) | `7/20` (`35.0%`) | `0/20` | `0/20` | `48,986` | `0.9192` |
| `X-01-W` | Weaviate `1.41.2` | Baseline (no faults, `QUORUM`, 35s quiesce) | `19/20` | `1/20` (`5.0%`) | `1/20` (`5.0%`) | `0/20` | `0/20` | `30` | `0.9488` |

### Key Takeaways & Traced Findings

1. **Qdrant `ordering=weak` vs. `ordering=strong` durability (`Q-01`, `Q-03`, `Q-06`, `Q-07`):**
   - `Q-03` (`ordering=strong` under Raft leader kills; `10,978` indeterminate write rejections) remained **`20/20` clean (`0%` violations)**.
   - By contrast, `Q-01` and `Q-06` (`ordering=weak`) failed post-quiesce replica convergence in **`40/40` (`100%`)** runs even with `wait=true`.
   - *Concrete `rift trace` (`q-01-20261209-225640-s1`, key `2110`, claim `Q2`):* `qdrant-node2` is killed at `[9999ms -> 24501ms]`. Client `c7` sends `upsert(key=2110, rev=2)` to `qdrant-node1` at `[13604ms -> 13987ms]` (`err=indeterminate`). After heal and 15s quiesce, `local_samples` shows `qdrant-node1` and `qdrant-node3` at `rev=2` while restarted `qdrant-node2` remains at `rev=1`.
   - Under simultaneous 3-node crash (`Q-07`, `kill_all_restart`), `19/20` runs stayed clean with `0` illegal outage write acknowledgments; the lone violation (`q-07-...-s15`, key `7167`) came from an indeterminate write colliding at the exact `SIGKILL` boundary `[11255ms -> 27698ms]` (`c6 upsert` at `[11285ms -> 11309ms]`) that persisted on only a subset of nodes.
2. **Weaviate `QUORUM`/`QUORUM` linearizability & replica convergence (`W-01`, `W-07`, `X-01-W`):**
   - `W-01` produced `candidate-violation`s in **`16/20` (`80.0%`)** runs, plus `convergence-delay` (`65%`) and transient `index-lag` (`45%`), confirming claim `W3` (leaderless `r + w > n` quorums do not guarantee linearizability under concurrent updates + partitions).
   - *Concrete `rift trace` (`w-01-20261209-225632-s1`, key `31`, claim `W3`/`W6`):* Client `c5` upserts `rev=20` on `node2` (`[12591.40ms -> 12594.26ms]`) concurrently with `c7` upserting `rev=21` on `node1` (`[12591.84ms -> 12596.78ms]`), followed by `c5` reading `rev=21` on `node2` (`12754ms`) before `node1` is partitioned (`[13107ms -> 21815ms]`). After 35s quiesce, `final_reads` (`63277ms–66109ms`) repeatedly return `rev=21` from `node2`/`node3` while `node1` still serves stale `rev=20`, failing both Porcupine (`porcupine_key_31.html`) and post-quiesce replica convergence.
   - Under simultaneous 3-node crash (`W-07`), `0` illegal `ALL` acknowledgments occurred, but `4/20` runs failed convergence (e.g. `w-07-...-s15`, key `61` at `[15133ms -> 15158ms]`) and `Recall@10` dipped to `0.9192`.
3. **Ghost search hits under `NoAutomatedResolution` (`W-04`) & clock skew (`W-06`):**
   - All `20/20` `W-04` runs triggered `documented-staleness` (`W5`), and `10/20` surfaced zombie HNSW search hits via `findGhostSearchHits` (e.g. `w-04-...-s10`, key `846` deleted cleanly at `[21720ms]` on `node3`, absent from surviving `S`, yet still returned by HNSW search post-quiesce).
   - Injecting +5,000 ms vDSO clock skew via `epochd` (`W-06`, with `durability: true`) produced `2/10` `documented-staleness` events and `2/10` post-quiesce key divergences (`w-06-...-s2` key `33`, `w-06-...-s6` key `27`).
4. **Point-in-time `S` vs. `R` eliminates baseline false Index Lag:** After anchoring baseline and fault-phase comparisons to `buildStoredMapAtTime`, all clean baselines (`X-01`, `X-01-W`) and Qdrant runs dropped from 100% false index lag to **`0/20` (`0.0%`)** Index Lag.

---

## Commands

```bash
# Build, unit tests, and 9-bug / 11-subtest checker self-test
go build ./...
go test ./...
go test -v ./internal/checker/... -run SelfTest
python -m pytest -v analysis/

# Run an experiment (with optional fresh Compose state, hard gate, and trace triage)
go run ./cmd/rift run experiments/toyrep-clean.yaml --seed 42 --fail-on-violation --out results
go run ./cmd/rift run experiments/q-01-crash-durability.yaml --seeds 5 --fresh-cluster --out results
go run ./cmd/rift trace results/<run-id> --key 2110
python analysis/report.py results/<run-id>
python analysis/report.py --index results
python analysis/report.py --summary results

# Live 3-node Docker clusters (Linux / GitHub Actions)
docker compose -f deploy/qdrant.yml up -d
docker compose -f deploy/weaviate.yml up -d
bash deploy/verify_partition.sh
```

---

## Resume Summary

> Built RIFT, a Go harness that injects crashes, full-cluster simultaneous kills, pauses, peer-only full/asymmetric/bridge network partitions, packet loss/jitter, shard/replica moves, and x86-64 vDSO clock skew into 3-node Qdrant (`v1.20.3`) and Weaviate (`1.41.2`) clusters. Executed 330 live fresh-cluster runs (`16 × 20` Nightly + `10` Weekly `epochd` clock skew, `0` harness errors) using Porcupine, outage write-ack checks, ghost-search-hit and vector-integrity oracles, and a parallel min-heap exact-kNN oracle; verified Qdrant `ordering=strong` durability (`20/20` clean under Raft leader kills) vs. `ordering=weak` divergence (`40/40` violations in `Q-01`/`Q-06`), and traced concrete Weaviate `QUORUM`/`QUORUM` linearizability violations under partitions (`16/20` in `W-01`) with `rift trace`.
