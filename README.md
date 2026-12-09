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
  ├── Fault Scheduler       kill/restart, pause, peer-only iptables DROP, Pumba netem, shard/replica move, epochd clock skew
  └── Atomic Recorder       strictly monotonic nanosecond clock -> history.jsonl, run.json, stored_state.json, served_queries.json
        │
        ├── Adapters: qdrant (v1.20.3) | weaviate (1.41.2) | toyrep (in-process fake store)
        │
        ▼
Checker & Analysis
  ├── Porcupine per key     indeterminate writes extended to end of history (Return = max + 1000)
  ├── Three-state compare   E (history) vs S (post-quiesce strong/node dumps) vs R (200 fixed queries)
  ├── Exact-kNN Oracle      NumPy brute-force cosine top-k over S (analysis/recall.py)
  └── 5-Bucket Classifier   verdicts.json, recall.csv, latency/recall PNGs, report.html, porcupine_key_<k>.html
```

---

## Correctness Model & Five-Bucket Classification

1. **Claim-backed checks ([docs/guarantees/](docs/guarantees/)):** Every experiment cites numbered claims (`Q1`–`Q7`, `W1`–`W8`) verified against official docs and recent upstream issues.
2. **Indeterminate write handling:** Any write error other than pre-DB validation (`ErrDefinite`) is recorded as `"indeterminate"`, extended to the end of history in Porcupine, and treated as possible (never required to survive) in `E`. Failed reads are dropped before linearizability checking.
3. **Three-state separation (`E` vs `S` vs `R`):**
   - `E` vs `S` detects lost acknowledged writes, resurrected deletes, and persistent replica divergence.
   - `S` vs `R` runs exact brute-force cosine kNN in NumPy over `S` to separate ANN `approximation` and transient `index-lag` from real data loss.
4. **Five buckets ([docs/classification.md](docs/classification.md)):** `approximation` · `index-lag` · `documented-staleness` · `convergence-delay` · `candidate-violation` (never declared a bug until reproduced and triaged per [.agents/skills/triage-finding/SKILL.md](.agents/skills/triage-finding/SKILL.md)).
5. **Checker self-test ([internal/adapter/toyrep](internal/adapter/toyrep/toyrep.go)):** `TestSelfTest` proves the checker catches 6 planted bugs (`DropAckWrite`, `ResurrectDelete`, `StaleReadQuorum`, `StaleReadOne`, `DelayConvergence5s`, `SearchIndexLag`) while reporting zero `candidate-violation`s on clean and indeterminate-heavy `toyrep` histories.

---

## Live Cluster Results (290 Runs on 10,000-Point Clusters)

Executed at `$0` on public GitHub Actions `ubuntu-latest` x86-64 runners:
- **Nightly Matrix (`280` runs — 14 experiments × 20 seeds × 10,000 points):** [Run #48234730956](https://github.com/dannyz30w/rift/actions/runs/48234730956)
- **Weekly Clock Skew (`10` runs — `W-06` × 10 seeds × 10,000 points + `epochd`):** [Run #48234734916](https://github.com/dannyz30w/rift/actions/runs/48234734916)

| ID | Target | Setup & Fault | Clean | Candidate Violations | Conv. Delay | Index Lag | Doc. Staleness | Indet. Writes | Mean Recall@10 (Quiesce) |
|---|---|---|---|---|---|---|---|---|---|
| `Q-01` | Qdrant `v1.20.3` | RF=3, WF=3, `wait=true`, `weak`, kill/restart | `0/20` | `20/20` (`100.0%`) | `0/20` | `20/20` (`100.0%`) | `0/20` | `7,055` | `1.0000` |
| `Q-02` | Qdrant `v1.20.3` | RF=3, WF=1, `weak`, 1v2 partition | `13/20` | `7/20` (`35.0%`) | `5/20` (`25.0%`) | `20/20` (`100.0%`) | `12/20` (`60.0%`) | `103` | `1.0000` |
| `Q-03` | Qdrant `v1.20.3` | RF=3, `ordering=strong`, kill Raft leader | `20/20` | `0/20` (`0.0%`) | `0/20` | `1/20` (`5.0%`) | `0/20` | `9,385` | `1.0000` |
| `Q-04` | Qdrant `v1.20.3` | RF=2 on 3 nodes, `medium`, shard move + kill sender | `20/20` | `0/20` (`0.0%`) | `0/20` | `0/20` | `0/20` | `11,308` | `1.0000` |
| `Q-05` | Qdrant `v1.20.3` | RF=3, WF=3, `strong`, `majority` reads, 30s pause | `15/20` | `5/20` (`25.0%`) | `0/20` | `5/20` (`25.0%`) | `0/20` | `203` | `1.0000` |
| `Q-06` | Qdrant `v1.20.3` | RF=3, WF=3, `weak`, delete-heavy + crash/restart | `0/20` | `20/20` (`100.0%`) | `0/20` | `20/20` (`100.0%`) | `0/20` | `6,455` | `1.0000` |
| `X-01` | Qdrant `v1.20.3` | Baseline (no faults, `weak`) | `15/20` | `5/20` (`25.0%`) | `0/20` | `20/20` (`100.0%`) | `0/20` | `23` | `1.0000` |
| `X-02` | Qdrant `v1.20.3` | 2% packet loss + 100 ms jitter (`pumba` + `iptables`) | `12/20` | `8/20` (`40.0%`) | `0/20` | `15/20` (`75.0%`) | `0/20` | `106` | `1.0000` |
| `W-01` | Weaviate `1.41.2` | RF=3, `QUORUM`/`QUORUM`, `DeleteOnConflict`, partition | `6/20` | `14/20` (`70.0%`) | `16/20` (`80.0%`) | `17/20` (`85.0%`) | `0/20` | `279` | `0.9967` |
| `W-02` | Weaviate `1.41.2` | RF=3, `ALL` writes, kill/restart node | `17/20` | `3/20` (`15.0%`) | `2/20` (`10.0%`) | `20/20` (`100.0%`) | `0/20` | `10,397` | `0.9960` |
| `W-03` | Weaviate `1.41.2` | RF=3, `DeleteOnConflict`, delete during partition + heal | `18/20` | `2/20` (`10.0%`) | `16/20` (`80.0%`) | `18/20` (`90.0%`) | `0/20` | `71` | `0.9958` |
| `W-04` | Weaviate `1.41.2` | RF=3, `NoAutomatedResolution`, partition + heal | `20/20` | `0/20` (`0.0%`) | `0/20` | `20/20` (`100.0%`) | `20/20` (`100.0%`) | `95` | `0.9958` |
| `W-05` | Weaviate `1.41.2` | RF=2, `REPLICA_MOVEMENT_ENABLED`, move under load | `19/20` | `1/20` (`5.0%`) | `8/20` (`40.0%`) | `20/20` (`100.0%`) | `0/20` | `28` | `0.9967` |
| `W-06` | Weaviate `1.41.2` | RF=3, `TimeBasedResolution`, +5s `epochd` vDSO skew | `10/10` | `0/10` (`0.0%`) | `0/10` (`0.0%`) | `10/10` (`100.0%`) | `2/10` (`20.0%`) | `19` | `0.9974` |
| `X-01-W` | Weaviate `1.41.2` | Baseline (no faults, `QUORUM`, 35s quiesce) | `20/20` | `0/20` (`0.0%`) | `0/20` | `20/20` (`100.0%`) | `0/20` | `31` | `0.9970` |

### Key Takeaways

- **Serialized leader writes held up on Qdrant (`Q-03` & `Q-04`: `40/40` clean, `0%` violations):** Under `ordering=strong` with elected-leader kills (`9,385` indeterminate write rejections) and `ordering=medium` shard moves with mid-transfer sender kills (`11,308` indeterminate writes), Qdrant preserved every acknowledged write and converged cleanly. By contrast, `ordering=weak` (`Q-01`, `Q-06`, `X-01`, `X-02`) produced persistent per-replica divergence after 15s quiesce (`Q1`/`Q5`), illustrating that point writes bypass Raft when unserialized.
- **Weaviate `QUORUM`/`QUORUM` + `DeleteOnConflict` under partition (`W-01`):** Produced `candidate-violation`s in `14/20` (`70.0%`) runs — confirming the `W3` contradiction in Weaviate's docs (leaderless `r + w > n` quorums without consensus do not guarantee linearizability under concurrent hot-key writes + partitions, and `DeleteOnConflict` tombstones on lagging replicas can wipe out subsequent acknowledged re-inserts).
- **Documented deletion & clock-skew behavior (`W-04`, `W-06`):** `W-04` (`NoAutomatedResolution`) showed `100.0%` (`20/20`) `documented-staleness` with `0/20` unexpected violations. Injecting +5,000 ms vDSO wall-clock skew via `epochd` (`W-06`) produced `2/10` (`20.0%`) documented clock-skew outcome flips with `0/10` violations.
- **Index lag vs. data loss:** Transient `index-lag` cleared after quiesce across `75%–100%` of write-heavy runs while post-quiesce exact-kNN `Recall@10` stayed at `1.0000` (Qdrant) and `0.9958–0.9974` (Weaviate).

---

## Commands

```bash
# Build, unit tests, and planted-bug checker self-test
go build ./...
go test ./...
go test -v ./internal/checker/... -run SelfTest
python -m pytest -v analysis/

# Run an experiment and generate recall CSV + charts + HTML report
go run ./cmd/rift run experiments/toyrep-clean.yaml --seed 42 --out results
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

> Built RIFT, a Go harness that injects crashes, pauses, peer-only network partitions, packet loss/jitter, shard/replica moves, and x86-64 vDSO clock skew into 3-node Qdrant (`v1.20.3`) and Weaviate (`1.41.2`) clusters. Checked 15 experiments across 290 live 10k-point runs for durability and linearizability with Porcupine and an exact-kNN NumPy recall oracle; verified Qdrant serialized-leader durability (`40/40` clean under leader kills and mid-transfer shard-move crashes) and flagged `14/20` Weaviate `QUORUM`/`QUORUM` + `DeleteOnConflict` candidate linearizability violations under partitions.
