# RIFT — Reproducible Invariant and Fault Testing

> **Note:** Per RIFT project rules, the final README, guarantee sign-off (`docs/guarantees/`), and any upstream issues belong to you. This starter draft documents the harness architecture and verified local commands.

RIFT tests three-node **Qdrant (`v1.20.3`)** and **Weaviate (`1.41.2`)** clusters under crashes, pauses, peer-only network partitions, packet loss/jitter, shard/replica movement, and x86-64 `epochd` clock skew.

## How RIFT Checks Correctness

1. **Claim-backed checks (`docs/guarantees/`)**: Every experiment cites specific numbered claims (`Q1`–`Q7`, `W1`–`W8`) with doc links and settings.
2. **Atomic history & indeterminate writes**: Operations are recorded with an atomic monotonic clock (`history.jsonl`). Write errors other than pre-DB validation rejections are `"indeterminate"` and extended to the end of history in **Porcupine**.
3. **Three-state comparison (`E` vs `S` vs `R`)**:
   - `E` (expected from history) vs `S` (stored state after quiesce) catches lost acknowledged writes, resurrected deletes, and convergence failures.
   - `S` vs `R` (served searches across 200 fixed queries) uses an exact brute-force cosine kNN oracle in NumPy to separate ANN `approximation` and transient `index-lag` from persistent data issues.
4. **Five-bucket classification (`docs/classification.md`)**: Every anomaly lands in `approximation`, `index-lag`, `documented-staleness`, `convergence-delay`, or `candidate-violation`.
5. **Planted-bug self-test (`internal/adapter/toyrep`)**: Six planted bugs (`DropAckWrite`, `ResurrectDelete`, `StaleReadQuorum`, `StaleReadOne`, `DelayConvergence`, `SearchIndexLag`) validate the checker before touching real databases.

## Commands

```bash
# Build & unit tests
go build ./...
go test ./...
go test -v ./internal/checker/... -run SelfTest
python -m pytest -v analysis/

# Run an experiment & build HTML report
go run ./cmd/rift run experiments/toyrep-clean.yaml --seed 42 --out results
python analysis/report.py results/<run-id>
python analysis/report.py --index results

# Live 3-node Docker clusters (Linux / GitHub Actions)
docker compose -f deploy/qdrant.yml up -d
docker compose -f deploy/weaviate.yml up -d
```

## Review Checklist for You (Milestone 0 & 8)

1. Read and sign off on every numbered claim in [docs/guarantees/qdrant.md](docs/guarantees/qdrant.md) and [docs/guarantees/weaviate.md](docs/guarantees/weaviate.md).
2. Inspect `nightly.yml` and `ci.yml` results once pushed to a **public** GitHub repository (free `ubuntu-latest` runners).
3. Follow `.agents/skills/triage-finding/SKILL.md` for any `candidate-violation` before drafting an upstream issue yourself.
