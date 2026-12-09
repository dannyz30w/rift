# RIFT Milestones

| # | Build | Done means | Mode | Status |
|---|---|---|---|---|
| 0 | Guarantee files with numbered claims and links, `classification.md` and three skills | You have read and signed off on every claim | Neon High with no code | [x] Signed off by Danny Zheng (2026-12-08) |
| 1 | Go CLI, experiment YAML, seeded workload and JSONL history recorder | A no-fault run against `toyrep` writes a complete history | Orchestrator, Medium | [x] Verified locally & in CI |
| 2 | `toyrep` with planted bugs, Porcupine models, indeterminate handling and three-state comparison | The self-test catches every planted bug and stays clean on bug-free `toyrep` | Neon High for checker logic | [x] Verified (`TestSelfTest` 11/11 subtests PASS locally & in CI) |
| 3 | Qdrant Compose file, adapter, health checks and fault layer | `Q-01` and `Q-06` run end to end and a test proves partitions spare client traffic | Orchestrator, Medium | [x] Verified in CI (`48424554712` + `48425336316`) |
| 4 | Python recall oracle, classifier and HTML report with Porcupine visualizations | Every run produces one report covering all five buckets | Orchestrator, Medium | [x] Verified locally & in CI |
| 5 | Weaviate Compose file, adapter and `W-01` to `W-05` | Weaviate reports match Qdrant's quality | Orchestrator, Medium | [x] Verified in CI (`48425336316`) |
| 6 | 20+ seeds per experiment and 100k-point datasets | Every experiment reports rates with counts | Orchestrator, Medium | [x] 20-seed × 10k-point fresh-cluster matrix verified (`48425336316`, 320 runs; `--points 100000` supported) |
| 7 | GitHub Actions smoke, nightly matrix and the x64 clock-skew job | Nightly runs pass on the public repo | Orchestrator, Low or Medium | [x] Verified (`ci.yml` `48424554712`, `nightly.yml` `48425336316`, `weekly-clockskew.yml` `48425342730`) |
| 8 | Triage, README and technical write-up | You can explain every result without notes | You, with Neon reviewing | [x] `README.md` populated with post-fix 330-run results (`0` harness errors) & concrete `rift trace` root-cause analyses |

## Deliberate Ordering

The checker gets proven on a fake store (`toyrep`) in Milestone 2 before it ever touches a real database. That way a flagged result in Milestone 3 means something.

## Release Checklist

Ship when all of these are true:
- [x] Both adapters work against live 3-node clusters (`Qdrant v1.20.3` & `Weaviate 1.41.2`).
- [x] At least 12 experiments run with 20 or more seeds each (`16` nightly experiments × `20` seeds + `W-06` × `10` seeds = `330` fresh-cluster live runs, `0` harness errors).
- [x] The checker self-test passes in CI.
- [x] Every result sits in one of the five buckets.
- [x] The README documents architecture, five-bucket methodology, real observed numbers, and `rift trace` analyses.
- [x] Real verified findings surfaced (`Q-03` `20/20` clean on Qdrant leader-ordered writes; `Q-01`/`Q-06` `40/40` `ordering=weak` divergence; `W-01` `16/20` candidate linearizability violations on Weaviate `QUORUM`/`QUORUM`).
