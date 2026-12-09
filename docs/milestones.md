# RIFT Milestones

| # | Build | Done means | Mode | Status |
|---|---|---|---|---|
| 0 | Guarantee files with numbered claims and links, `classification.md` and three skills | You have read and signed off on every claim | Neon High with no code | [x] Drafted (awaiting human sign-off on `docs/guarantees/`) |
| 1 | Go CLI, experiment YAML, seeded workload and JSONL history recorder | A no-fault run against `toyrep` writes a complete history | Orchestrator, Medium | [x] Verified locally (`toyrep-clean.yaml`) |
| 2 | `toyrep` with planted bugs, Porcupine models, indeterminate handling and three-state comparison | The self-test catches every planted bug and stays clean on bug-free `toyrep` | Neon High for checker logic | [x] Verified locally (`TestSelfTest` 8/8 PASS) |
| 3 | Qdrant Compose file, adapter, health checks and fault layer | `Q-01` and `Q-06` run end to end and a test proves partitions spare client traffic | Orchestrator, Medium | [ ] Adapter & fault unit tests pass; live Docker pending CI push |
| 4 | Python recall oracle, classifier and HTML report with Porcupine visualizations | Every run produces one report covering all five buckets | Orchestrator, Medium | [x] Verified locally (`pytest` + `report.py`) |
| 5 | Weaviate Compose file, adapter and `W-01` to `W-05` | Weaviate reports match Qdrant's quality | Orchestrator, Medium | [ ] Adapter unit tests pass; live Docker pending CI push |
| 6 | 20+ seeds per experiment and 100k-point datasets | Every experiment reports rates with counts | Orchestrator, Medium | [ ] Experiment configs & `--seeds`/`--points` ready; pending CI nightly |
| 7 | GitHub Actions smoke, nightly matrix and the x64 clock-skew job | Nightly runs pass on the public repo | Orchestrator, Low or Medium | [ ] Workflows configured; pending `gh auth login` & public repo push |
| 8 | Triage, README and technical write-up | You can explain every result without notes | You, with Neon reviewing | [ ] Human-owned |

## Deliberate Ordering

The checker gets proven on a fake store (`toyrep`) in Milestone 2 before it ever touches a real database. That way a flagged result in Milestone 3 means something.

## Release Checklist

Ship when all of these are true:
- [ ] Both adapters work against live 3-node clusters (verified on CI push).
- [ ] At least 12 experiments run with 20 or more seeds each.
- [x] The checker self-test passes locally and is configured in CI on every push.
- [x] Every result sits in one of the five buckets.
- [ ] The README and a technical write-up are in your own words.
- [ ] At least one result is interesting enough to explain, whether a confirmed issue or a guarantee that held up under every fault.
