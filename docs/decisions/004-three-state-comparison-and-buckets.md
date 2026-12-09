# ADR 004: Three-State Comparison (`E` vs `S` vs `R`) and Five-Bucket Classifier

- **Status:** Accepted
- **Context:** Vector databases combine distributed replication with approximate nearest neighbor (ANN/HNSW) indexing. Comparing search results directly against expected write history `E` mixes ANN approximation error and async index lag with real data loss.
- **Decision:**
  1. Separate expected state `E` (from `initial_state` + `history.jsonl`), stored state `S` (post-quiesce strong/per-node dumps), and served state `R` (fixed 200-query search snapshots across baseline, fault, exact-fault, and post-quiesce phases).
  2. Compare `E` vs `S` for durability (`candidate-violation` on lost acknowledged writes or resurrected deletes when disallowed), deletion semantics (`documented-staleness` under `NoAutomatedResolution`), and convergence (`convergence-delay` vs persistent divergence).
  3. Compare `S` vs `R` using exact brute-force cosine kNN (NumPy oracle) to separate `approximation` (Recall@k) and transient `index-lag` from persistent search staleness (`candidate-violation`).
  4. Bulk background points (cold set) are tracked in `initial_state.json` rather than emitting 100k redundant history rows, keeping `history.jsonl` and Porcupine fast even at 100k-point scale.
- **Consequences:** Every anomaly maps deterministically into one of the five buckets in `docs/classification.md` with a mandatory cited claim ID.
