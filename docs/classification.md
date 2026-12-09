# Anomaly Classification Specification

Every anomaly observed during a RIFT run MUST be sorted into exactly one of the five buckets below (Hard Rule #4). Only `candidate-violation` ever becomes a potential finding, and even then only after reruns and human review.

## The Five Buckets

| Bucket | Meaning | Finding? |
|---|---|---|
| `approximation` | Search missed a true neighbor that exists in `S` at its latest revision | No. Report it as recall. |
| `index-lag` | `S` has a newer revision but search returns an older one, and it clears after quiesce | No. Report the lag time. |
| `documented-staleness` | A cited claim allows it, like stale reads at `ONE` or resurrection under `NoAutomatedResolution` | No. Report the frequency. |
| `convergence-delay` | Replicas disagree during faults and agree after quiesce | No. Report the time to converge. |
| `candidate-violation` | Breaks a cited claim and survives quiesce and reruns | Yes, after your review |

## Three-State Comparison (`E` vs `S` vs `R`)

After all faults heal, RIFT waits through a quiesce period longer than any background sync interval, then compares three states:

- **`E` (Expected)**: Built from `history.jsonl` (plus initial dataset state). Acknowledged writes are certain; indeterminate writes (timeouts, connection drops, mid-flight errors) are possible and may validly either take effect or not.
- **`S` (Stored)**: Dumped from cluster nodes after quiesce using the strongest read the API offers, plus per-node inspection where available.
- **`R` (Served)**: Search results for the fixed set of 200 queries captured at baseline, during faults (including Qdrant `exact=true`), and after quiesce.

### Classification Rules

1. **Comparing `E` with `S` (Durability & Convergence)**:
   - **Lost acknowledged write**: An acknowledged `upsert` in `E` (not superseded by a subsequent or indeterminate write/delete) is absent or replaced by a strictly older revision in final `S` -> `candidate-violation` (must cite `Q2`, `Q4`, `W2`, or `W8`).
   - **Resurrected delete**: A definitive acknowledged `delete` in `E` (not superseded by a subsequent or indeterminate upsert) reappears in final `S`:
     - Under `DeleteOnConflict` or Qdrant durability claims (`W5`, `Q2`) -> `candidate-violation`.
     - Under `NoAutomatedResolution` (`W5`) -> `documented-staleness` (report resurrection rate).
     - Under `TimeBasedResolution` with injected clock skew (`W5` / `W-06`) -> `documented-staleness` (measure how skew flips delete-vs-recreate outcomes).
   - **Replica divergence**:
     - Replicas disagree during/right after faults, then converge before quiesce ends -> `convergence-delay` (report `convergence_time_ms`; cite `Q1`, `W6`).
     - Replicas still disagree after quiesce -> `candidate-violation` (cite `Q1`, `W6`).

2. **Comparing `S` with `R` (Search & Recall)**:
   - **Stale search revision that clears after quiesce**: Search returns a strictly older revision than stored in `S` during the write/fault window, and catches up after quiesce -> `index-lag` (report lag count and clearing time; cite `Q6`, `W4`).
   - **Stale search revision that persists after quiesce**: Search still returns an older revision than `S` after quiesce -> `candidate-violation` (cite `Q6`, `W4`).
   - **Missed exact neighbor at latest revision**: True nearest neighbor exists in `S` at its latest revision, but HNSW/ANN top-k omits it -> `approximation` (report Recall@k via exact brute-force kNN in NumPy).

3. **Per-Key Linearizability (Porcupine)**:
   - Enabled **only** when the cited claims promise reads of the latest acknowledged write (e.g., Weaviate `QUORUM`/`QUORUM` under `W3`, Qdrant `write_consistency_factor=RF` with `consistency=majority|quorum` under `Q2`/`Q3`).
   - Indeterminate writes receive `Return = maxReturn + 1000`; failed reads are dropped.
   - If Porcupine fails and `staleness_allowed == false` -> `candidate-violation` + generate `porcupine_key_<k>.html`.
   - If Porcupine detects stale reads while `staleness_allowed == true` (e.g., `ONE` reads under `W7` or weak Qdrant reads under `Q1`) -> `documented-staleness` (report count and rate).
