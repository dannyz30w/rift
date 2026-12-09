---
name: write-experiment
description: Author and validate RIFT experiment YAML definitions in experiments/ using the canonical schema and Milestone 0 claim IDs.
---

# `write-experiment` Skill

Use this skill whenever writing or modifying an experiment YAML file in `experiments/`.

## Canonical Experiment YAML Schema

```yaml
id: Q-01
name: Qdrant crash durability at full write consistency
target: qdrant # qdrant | weaviate | toyrep
compose_file: deploy/qdrant.yml # optional for toyrep

# Hard Rule #2: Every check must cite at least one valid claim ID from docs/guarantees/
claims:
  - Q2
  - Q6
  - Q7

collection:
  name: rift_q01
  dim: 128
  distance: cosine
  replication_factor: 3
  shard_number: 1
  write_consistency_factor: 3 # Qdrant only
  deletion_strategy: DeleteOnConflict # Weaviate: DeleteOnConflict | TimeBasedResolution | NoAutomatedResolution
  async_replication: true # Weaviate only

write_opts:
  wait: true # Qdrant: wait=true
  ordering: weak # Qdrant: weak | medium | strong
  consistency: QUORUM # Weaviate: ONE | QUORUM | ALL

read_opts:
  consistency: majority # Qdrant: majority | quorum | all | 1; Weaviate: ONE | QUORUM | ALL

search_opts:
  consistency: majority
  exact: false

workload:
  points: 10000 # 10k default, scale to 100000 in Milestone 6
  dim: 128
  hot_set_size: 50
  clients: 10 # 5 to 20 clients pinned round-robin to nodes
  upsert_pct: 40
  delete_pct: 10
  get_pct: 30
  search_pct: 20
  query_count: 200 # Fixed query set for R (served)
  top_k: 10
  warmup_sec: 5
  fault_sec: 10
  quiesce_sec: 15
  exact_search_during_fault: true # Qdrant only: compare HNSW vs exact=true

faults:
  - kind: kill_restart # kill_restart | stop_start | pause | partition | netem_delay | netem_loss | move_shard | kill_leader | move_and_kill_sender | clock_skew
    at_sec: 3
    duration_sec: 5
    node_index: 0 # target node index (or -1 for seed-selected / leader)
    delay_ms: 0
    jitter_ms: 0
    loss_pct: 0
    skew_ms: 0

checks:
  porcupine: false # Enable ONLY when cited claims promise linearizable reads of latest acked write
  durability: true
  delete_durability: true
  convergence: true
  staleness_allowed: false
  resurrection_allowed: false
  recall: true

seeds: [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20]
```

## Validation Rules

1. `claims` must be non-empty and every entry must exist in `docs/guarantees/`.
2. `upsert_pct + delete_pct + get_pct + search_pct == 100`.
3. `porcupine: true` is permitted only when the configured consistency/ordering claims actually guarantee reading the latest acknowledged write (e.g., Weaviate `QUORUM`/`QUORUM` under `W3`, Qdrant `write_factor=RF` + `majority`/`quorum` under `Q2`/`Q3`).
4. Never commit unpinned images or non-deterministic fault schedules without a recorded `seed`.
