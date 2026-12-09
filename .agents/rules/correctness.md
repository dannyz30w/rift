# RIFT Correctness Rules

These rules apply to all agents working in the RIFT repository:

1. Never call a result a bug. Always label an unexplained anomaly a `"candidate-violation"` until the human signs off.
2. Every check must cite a valid claim ID from `docs/guarantees/` (`Q1`–`Q7`, `W1`–`W8`). No claim means no check.
3. A timed-out or unknown-outcome write is indeterminate. Never count it as lost. In Porcupine, assign indeterminate writes `Return = maxReturn + 1000` (end of history); drop reads with non-`ok` results.
4. Sort every anomaly into exactly one bucket from `docs/classification.md`: `approximation`, `index-lag`, `documented-staleness`, `convergence-delay`, or `candidate-violation`.
5. Every run saves its seed, database/tool versions, cluster topology, configuration, and full monotonic-timestamped operation history to `results/<run-id>/`.
6. Pin every Docker image, Go module, and Python dependency to an exact version. Never use `:latest` for Docker images or unpinned dependency ranges.
7. No Kubernetes, cloud services, or paid APIs. Everything runs locally or on free public GitHub Actions runners at `$0`.
8. Never edit `docs/guarantees/` without asking the human first.
9. Before calling a task done, run `go test ./internal/checker/... -run SelfTest` and ask `@verifier` to review.
