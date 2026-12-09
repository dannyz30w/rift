# RIFT agent rules

## Project
RIFT tests Qdrant and Weaviate clusters for correctness under faults.
The Go harness lives in /cmd and /internal. Python analysis lives in
/analysis.

## Commands
- Build: go build ./...
- Unit tests: go test ./...
- Checker self-test: go test ./internal/checker/... -run SelfTest
- Qdrant cluster: docker compose -f deploy/qdrant.yml up -d
- Weaviate cluster: docker compose -f deploy/weaviate.yml up -d
- Run experiment: go run ./cmd/rift run experiments/<name>.yaml
- Report: python analysis/report.py results/<run-id>

## Hard rules
1. Never call a result a bug. Say "candidate violation" until the human signs
off.
2. Every check must cite a claim ID from docs/guarantees/. No claim means no
check.
3. A timed-out or unknown-outcome write is indeterminate. Never count it as
lost.
4. Sort every anomaly into one bucket from docs/classification.md.
5. Every run saves its seed, versions, topology and full history to results/.
6. Pin every Docker image and Go module to an exact version.
7. No Kubernetes, cloud services or paid APIs. The project must cost $0.
8. Never edit docs/guarantees/ without asking the human first.
9. Before calling a task done, run the checker self-test and ask @verifier.

## Done means
The code builds and all tests pass.
The checker self-test passes.
@verifier replies PASS and docs/decisions/ has a note for each design choice.

## Mistakes log
Add one line here each time an agent repeats a mistake.
