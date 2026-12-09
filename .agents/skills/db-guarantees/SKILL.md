---
name: db-guarantees
description: Turn official database documentation paragraphs into numbered, verifiable RIFT claims in docs/guarantees/ and deduplicate against upstream GitHub issues.
---

# `db-guarantees` Skill

Use this skill when creating or updating guarantee specs (`docs/guarantees/qdrant.md`, `docs/guarantees/weaviate.md`).
Remember Hard Rule #8: never edit `docs/guarantees/` without asking the human first.

## Turning a Documentation Paragraph into a Numbered Claim

1. Read the official documentation for the exact pinned database version (`Qdrant v1.20.3`, `Weaviate 1.41.2`).
2. Assign a sequential claim ID (`Q1`, `Q2`, ... or `W1`, `W2`, ...) and record its seed cross-reference if applicable (e.g., `Q-a`, `W-c`).
3. Include **all four mandatory fields** for every claim:
   - **Setting**: Exact collection, server, or request parameters the behavior depends on (e.g., `replication_factor=3`, `write_consistency_factor=3`, `wait=true`, `consistency_level=QUORUM`).
   - **Doc link**: Direct URL to the official documentation section or changelog entry.
   - **Label**: Exactly one of:
     - `promise` — explicit guarantee under the stated settings
     - `default` — out-of-the-box behavior when settings are omitted
     - `warning` — documented limitation, non-guarantee, or hazard
   - **Testability**: How RIFT tests the claim (referencing experiment IDs and check types), or `"untestable"` with a concrete technical reason.
4. **Flag contradictions**: Explicitly record pairs of claims (or two sentences on the same documentation page) that appear to contradict or qualify each other.
5. **Deduplicate against GitHub issues**: Search the upstream repo's GitHub issues from the last 12 months for consistency, data loss, replication, shard/replica movement, and conflict resolution bugs, and list them with issue number, state, date, and link.
6. **Human sign-off**: Mark the document `Status: Draft — awaiting human sign-off` until the human reviews and approves every claim.
