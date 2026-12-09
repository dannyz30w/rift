---
name: triage-finding
description: Investigate and verify a candidate violation from results/<run-id>/ before the human decides whether to file an upstream issue.
---

# `triage-finding` Skill

Follow this exact procedure whenever a run outputs a `candidate-violation` in `results/<run-id>/verdicts.json`.
Remember Hard Rule #1: never call a result a bug; it remains a `"candidate-violation"` until the human signs off.

## When Something Gets Flagged (5-Step Triage)

1. **Reproduce across seeds**:
   - Re-run the exact same experiment with the **same seed 10 times** and with **10 new seeds** (20 total runs).
   - Report the exact reproduction rate with counts (e.g., `7/10 same-seed`, `4/10 new-seeds`).
2. **Minimize and inspect the failure**:
   - Extract the smallest history slice from `history.jsonl` that still fails the check.
   - Attach or open the failing key's `porcupine_key_<k>.html` visualization (and `report.html` / `verdicts.json`).
   - Confirm that indeterminate writes were treated as unknown and that the anomaly is not `approximation`, `index-lag`, `documented-staleness`, or `convergence-delay`.
3. **Argue both sides against the cited claim**:
   - Quote the exact claim ID and doc link from `docs/guarantees/`.
   - Argue why the trace violates the documented promise.
   - Argue why it might instead be documented behavior, a client/test setup issue, or a known caveat.
4. **Search upstream GitHub issues for duplicates**:
   - Search `qdrant/qdrant` or `weaviate/weaviate` issues (open and closed) for matching symptoms, error messages, or affected subsystems.
5. **Write a standalone minimal reproduction**:
   - Create a self-contained repro consisting of **one Docker Compose file** and **one standalone script** (no RIFT harness dependencies) that triggers the candidate violation on the latest pinned release.
   - **Do NOT draft or file the upstream GitHub issue.** The human writes and submits every upstream issue.

## Promotion Gates (Section 17)

A candidate violation becomes an upstream issue only after **all** of these hold:
1. It reproduces reliably across many seeds.
2. It breaks a specific, linkable claim in `docs/guarantees/`.
3. It still reproduces on the latest upstream release.
4. No existing open or closed upstream issue already covers it.
5. The standalone 1-Compose + 1-script repro triggers it cleanly.

If maintainers respond that the behavior is documented, update the relevant `docs/guarantees/*.md` file (with human approval) and update the report — that outcome still counts as a verified result.
