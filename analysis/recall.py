"""Exact brute-force cosine kNN oracle over S (stored_state.json).

Separates ANN approximation error (Recall@k) and transient index lag from
real data loss by comparing R (served_queries.json) against S rather than E.
"""

from __future__ import annotations

import csv
from collections import defaultdict
from pathlib import Path
from typing import Any

import numpy as np


def _build_stored_matrix(stored: dict[str, Any]) -> tuple[np.ndarray, np.ndarray, dict[int, int]]:
    """Return (ids, normalized_vectors, id_to_rev) from stored_state.json."""
    points = stored.get("strong_dump") or []
    if not points:
        merged: dict[int, dict[str, Any]] = {}
        for pts in (stored.get("node_dumps") or {}).values():
            for p in pts or []:
                pid = int(p["id"])
                if pid not in merged or int(p.get("rev", 0)) > int(merged[pid].get("rev", 0)):
                    merged[pid] = p
        points = list(merged.values())

    valid_pts = [p for p in points if p.get("vector")]
    if not valid_pts:
        return np.zeros((0,), dtype=np.int64), np.zeros((0, 0), dtype=np.float32), {}

    ids = np.array([int(p["id"]) for p in valid_pts], dtype=np.int64)
    vecs = np.array([p["vector"] for p in valid_pts], dtype=np.float32)
    norms = np.linalg.norm(vecs, axis=1, keepdims=True)
    norms[norms == 0] = 1.0
    vecs = vecs / norms

    id_to_rev = {int(p["id"]): int(p.get("rev", 0)) for p in points}
    return ids, vecs, id_to_rev


def exact_topk_cosine(
    ids: np.ndarray,
    vecs: np.ndarray,
    queries: np.ndarray,
    top_k: int,
) -> list[list[int]]:
    """Compute exact brute-force top-k IDs per query using normalized cosine similarity."""
    if len(ids) == 0 or len(queries) == 0:
        return [[] for _ in range(len(queries))]

    q_norms = np.linalg.norm(queries, axis=1, keepdims=True)
    q_norms[q_norms == 0] = 1.0
    q_normed = queries / q_norms

    # Similarity matrix shape: (num_queries, num_points)
    sims = q_normed @ vecs.T
    k = min(top_k, len(ids))

    exact_lists: list[list[int]] = []
    for row in sims:
        # Sort descending by score, tie-breaking deterministically by ascending ID.
        order = np.lexsort((ids, -row))[:k]
        exact_lists.append([int(ids[idx]) for idx in order])
    return exact_lists


def evaluate_recall(
    stored: dict[str, Any],
    served: dict[str, Any],
) -> tuple[dict[str, dict[str, Any]], list[dict[str, Any]]]:
    """Compute per-phase Recall@k, approximation misses, and index-lag hit counts.

    Returns (phase_summary, per_query_rows).
    """
    ids, vecs, id_to_rev = _build_stored_matrix(stored)
    raw_queries = served.get("queries") or []
    top_k = int(served.get("top_k") or 10)
    phases = served.get("phases") or {}

    if not raw_queries or len(ids) == 0:
        return {}, []

    queries = np.array(raw_queries, dtype=np.float32)
    exact_lists = exact_topk_cosine(ids, vecs, queries, top_k)

    phase_summary: dict[str, dict[str, Any]] = {}
    csv_rows: list[dict[str, Any]] = []

    for phase_name, snaps in phases.items():
        recalls: list[float] = []
        latencies: list[float] = []
        total_approx_misses = 0
        total_stale_hits = 0
        valid_queries = 0

        for sn in snaps or []:
            if sn.get("err_class") != "ok":
                continue
            q_idx = int(sn["query_index"])
            if q_idx < 0 or q_idx >= len(exact_lists):
                continue
            exact_set = set(exact_lists[q_idx])
            if not exact_set:
                continue

            hits = sn.get("hits") or []
            served_ids = {int(h["id"]) for h in hits}
            matched = len(exact_set & served_ids)
            missed = len(exact_set) - matched
            recall_val = matched / float(len(exact_set))

            stale_hits = 0
            for h in hits:
                hid = int(h["id"])
                hrev = int(h.get("rev") or 0)
                if hrev > 0 and hid in id_to_rev and id_to_rev[hid] > hrev:
                    stale_hits += 1

            lat_ms = float(sn.get("latency_ms") or 0.0)
            recalls.append(recall_val)
            latencies.append(lat_ms)
            total_approx_misses += missed
            total_stale_hits += stale_hits
            valid_queries += 1

            csv_rows.append({
                "phase": phase_name,
                "query_index": q_idx,
                "top_k": len(exact_set),
                "matched": matched,
                "missed": missed,
                "recall": round(recall_val, 6),
                "stale_hits": stale_hits,
                "latency_ms": round(lat_ms, 3),
            })

        mean_recall = float(np.mean(recalls)) if recalls else 1.0
        p50_recall = float(np.percentile(recalls, 50)) if recalls else 1.0
        p95_lat = float(np.percentile(latencies, 95)) if latencies else 0.0
        phase_summary[phase_name] = {
            "queries": valid_queries,
            "mean_recall": round(mean_recall, 6),
            "p50_recall": round(p50_recall, 6),
            "approximation_misses": total_approx_misses,
            "stale_hits": total_stale_hits,
            "p95_latency_ms": round(p95_lat, 3),
        }

    return phase_summary, csv_rows


def load_recall_csv(path: Path) -> dict[str, dict[str, Any]]:
    """Summarize Go-generated recall.csv so report generation avoids recomputing exact-kNN."""
    grouped: dict[str, list[dict[str, float]]] = defaultdict(list)
    with path.open("r", newline="", encoding="utf-8") as f:
        for row in csv.DictReader(f):
            phase = str(row.get("phase") or "")
            if not phase:
                continue
            recall_raw = row.get("exact_recall") if "exact_recall" in row else row.get("recall", "1.0")
            rec = float(recall_raw or 1.0)
            top_k = float(row.get("top_k") or 10)
            lat = float(row.get("latency_ms") or 0.0)
            missed = max(0, round((1.0 - rec) * top_k))
            stale = int(float(row.get("stale_hits") or 0))
            grouped[phase].append({"recall": rec, "missed": missed, "latency_ms": lat, "stale": stale})

    summary: dict[str, dict[str, Any]] = {}
    for phase_name, items in grouped.items():
        recalls = [it["recall"] for it in items]
        lats = [it["latency_ms"] for it in items]
        summary[phase_name] = {
            "queries": len(items),
            "mean_recall": round(float(np.mean(recalls)) if recalls else 1.0, 6),
            "p50_recall": round(float(np.percentile(recalls, 50)) if recalls else 1.0, 6),
            "approximation_misses": int(sum(it["missed"] for it in items)),
            "stale_hits": int(sum(it["stale"] for it in items)),
            "p95_latency_ms": round(float(np.percentile(lats, 95)) if lats else 0.0, 3),
        }
    return summary


def write_recall_csv(path: Path, rows: list[dict[str, Any]]) -> None:
    fieldnames = [
        "phase",
        "query_index",
        "top_k",
        "matched",
        "missed",
        "recall",
        "stale_hits",
        "latency_ms",
    ]
    with path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)
