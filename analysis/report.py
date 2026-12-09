"""RIFT Python analysis & HTML report generator.

Usage:
  python analysis/report.py results/<run-id>
  python analysis/report.py --index results/
  python analysis/report.py --summary results/
"""

from __future__ import annotations

import argparse
import json
import sys
from collections import defaultdict
from pathlib import Path
from typing import Any

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
from jinja2 import Environment, FileSystemLoader

_ANALYSIS_DIR = Path(__file__).resolve().parent
if str(_ANALYSIS_DIR) not in sys.path:
    sys.path.insert(0, str(_ANALYSIS_DIR))

from recall import evaluate_recall, load_recall_csv, write_recall_csv


TEMPLATES_DIR = Path(__file__).resolve().parent / "templates"


def _load_json(path: Path) -> dict[str, Any]:
    with path.open("r", encoding="utf-8") as f:
        return json.load(f)


def _load_history(path: Path) -> list[dict[str, Any]]:
    ops: list[dict[str, Any]] = []
    if not path.exists():
        return ops
    with path.open("r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if line:
                ops.append(json.loads(line))
    return ops


def compute_latency_stats(ops: list[dict[str, Any]]) -> dict[str, dict[str, Any]]:
    by_kind: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for op in ops:
        by_kind[str(op.get("kind", "unknown"))].append(op)

    stats: dict[str, dict[str, Any]] = {}
    for kind, items in sorted(by_kind.items()):
        durs_ms = [
            max(0.0, (int(it["return"]) - int(it["call"])) / 1e6)
            for it in items
            if "call" in it and "return" in it
        ]
        arr = np.array(durs_ms, dtype=np.float64) if durs_ms else np.array([0.0])
        stats[kind] = {
            "count": len(items),
            "ok": sum(1 for it in items if it.get("err_class") == "ok"),
            "indeterminate": sum(1 for it in items if it.get("err_class") == "indeterminate"),
            "definite": sum(1 for it in items if it.get("err_class") == "definite"),
            "p50_ms": round(float(np.percentile(arr, 50)), 3),
            "p95_ms": round(float(np.percentile(arr, 95)), 3),
            "p99_ms": round(float(np.percentile(arr, 99)), 3),
        }
    return stats


def _render_charts(
    charts_dir: Path,
    latency_stats: dict[str, dict[str, Any]],
    recall_summary: dict[str, dict[str, Any]],
    ops: list[dict[str, Any]],
    fault_schedule: list[dict[str, Any]],
    convergence_probes: list[dict[str, Any]],
) -> None:
    charts_dir.mkdir(parents=True, exist_ok=True)

    # Latency chart
    fig, ax = plt.subplots(figsize=(6.4, 3.6))
    kinds = list(latency_stats.keys()) or ["none"]
    p50s = [latency_stats[k]["p50_ms"] for k in latency_stats] or [0.0]
    p95s = [latency_stats[k]["p95_ms"] for k in latency_stats] or [0.0]
    x = np.arange(len(kinds))
    w = 0.35
    ax.bar(x - w / 2, p50s, width=w, label="p50 (ms)", color="#38bdf8")
    ax.bar(x + w / 2, p95s, width=w, label="p95 (ms)", color="#f59e0b")
    ax.set_xticks(x)
    ax.set_xticklabels(kinds)
    ax.set_ylabel("Latency (ms)")
    ax.set_title("Operation Latency from History")
    ax.legend()
    fig.tight_layout()
    fig.savefig(charts_dir / "latency.png", dpi=120)
    plt.close(fig)

    # Recall chart
    fig, ax = plt.subplots(figsize=(6.4, 3.6))
    phases = list(recall_summary.keys()) or ["none"]
    vals = [recall_summary[p]["mean_recall"] for p in recall_summary] or [1.0]
    ax.bar(phases, vals, color="#22c55e")
    ax.set_ylim(0.0, 1.05)
    ax.set_ylabel("Mean Recall@k")
    ax.set_title("Exact-kNN Recall Across Phases")
    fig.tight_layout()
    fig.savefig(charts_dir / "recall.png", dpi=120)
    plt.close(fig)

    # Shared-MonotonicClock Fault-Shaded Timeline chart
    fig, ax = plt.subplots(figsize=(10.5, 3.6))
    if ops:
        t_ok: list[float] = []
        lat_ok: list[float] = []
        t_err: list[float] = []
        lat_err: list[float] = []
        for op in ops:
            if op.get("phase") == "preload":
                continue
            call_ns = float(op.get("call") or 0.0)
            ret_ns = float(op.get("return") or call_ns)
            t_s = call_ns / 1e9
            lat_ms = max(0.0, (ret_ns - call_ns) / 1e6)
            if op.get("err_class") == "ok":
                t_ok.append(t_s)
                lat_ok.append(lat_ms)
            else:
                t_err.append(t_s)
                lat_err.append(lat_ms)
        if t_ok:
            ax.scatter(t_ok, lat_ok, s=6, alpha=0.55, color="#38bdf8", label="ok op latency (ms)")
        if t_err:
            ax.scatter(t_err, lat_err, s=16, alpha=0.85, color="#ef4444", marker="x", label="error/indeterminate op")

    # Overlay fault windows if they share the MonotonicClock base (seconds scale comparable to ops).
    max_op_ns = max((float(op.get("return") or 0.0) for op in ops), default=0.0)
    for idx, f in enumerate(fault_schedule or []):
        s_ns = float(f.get("start_nano") or 0.0)
        e_ns = float(f.get("end_nano") or 0.0)
        if e_ns > s_ns and s_ns >= 0 and (max_op_ns == 0 or s_ns <= max_op_ns * 2.0):
            ax.axvspan(s_ns / 1e9, e_ns / 1e9, color="#f59e0b", alpha=0.22,
                       label="fault window" if idx == 0 else None)

    for idx, p in enumerate(convergence_probes or []):
        ts_ns = float(p.get("timestamp_nano") or 0.0)
        if ts_ns > 0 and not p.get("agreed", True):
            ax.axvline(ts_ns / 1e9, color="#a855f7", linestyle="--", linewidth=0.9, alpha=0.7,
                       label="replica disagreement probe" if idx == 0 else None)

    ax.set_xlabel("Monotonic Time (s)")
    ax.set_ylabel("Latency (ms)")
    ax.set_title("Operation Latency, Errors & Fault Schedule Timeline")
    ax.legend(loc="upper right", fontsize=8)
    fig.tight_layout()
    fig.savefig(charts_dir / "timeline.png", dpi=120)
    plt.close(fig)


def generate_run_report(run_dir: Path) -> Path:
    meta = _load_json(run_dir / "run.json")
    verdicts = _load_json(run_dir / "verdicts.json")
    served = _load_json(run_dir / "served_queries.json")
    ops = _load_history(run_dir / "history.jsonl")

    recall_csv = run_dir / "recall.csv"
    stored_probes: list[dict[str, Any]] = []
    if recall_csv.exists():
        recall_summary = load_recall_csv(recall_csv)
        stored_path = run_dir / "stored_state.json"
        if stored_path.exists():
            stored = _load_json(stored_path)
            stored_probes = stored.get("convergence_probes") or []
    else:
        stored = _load_json(run_dir / "stored_state.json")
        stored_probes = stored.get("convergence_probes") or []
        recall_summary, csv_rows = evaluate_recall(stored, served)
        write_recall_csv(recall_csv, csv_rows)

    latency_stats = compute_latency_stats(ops)
    _render_charts(
        run_dir / "charts",
        latency_stats,
        recall_summary,
        ops,
        meta.get("fault_schedule") or [],
        stored_probes,
    )

    porcupine_files = sorted(p.name for p in run_dir.glob("porcupine_key_*.html"))

    env = Environment(loader=FileSystemLoader(str(TEMPLATES_DIR)), autoescape=True)
    tmpl = env.get_template("report.html.j2")
    html = tmpl.render(
        meta=meta,
        verdicts=verdicts,
        recall_summary=recall_summary,
        latency_stats=latency_stats,
        porcupine_files=porcupine_files,
        top_k=served.get("top_k", 10),
    )
    out_path = run_dir / "report.html"
    out_path.write_text(html, encoding="utf-8")
    return out_path


def generate_index(results_dir: Path) -> Path:
    runs: list[dict[str, Any]] = []
    for sub in sorted(results_dir.iterdir()):
        if not sub.is_dir():
            continue
        run_json = sub / "run.json"
        verdicts_json = sub / "verdicts.json"
        if not run_json.exists() or not verdicts_json.exists():
            continue
        meta = _load_json(run_json)
        verdicts = _load_json(verdicts_json)
        runs.append({
            "run_id": sub.name,
            "experiment_id": meta.get("experiment_id", ""),
            "target": meta.get("target", ""),
            "db_version": meta.get("db_version", ""),
            "seed": meta.get("seed", 0),
            "status": verdicts.get("status", "unknown"),
            "candidate_violation_count": verdicts.get("candidate_violation_count", 0),
            "recall_quiesce": verdicts.get("metrics", {}).get("exact_recall_quiesce", 1.0),
        })

    summary = summarize_experiments(results_dir)
    env = Environment(loader=FileSystemLoader(str(TEMPLATES_DIR)), autoescape=True)
    tmpl = env.get_template("index.html.j2")
    html = tmpl.render(runs=runs, summary=summary)
    out = results_dir / "index.html"
    out.write_text(html, encoding="utf-8")
    return out


def summarize_experiments(results_dir: Path) -> dict[str, dict[str, Any]]:
    grouped: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for sub in sorted(results_dir.iterdir()):
        if not sub.is_dir():
            continue
        vpath = sub / "verdicts.json"
        if not vpath.exists():
            continue
        v = _load_json(vpath)
        grouped[str(v.get("experiment_id", "unknown"))].append(v)

    summary: dict[str, dict[str, Any]] = {}
    for exp_id, items in sorted(grouped.items()):
        n = len(items)
        viol_runs = sum(1 for it in items if int(it.get("candidate_violation_count", 0)) > 0)
        conv_delays = sum(1 for it in items if it.get("buckets", {}).get("convergence-delay", {}).get("count", 0) > 0)
        index_lags = sum(1 for it in items if it.get("buckets", {}).get("index-lag", {}).get("count", 0) > 0)
        staleness = sum(1 for it in items if it.get("buckets", {}).get("documented-staleness", {}).get("count", 0) > 0)
        recalls = [float(it.get("metrics", {}).get("exact_recall_quiesce", 1.0)) for it in items]
        conv_ms = [int(it.get("metrics", {}).get("convergence_time_ms", 0)) for it in items if int(it.get("metrics", {}).get("convergence_time_ms", 0)) > 0]
        summary[exp_id] = {
            "runs": n,
            "candidate_violation_runs": f"{viol_runs}/{n} ({(100.0 * viol_runs / n):.1f}%)",
            "convergence_delay_runs": f"{conv_delays}/{n} ({(100.0 * conv_delays / n):.1f}%)",
            "index_lag_runs": f"{index_lags}/{n} ({(100.0 * index_lags / n):.1f}%)",
            "documented_staleness_runs": f"{staleness}/{n} ({(100.0 * staleness / n):.1f}%)",
            "min_recall": round(float(np.min(recalls)) if recalls else 1.0, 4),
            "median_recall": round(float(np.median(recalls)) if recalls else 1.0, 4),
            "max_recall": round(float(np.max(recalls)) if recalls else 1.0, 4),
            "convergence_p50_ms": round(float(np.median(conv_ms)) if conv_ms else 0.0, 1),
            "convergence_max_ms": int(np.max(conv_ms)) if conv_ms else 0,
        }
    return summary


def main() -> None:
    parser = argparse.ArgumentParser(description="Generate RIFT recall CSV, charts, and HTML report.")
    parser.add_argument("target", help="Path to results/<run-id> (or results/ when using --index / --summary)")
    parser.add_argument("--index", action="store_true", help="Build top-level index.html linking all runs")
    parser.add_argument("--summary", action="store_true", help="Print multi-seed rates with counts across runs")
    args = parser.parse_args()

    target = Path(args.target)
    if args.index:
        out = generate_index(target)
        print(f"Generated index: {out}")
        return
    if args.summary:
        s = summarize_experiments(target)
        print(json.dumps(s, indent=2))
        return

    out = generate_run_report(target)
    print(f"Generated report: {out}")


if __name__ == "__main__":
    main()
