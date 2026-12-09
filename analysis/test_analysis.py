import csv
import json
import sys
from pathlib import Path

import numpy as np

_ANALYSIS_DIR = Path(__file__).resolve().parent
if str(_ANALYSIS_DIR) not in sys.path:
    sys.path.insert(0, str(_ANALYSIS_DIR))

from recall import evaluate_recall, exact_topk_cosine
from report import generate_index, generate_run_report, summarize_experiments


def test_exact_topk_cosine_and_approximation_vs_index_lag(tmp_path: Path) -> None:
    stored = {
        "strong_dump": [
            {"id": 1, "rev": 2, "vector": [1.0, 0.0, 0.0]},
            {"id": 2, "rev": 1, "vector": [0.9, 0.1, 0.0]},
            {"id": 3, "rev": 1, "vector": [0.0, 1.0, 0.0]},
        ]
    }
    queries = [[1.0, 0.0, 0.0]]
    served = {
        "top_k": 2,
        "queries": queries,
        "phases": {
            # Fault phase returns id=1 at older rev=1 (index lag) and misses id=2 (approximation miss)
            "fault": [
                {"query_index": 0, "err_class": "ok", "latency_ms": 2.5, "hits": [{"id": 1, "rev": 1, "score": 0.99}, {"id": 3, "rev": 1, "score": 0.0}]}
            ],
            # Post-quiesce returns exact top-2 at latest rev=2
            "post_quiesce": [
                {"query_index": 0, "err_class": "ok", "latency_ms": 1.5, "hits": [{"id": 1, "rev": 2, "score": 1.0}, {"id": 2, "rev": 1, "score": 0.99}]}
            ],
        },
    }

    summary, rows = evaluate_recall(stored, served)
    assert summary["fault"]["mean_recall"] == 0.5
    assert summary["fault"]["approximation_misses"] == 1
    assert summary["fault"]["stale_hits"] == 1
    assert summary["post_quiesce"]["mean_recall"] == 1.0
    assert summary["post_quiesce"]["stale_hits"] == 0
    assert len(rows) == 2

    ids = np.array([1, 2, 3], dtype=np.int64)
    vecs = np.array([[1, 0, 0], [0.9, 0.1, 0], [0, 1, 0]], dtype=np.float32)
    vecs /= np.linalg.norm(vecs, axis=1, keepdims=True)
    exact = exact_topk_cosine(ids, vecs, np.array(queries, dtype=np.float32), 2)
    assert exact == [[1, 2]]


def test_generate_run_report_and_index_and_summary(tmp_path: Path) -> None:
    run_dir = tmp_path / "w01-run1"
    run_dir.mkdir(parents=True)

    (run_dir / "run.json").write_text(json.dumps({
        "run_id": "w01-run1",
        "experiment_id": "W-01",
        "name": "Weaviate QUORUM partition",
        "target": "weaviate",
        "seed": 7,
        "db_version": "1.41.2",
        "harness_version": "rift-0.1.0",
        "started_at": "2026-12-08T00:00:00Z",
        "finished_at": "2026-12-08T00:01:00Z",
        "claims": ["W1", "W2", "W3"],
        "fault_schedule": [{"kind": "partition", "target": "node1", "start_nano": 100, "end_nano": 500}],
    }), encoding="utf-8")

    (run_dir / "verdicts.json").write_text(json.dumps({
        "run_id": "w01-run1",
        "experiment_id": "W-01",
        "target": "weaviate",
        "seed": 7,
        "claims": ["W1", "W2", "W3"],
        "status": "clean",
        "candidate_violation_count": 0,
        "buckets": {
            "approximation": {"count": 0},
            "index-lag": {"count": 0},
            "documented-staleness": {"count": 0},
            "convergence-delay": {"count": 0},
            "candidate-violation": {"count": 0},
        },
        "anomalies": [],
        "metrics": {
            "total_ops": 2,
            "indeterminate_writes": 1,
            "convergence_time_ms": 120,
            "exact_recall_quiesce": 1.0,
        },
    }), encoding="utf-8")

    (run_dir / "stored_state.json").write_text(json.dumps({
        "strong_dump": [{"id": 1, "rev": 1, "vector": [1.0, 0.0]}]
    }), encoding="utf-8")
    (run_dir / "served_queries.json").write_text(json.dumps({
        "top_k": 1,
        "queries": [[1.0, 0.0]],
        "phases": {
            "post_quiesce": [{"query_index": 0, "err_class": "ok", "latency_ms": 1.2, "hits": [{"id": 1, "rev": 1, "score": 1.0}]}]
        },
    }), encoding="utf-8")
    (run_dir / "history.jsonl").write_text(
        json.dumps({"kind": "upsert", "call": 1000, "return": 2000000, "err_class": "ok"}) + "\n" +
        json.dumps({"kind": "get", "call": 3000000, "return": 4500000, "err_class": "ok"}) + "\n",
        encoding="utf-8",
    )
    (run_dir / "porcupine_key_1.html").write_text("<html></html>", encoding="utf-8")

    report_path = generate_run_report(run_dir)
    assert report_path.exists()
    html = report_path.read_text(encoding="utf-8")
    for bucket in ["approximation", "index-lag", "documented-staleness", "convergence-delay", "candidate-violation"]:
        assert bucket in html
    assert "porcupine_key_1.html" in html
    assert (run_dir / "charts" / "latency.png").exists()
    assert (run_dir / "charts" / "recall.png").exists()
    assert (run_dir / "charts" / "timeline.png").exists()
    assert (run_dir / "recall.csv").exists()

    with (run_dir / "recall.csv").open("r", encoding="utf-8") as f:
        rows = list(csv.DictReader(f))
    assert len(rows) == 1

    idx_path = generate_index(tmp_path)
    assert idx_path.exists()
    idx_html = idx_path.read_text(encoding="utf-8")
    assert "w01-run1/report.html" in idx_html
    assert "Multi-Seed Experiment Summary" in idx_html

    summ = summarize_experiments(tmp_path)
    assert summ["W-01"]["runs"] == 1
    assert summ["W-01"]["candidate_violation_runs"] == "0/1 (0.0%)"
    assert summ["W-01"]["median_recall"] == 1.0


def test_generate_run_report_reuses_go_recall_csv(tmp_path: Path) -> None:
    run_dir = tmp_path / "go-csv-run"
    run_dir.mkdir(parents=True)
    (run_dir / "run.json").write_text(json.dumps({
        "run_id": "go-csv-run",
        "experiment_id": "Q-01",
        "name": "Qdrant Crash",
        "target": "qdrant",
        "seed": 1,
        "db_version": "1.20.3",
        "harness_version": "rift-0.1.0",
        "started_at": "2026-12-09T00:00:00Z",
        "finished_at": "2026-12-09T00:01:00Z",
        "claims": ["Q2"],
        "fault_schedule": [{"kind": "kill_restart", "target": "qdrant-node1", "start_nano": 500000000, "end_nano": 1500000000}],
    }), encoding="utf-8")
    (run_dir / "verdicts.json").write_text(json.dumps({
        "run_id": "go-csv-run",
        "experiment_id": "Q-01",
        "target": "qdrant",
        "seed": 1,
        "claims": ["Q2"],
        "status": "clean",
        "candidate_violation_count": 0,
        "buckets": {b: {"count": 0} for b in ["approximation", "index-lag", "documented-staleness", "convergence-delay", "candidate-violation"]},
        "anomalies": [],
        "metrics": {"total_ops": 1, "indeterminate_writes": 0, "convergence_time_ms": 0, "exact_recall_quiesce": 0.9},
    }), encoding="utf-8")
    (run_dir / "stored_state.json").write_text(json.dumps({"strong_dump": []}), encoding="utf-8")
    (run_dir / "served_queries.json").write_text(json.dumps({"top_k": 10, "queries": [], "phases": {}}), encoding="utf-8")
    (run_dir / "history.jsonl").write_text(json.dumps({"kind": "upsert", "call": 100000000, "return": 102000000, "err_class": "ok"}) + "\n", encoding="utf-8")
    # Pre-existing Go-generated recall.csv should be reused without needing vectors in stored_state.json
    (run_dir / "recall.csv").write_text(
        "phase,query_index,exact_recall,hit_count,top_k,stale_hits,latency_ms\n"
        "post_quiesce,0,0.900000,10,10,3,1.250\n",
        encoding="utf-8",
    )
    out = generate_run_report(run_dir)
    assert out.exists()
    html = out.read_text(encoding="utf-8")
    assert "0.9000" in html
    assert "<td>3</td>" in html
    assert (run_dir / "charts" / "timeline.png").exists()
