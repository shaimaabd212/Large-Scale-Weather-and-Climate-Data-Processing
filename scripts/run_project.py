#!/usr/bin/env python3
"""
BD05 end-to-end runner: download/reuse → bronze filter → Spark clean/aggs →
benchmarks → figures → summary JSON.

Default: PySpark local[n]. Multi-node lab: source scripts/cluster/driver_env.sh
first (sets BD05_ALLOW_CLUSTER=1, BD05_SPARK_MASTER, BD05_DRIVER_HOST, BD05_LAKE_URI).
"""

from __future__ import annotations

import os
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))


def _preflight_java() -> None:
    if os.name != "nt":
        # Linux / Codespaces: JAVA_HOME from ~/.bashrc; spark_session finds it.
        os.environ["PYSPARK_PYTHON"] = sys.executable
        os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
        return
    candidates = [
        os.environ.get("JAVA_HOME"),
        r"C:\bdcache\jdk",
        r"C:\bdcache\jdk\jdk-17.0.21+9",
        r"C:\Program Files\Eclipse Adoptium\jdk-17.0.21+9",
    ]
    adoptium = Path(r"C:\Program Files\Eclipse Adoptium")
    if adoptium.is_dir():
        for child in sorted(adoptium.glob("jdk*"), reverse=True):
            candidates.append(str(child))
    for c in candidates:
        if not c:
            continue
        home = Path(c)
        java = home / "bin" / "java.exe"
        if " (x86)" in str(home):
            continue
        if java.exists():
            os.environ["JAVA_HOME"] = str(home)
            os.environ["PATH"] = str(home / "bin") + os.pathsep + os.environ.get("PATH", "")
            break
    os.environ.setdefault("HADOOP_HOME", r"C:\bdcache\hadoop")
    os.environ.setdefault("SPARK_LOCAL_DIRS", r"C:\bdcache\spark_tmp\bd05\scratch")
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable


def main() -> int:
    _preflight_java()
    from bd05.config import load_config
    from bd05.pipeline import run_pipeline

    cfg = load_config()
    result = run_pipeline(cfg)
    totals = result.get("manifest_totals", {})
    acc = result.get("accounting", {})
    kpis = result.get("climate_kpis", {}).get("overall", {})
    print(f"=== BD05 run complete — {result.get('execution_mode')} ===")
    print(f"Years: {result.get('years')}")
    print(f"Stations: {len(result.get('stations') or [])}")
    print(f"Raw bytes / bronze rows: {totals.get('raw_bytes')} / {totals.get('bronze_rows')}")
    print(f"Accounting: {acc}")
    print(f"Climate KPIs: {kpis}")
    print(f"Baseline parity: {result.get('baseline_parity', {}).get('parity_vs_pandas')}")
    print(
        "Benchmark speedup (full vs year partition): "
        f"{result.get('benchmark', {}).get('count_speedup_full_vs_year_partition')}"
    )
    cluster = result.get("cluster", {})
    print(
        f"Executors on workers: {cluster.get('worker_executors', 0)} · "
        f"tasks on workers: {cluster.get('tasks_on_workers', 0)}"
    )
    for ex in cluster.get("executors", []):
        print(f"   executor {ex['id']:>6} {ex['host_port']:<24} tasks={ex['completed_tasks']}")
    print(f"Stage seconds: {result.get('stage_seconds')}")
    print("Disclaimer: descriptive climate only — no causal attribution.")
    return 0 if result.get("status") == "ok" else 1


if __name__ == "__main__":
    raise SystemExit(main())
