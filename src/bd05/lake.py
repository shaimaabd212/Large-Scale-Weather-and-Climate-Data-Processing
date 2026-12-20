"""Shared-storage helpers for the multi-node lab.

Why this exists: on a Spark standalone cluster every executor (on B and C)
reads AND writes the paths it is given on its *own* disk. A plain local path
such as ~/bdcache/.../silver therefore ends up split across three machines and
the driver on A cannot read it back. The lab fixes this with a small HDFS
(NameNode on A, DataNodes on B and C): every node sees the same
hdfs://HOST_A:9000/bd05/... URI.

When ``lake_uri`` is empty (local[n] mode, tests) everything stays on the local
workdir, exactly like the course reference project.
"""

from __future__ import annotations

import json
import logging
import urllib.request
from pathlib import Path
from typing import Any

logger = logging.getLogger(__name__)


def is_remote(uri: str | None) -> bool:
    return bool(uri) and "://" in str(uri) and not str(uri).startswith("file:")


def lake_root(cfg: dict[str, Any], local_workdir: Path) -> str:
    """Root URI for Spark reads/writes (bronze/silver/gold)."""
    uri = (cfg.get("lake_uri") or "").strip().rstrip("/")
    return uri if uri else str(local_workdir)


def stage_to_lake(spark, local_path: str | Path, lake_path: str) -> str:
    """Copy a local file/dir (built on the driver) into the shared lake.

    Returns the path Spark should read. For a local lake this is a no-op and
    the local path is returned unchanged.
    """
    if not is_remote(lake_path):
        return str(local_path)
    jvm = spark._jvm
    conf = spark._jsc.hadoopConfiguration()
    Path_ = jvm.org.apache.hadoop.fs.Path
    dst = Path_(lake_path)
    fs = dst.getFileSystem(conf)
    if fs.exists(dst):
        fs.delete(dst, True)
    fs.mkdirs(dst.getParent())
    src = Path_(Path(local_path).resolve().as_uri())
    fs.copyFromLocalFile(False, True, src, dst)
    logger.info("Staged %s -> %s", local_path, lake_path)
    return lake_path


def cluster_evidence(spark) -> dict[str, Any]:
    """Executors and task counts from the live application UI (REST API).

    This is the machine-readable twin of the Executors-tab screenshot: it shows
    which hosts ran how many tasks. Empty in local mode (UI disabled).
    """
    sc = spark.sparkContext
    info: dict[str, Any] = {
        "master": sc.master,
        "app_id": sc.applicationId,
        "spark_version": spark.version,
        "default_parallelism": sc.defaultParallelism,
        "ui": sc.uiWebUrl,
        "executors": [],
    }
    if not sc.uiWebUrl:
        return info
    url = f"{sc.uiWebUrl}/api/v1/applications/{sc.applicationId}/allexecutors"
    try:
        with urllib.request.urlopen(url, timeout=10) as resp:
            data = json.loads(resp.read().decode("utf-8"))
        for ex in data:
            info["executors"].append(
                {
                    "id": ex.get("id"),
                    "host_port": ex.get("hostPort"),
                    "cores": ex.get("totalCores"),
                    "completed_tasks": ex.get("completedTasks"),
                    "failed_tasks": ex.get("failedTasks"),
                    "active": ex.get("isActive"),
                }
            )
        workers = [e for e in info["executors"] if e["id"] != "driver"]
        info["worker_executors"] = len(workers)
        info["tasks_on_workers"] = int(sum(e["completed_tasks"] or 0 for e in workers))
    except Exception as exc:  # noqa: BLE001
        info["error"] = f"executor REST query failed: {exc}"
    return info
