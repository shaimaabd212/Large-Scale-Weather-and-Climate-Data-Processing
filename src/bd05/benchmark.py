"""Partition / filter benchmarks for BD05 (local[n] or the 3-node cluster)."""

from __future__ import annotations

import json
import logging
import time
from pathlib import Path
from typing import Any

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

logger = logging.getLogger(__name__)


def run_partition_benchmarks(
    spark: SparkSession,
    silver_path: str,
    out_dir: Path,
    mode_tag: str = "local",
) -> dict[str, Any]:
    """Compare full scan vs year-partition prune timings (educational)."""
    out_dir.mkdir(parents=True, exist_ok=True)
    timings: list[dict[str, Any]] = []

    def timed(label: str, fn) -> Any:
        t0 = time.perf_counter()
        result = fn()
        elapsed = time.perf_counter() - t0
        timings.append({"label": label, "seconds": round(elapsed, 4)})
        logger.info("Benchmark %s: %.4fs", label, elapsed)
        return result

    df = spark.read.parquet(silver_path)
    years = [r[0] for r in df.select("year").distinct().orderBy("year").collect()]
    mid_year = years[len(years) // 2] if years else None

    full_count = timed("count_full_silver", lambda: df.count())
    if mid_year is not None:
        part_count = timed(
            f"count_year_eq_{mid_year}",
            lambda: df.filter(F.col("year") == mid_year).count(),
        )
    else:
        part_count = 0

    timed(
        "agg_monthly_full",
        lambda: df.groupBy("station_id", "year", "month")
        .agg(F.avg("TMAX").alias("tmax_mean"))
        .count(),
    )
    if mid_year is not None:
        timed(
            f"agg_monthly_year_{mid_year}",
            lambda: df.filter(F.col("year") == mid_year)
            .groupBy("station_id", "month")
            .agg(F.avg("TMAX").alias("tmax_mean"))
            .count(),
        )

    full_t = next(t["seconds"] for t in timings if t["label"] == "count_full_silver")
    part_label = f"count_year_eq_{mid_year}"
    part_t = next((t["seconds"] for t in timings if t["label"] == part_label), None)
    speedup = round(full_t / part_t, 3) if part_t and part_t > 0 else None

    report = {
        "execution_mode": mode_tag,
        "spark_master": spark.sparkContext.master,
        "silver_path": silver_path,
        "years": years,
        "full_count": int(full_count),
        "partition_year": mid_year,
        "partition_count": int(part_count) if mid_year is not None else None,
        "count_speedup_full_vs_year_partition": speedup,
        "timings": timings,
    }
    # Latest run + one copy per mode so local and cluster numbers sit side by side
    lines = ["label,seconds"] + [f"{t['label']},{t['seconds']}" for t in timings]
    for suffix in ("", f"_{mode_tag}"):
        (out_dir / f"partition_benchmark{suffix}.json").write_text(
            json.dumps(report, indent=2), encoding="utf-8"
        )
        (out_dir / f"partition_benchmark{suffix}.csv").write_text(
            "\n".join(lines) + "\n", encoding="utf-8"
        )
    return report
