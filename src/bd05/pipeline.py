"""End-to-end BD05 pipeline: ingest → clean → aggregates → benchmark → figures."""

from __future__ import annotations

import json
import logging
import os
import shutil
import time
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pandas as pd
import pyarrow.parquet as pq

from bd05.aggregates import build_all_aggregates, spark_sql_kpis
from bd05.baseline import (
    clean_sample_pandas,
    compare_monthly,
    load_bronze_sample,
    monthly_tmax_mean_duckdb,
    monthly_tmax_mean_pandas,
)
from bd05.benchmark import run_partition_benchmarks
from bd05.clean import clean_observations, pivot_daily, read_bronze, write_partitioned_parquet
from bd05.config import ensure_dirs, load_config
from bd05.ingest import (
    ensure_stations_inventory,
    ensure_years,
    filter_years_to_bronze,
    parse_station_meta,
    write_manifest,
)
from bd05.lake import cluster_evidence, is_remote, lake_root, stage_to_lake
from bd05.spark_session import build_spark, stop_spark
from bd05.viz import write_all_figures

logger = logging.getLogger(__name__)


def _spark_to_pandas_via_parquet(
    df, tmp_dir: Path, name: str, remote: bool = False
) -> pd.DataFrame:
    """Bring a small gold table to pandas on the driver.

    Local lake: Parquet round-trip (course reference behaviour).
    Cluster lake (HDFS): executors cannot write into the driver's disk, so
    collect directly — gold tables are a few thousand rows.
    """
    if remote:
        return df.toPandas()
    out = tmp_dir / name
    if out.exists():
        shutil.rmtree(out, ignore_errors=True)
    df.write.mode("overwrite").parquet(str(out))
    return pq.read_table(out).to_pandas()


def _append_run_row(
    csv_path: Path, result: dict[str, Any], evidence: dict[str, Any], cfg: dict[str, Any]
) -> None:
    """One row per pipeline run — the honest local-vs-cluster comparison table."""
    st = result.get("stage_seconds", {})
    cols = [
        "generated_utc",
        "spark_master",
        "worker_executors",
        "tasks_on_workers",
        "shuffle_partitions",
        "bronze_rows",
        "spark_clean_to_silver",
        "spark_gold_aggregates",
        "spark_partition_benchmark",
        "total_wall",
    ]
    row = [
        result.get("generated_utc"),
        result.get("spark_master"),
        evidence.get("worker_executors", 0),
        evidence.get("tasks_on_workers", 0),
        cfg.get("spark", {}).get("shuffle_partitions"),
        result.get("manifest_totals", {}).get("bronze_rows"),
        st.get("spark_clean_to_silver"),
        st.get("spark_gold_aggregates"),
        st.get("spark_partition_benchmark"),
        st.get("total_wall"),
    ]
    new = not csv_path.is_file()
    with csv_path.open("a", encoding="utf-8") as fh:
        if new:
            fh.write(",".join(cols) + "\n")
        fh.write(",".join("" if v is None else str(v) for v in row) + "\n")


def run_pipeline(cfg: dict[str, Any] | None = None) -> dict[str, Any]:
    t_start = time.perf_counter()
    stage_seconds: dict[str, float] = {}

    @contextmanager
    def stage(name: str):
        t0 = time.perf_counter()
        try:
            yield
        finally:
            stage_seconds[name] = round(time.perf_counter() - t0, 3)
            logger.info("Stage %s: %.3fs", name, stage_seconds[name])

    cfg = cfg or load_config()
    paths = ensure_dirs(cfg)
    log_path = paths["logs"] / "pipeline.log"
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
        handlers=[
            logging.FileHandler(log_path, encoding="utf-8"),
            logging.StreamHandler(),
        ],
        force=True,
    )

    with stage("ingest_bronze_python"):
        year_rows = ensure_years(cfg)
        stations_inv = ensure_stations_inventory(cfg)
        station_detail = parse_station_meta(Path(stations_inv["path"]), cfg["stations"])
        if len(station_detail) < len(cfg["stations"]):
            found = {s["station_id"] for s in station_detail}
            missing = [s for s in cfg["stations"] if s not in found]
            logger.warning("Stations missing from inventory: %s", missing)

        force_rebuild = os.environ.get("BD05_REBUILD_BRONZE", "").lower() in {
            "1",
            "true",
            "yes",
        }
        bronze_meta = filter_years_to_bronze(
            year_rows, cfg, paths["bronze"], force=force_rebuild
        )
        manifest = write_manifest(
            year_rows,
            stations_inv,
            station_detail,
            bronze_meta,
            paths["tables"] / "data_manifest.json",
        )

    with stage("spark_session_start"):
        spark = build_spark(cfg)
    master = spark.sparkContext.master
    mode_tag = "local" if master.startswith("local") else "cluster"
    tmp_export = paths["workdir"] / "_export"
    tmp_export.mkdir(parents=True, exist_ok=True)

    # Spark-side lake: local workdir (local[n]) or shared HDFS (cluster lab)
    lake = lake_root(cfg, paths["workdir"])
    remote = is_remote(lake)
    if not master.startswith("local") and not remote:
        logger.warning(
            "Cluster master %s with a LOCAL lake (%s): executors on other nodes "
            "write to their own disks and the driver cannot read the results back. "
            "Set BD05_LAKE_URI=hdfs://HOST_A:9000/bd05 (scripts/cluster/driver_env.sh).",
            master,
            lake,
        )

    result: dict[str, Any] = {
        "generated_utc": datetime.now(timezone.utc).isoformat(),
        "execution_mode": (
            "PySpark local — not a multi-node cluster"
            if mode_tag == "local"
            else f"Spark standalone multi-node cluster ({master})"
        ),
        "spark_master": master,
        "lake_root": lake,
        "years": cfg["years"],
        "stations": cfg["stations"],
        "manifest_totals": manifest["totals"],
        "status": "ok",
    }

    try:
        with stage("stage_bronze_to_lake"):
            bronze_spark_path = stage_to_lake(
                spark, bronze_meta["bronze_path"], f"{lake}/bronze/observations"
            )
        result["bronze_spark_path"] = bronze_spark_path
        t_clean = time.perf_counter()
        bronze = read_bronze(spark, bronze_spark_path)
        accepted, rejected, accounting = clean_observations(bronze, cfg)
        result["accounting"] = accounting

        # Materialize cleaned long-format to break lineage from bronze (avoids
        # re-reading bronze while Spark scratch/workdir activity is active).
        long_path = f"{lake}/silver/observations_long"
        reject_path = f"{lake}/silver/rejected"
        accepted.write.mode("overwrite").parquet(long_path)
        rejected.select(
            "station_id",
            "ymd",
            "element",
            "value_raw",
            "value_si",
            "qflag",
            "reject_reason",
        ).coalesce(2).write.mode("overwrite").parquet(reject_path)

        accepted_disk = spark.read.parquet(long_path)
        daily = pivot_daily(accepted_disk)
        silver = f"{lake}/silver/daily"
        write_partitioned_parquet(daily, silver, cfg["partition_cols"])
        stage_seconds["spark_clean_to_silver"] = round(time.perf_counter() - t_clean, 3)

        daily_df = spark.read.parquet(silver)
        with stage("spark_gold_aggregates"):
            gold_paths = build_all_aggregates(daily_df, f"{lake}/gold", cfg)
        result["gold_paths"] = gold_paths

        daily_df.createOrReplaceTempView("daily_obs")
        with stage("spark_sql_kpis"):
            kpis = spark_sql_kpis(spark, "daily_obs")
        result["climate_kpis"] = kpis
        (paths["tables"] / "climate_kpis.json").write_text(
            json.dumps(kpis, indent=2, default=str), encoding="utf-8"
        )

        monthly_pdf = _spark_to_pandas_via_parquet(
            spark.read.parquet(gold_paths["agg_monthly"]), tmp_export, "monthly", remote
        )
        annual_pdf = _spark_to_pandas_via_parquet(
            spark.read.parquet(gold_paths["agg_annual"]), tmp_export, "annual", remote
        )
        station_pdf = _spark_to_pandas_via_parquet(
            spark.read.parquet(gold_paths["agg_station"]), tmp_export, "station", remote
        )
        seasonal_pdf = _spark_to_pandas_via_parquet(
            spark.read.parquet(gold_paths["agg_seasonal"]), tmp_export, "seasonal", remote
        )
        monthly_pdf.to_csv(paths["tables"] / "agg_monthly.csv", index=False)
        annual_pdf.to_csv(paths["tables"] / "agg_annual.csv", index=False)
        station_pdf.to_csv(paths["tables"] / "agg_station.csv", index=False)
        seasonal_pdf.to_csv(paths["tables"] / "agg_seasonal.csv", index=False)

        # Station metadata join for report tables
        meta_pdf = pd.DataFrame(station_detail)
        if not meta_pdf.empty and not station_pdf.empty:
            station_joined = station_pdf.merge(meta_pdf, on="station_id", how="left")
            station_joined.to_csv(paths["tables"] / "agg_station_with_meta.csv", index=False)

        with stage("spark_partition_benchmark"):
            bench = run_partition_benchmarks(spark, silver, paths["benchmarks"], mode_tag)
        result["benchmark"] = {
            "count_speedup_full_vs_year_partition": bench.get(
                "count_speedup_full_vs_year_partition"
            ),
            "timings": bench.get("timings"),
        }

        baseline_cfg = cfg.get("baseline", {})
        if baseline_cfg.get("enabled", True):
            max_rows = int(baseline_cfg.get("sample_rows", 100_000))
            sample = load_bronze_sample(bronze_meta["bronze_path"], max_rows=max_rows)
            cleaned = clean_sample_pandas(sample, cfg)
            pandas_monthly = monthly_tmax_mean_pandas(cleaned)
            duck_monthly = monthly_tmax_mean_duckdb(cleaned)

            # Spark monthly on same cleaned sample via Parquet round-trip
            sample_parquet = tmp_export / "baseline_sample.parquet"
            cleaned.to_parquet(sample_parquet, index=False)
            from pyspark.sql import functions as F

            spark_sample = spark.read.parquet(
                stage_to_lake(spark, sample_parquet, f"{lake}/_export/baseline_sample.parquet")
            )
            spark_monthly_df = (
                spark_sample.filter(F.col("element") == "TMAX")
                .groupBy("station_id", "year", "month")
                .agg(F.round(F.avg("value_si"), 3).alias("tmax_mean_c"))
            )
            spark_monthly = _spark_to_pandas_via_parquet(
                spark_monthly_df, tmp_export, "baseline_spark_monthly", remote
            )
            parity_pd = compare_monthly(spark_monthly, pandas_monthly)
            parity_duck = compare_monthly(spark_monthly, duck_monthly)
            baseline_report = {
                "generated_utc": datetime.now(timezone.utc).isoformat(),
                "sample_rows_raw": int(len(sample)),
                "sample_rows_cleaned": int(len(cleaned)),
                "parity_vs_pandas": parity_pd,
                "parity_vs_duckdb": parity_duck,
                "note": (
                    "DuckDB/pandas baseline on bounded bronze sample for educational parity; "
                    f"full multi-year ETL ran on Spark master {master}. "
                    "Descriptive climate only."
                ),
            }
            (paths["tables"] / "baseline_parity.json").write_text(
                json.dumps(baseline_report, indent=2, default=str), encoding="utf-8"
            )
            result["baseline_parity"] = baseline_report

        # Licence-compliant small sample for tests / offline demos
        sample_src = load_bronze_sample(bronze_meta["bronze_path"], max_rows=5000)
        sample_clean = clean_sample_pandas(sample_src, cfg)
        sample_out = paths["sample"] / "ghcn_daily_sample.parquet"
        sample_clean.head(3000).to_parquet(sample_out, index=False)
        # Also CSV for easy inspection
        sample_clean.head(500).to_csv(paths["sample"] / "ghcn_daily_sample.csv", index=False)
        meta_pdf = pd.DataFrame(station_detail)
        if not meta_pdf.empty:
            meta_pdf.to_csv(paths["sample"] / "stations_subset.csv", index=False)
        (paths["sample"] / "README.md").write_text(
            "# Sample data\n\n"
            "Small licence-compliant excerpt of NOAA GHCN-Daily observations "
            "for the configured station subset (cleaned units). "
            "Not the full multi-year bronze extract.\n",
            encoding="utf-8",
        )

        write_all_figures(
            annual=annual_pdf,
            station=station_pdf,
            monthly=monthly_pdf,
            by_year_kpi=kpis.get("by_year", []),
            timings=bench.get("timings", []),
            fig_dirs=[paths["figures"], paths["report_figures"]],
        )

        pointer = {
            "bronze": bronze_meta["bronze_path"],
            "silver_daily": silver,
            "rejected": reject_path,
            "gold": gold_paths,
            "workdir": str(paths["workdir"]),
            "lake_root": lake,
            "note": "Heavy Parquet lives in the lake (local workdir or HDFS), not in git.",
        }
        (paths["processed_link"] / "workdir_pointer.json").write_text(
            json.dumps(pointer, indent=2), encoding="utf-8"
        )
        (paths["processed_link"] / "README.md").write_text(
            "# Processed data\n\n"
            f"Curated Parquet lakes are written under `{lake}` "
            "(see `workdir_pointer.json`). This folder only holds pointers.\n",
            encoding="utf-8",
        )

        # Multi-node evidence: which executors ran how many tasks
        evidence = cluster_evidence(spark)
        stage_seconds["total_wall"] = round(time.perf_counter() - t_start, 3)
        result["cluster"] = evidence
        result["stage_seconds"] = stage_seconds
        (paths["benchmarks"] / f"cluster_evidence_{mode_tag}.json").write_text(
            json.dumps(evidence, indent=2, default=str), encoding="utf-8"
        )
        _append_run_row(paths["benchmarks"] / "runs.csv", result, evidence, cfg)

        summary = {
            **result,
            "pointer": pointer,
            "disclaimer": (
                "Descriptive climate summaries only. No causal attribution."
            ),
        }
        (paths["tables"] / "e2e_results_latest.json").write_text(
            json.dumps(summary, indent=2, default=str), encoding="utf-8"
        )
        result["status"] = "ok"
        return result
    except Exception as exc:  # noqa: BLE001
        logger.exception("Pipeline failed: %s", exc)
        result["status"] = "error"
        result["error"] = str(exc)
        (paths["tables"] / "e2e_results_latest.json").write_text(
            json.dumps(result, indent=2, default=str), encoding="utf-8"
        )
        raise
    finally:
        stop_spark(spark)
