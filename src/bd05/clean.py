"""Spark cleaning: unit normalisation, QC flags, plausibility, wide daily table."""

from __future__ import annotations

import logging
from typing import Any

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql import types as T

logger = logging.getLogger(__name__)


def read_bronze(spark, bronze_path: str) -> DataFrame:
    return spark.read.parquet(bronze_path)


def clean_observations(df: DataFrame, cfg: dict[str, Any]) -> tuple[DataFrame, DataFrame, dict[str, Any]]:
    """Filter Q-flags, convert units, apply plausibility; return accepted, rejected, accounting."""
    cleaning = cfg.get("cleaning", {})
    drop_q = bool(cleaning.get("drop_nonzero_qflag", True))
    tmax_min = float(cleaning.get("tmax_c_min", -60.0))
    tmax_max = float(cleaning.get("tmax_c_max", 55.0))
    tmin_min = float(cleaning.get("tmin_c_min", -70.0))
    tmin_max = float(cleaning.get("tmin_c_max", 45.0))
    prcp_min = float(cleaning.get("prcp_mm_min", 0.0))
    prcp_max = float(cleaning.get("prcp_mm_max", 500.0))

    raw_n = df.count()

    # Unit conversion: temps tenths °C → °C; PRCP tenths mm → mm; SNOW/SNWD already mm
    with_units = df.withColumn(
        "value_si",
        F.when(F.col("element").isin("TMAX", "TMIN", "TAVG"), F.col("value_raw") / F.lit(10.0))
        .when(F.col("element") == "PRCP", F.col("value_raw") / F.lit(10.0))
        .otherwise(F.col("value_raw").cast("double")),
    ).withColumn(
        "unit",
        F.when(F.col("element").isin("TMAX", "TMIN", "TAVG"), F.lit("deg_C"))
        .when(F.col("element") == "PRCP", F.lit("mm"))
        .when(F.col("element").isin("SNOW", "SNWD"), F.lit("mm"))
        .otherwise(F.lit("raw")),
    )

    q_ok = F.trim(F.coalesce(F.col("qflag"), F.lit(""))) == ""
    if drop_q:
        q_filtered = with_units.withColumn("reject_reason", F.when(~q_ok, F.lit("qflag")).otherwise(F.lit(None)))
    else:
        q_filtered = with_units.withColumn("reject_reason", F.lit(None))

    plausible = (
        F.when(
            F.col("element") == "TMAX",
            (F.col("value_si") >= tmax_min) & (F.col("value_si") <= tmax_max),
        )
        .when(
            F.col("element") == "TMIN",
            (F.col("value_si") >= tmin_min) & (F.col("value_si") <= tmin_max),
        )
        .when(
            F.col("element") == "TAVG",
            (F.col("value_si") >= tmin_min) & (F.col("value_si") <= tmax_max),
        )
        .when(
            F.col("element") == "PRCP",
            (F.col("value_si") >= prcp_min) & (F.col("value_si") <= prcp_max),
        )
        .when(
            F.col("element").isin("SNOW", "SNWD"),
            (F.col("value_si") >= 0.0) & (F.col("value_si") <= 2000.0),
        )
        .otherwise(F.lit(True))
    )

    scored = q_filtered.withColumn(
        "reject_reason",
        F.when(F.col("reject_reason").isNotNull(), F.col("reject_reason")).when(
            ~plausible, F.lit("implausible")
        ),
    ).withColumn(
        "obs_date",
        F.to_date(F.col("ymd"), "yyyyMMdd"),
    ).withColumn("year", F.year("obs_date")).withColumn("month", F.month("obs_date"))

    accepted = scored.filter(F.col("reject_reason").isNull()).drop("reject_reason")
    rejected = scored.filter(F.col("reject_reason").isNotNull())

    accepted_n = accepted.count()
    rejected_n = rejected.count()
    qflag_n = rejected.filter(F.col("reject_reason") == "qflag").count()
    impl_n = rejected.filter(F.col("reject_reason") == "implausible").count()

    accounting = {
        "bronze_rows": int(raw_n),
        "accepted_rows": int(accepted_n),
        "rejected_rows": int(rejected_n),
        "rejected_qflag": int(qflag_n),
        "rejected_implausible": int(impl_n),
        "balanced": int(raw_n) == int(accepted_n) + int(rejected_n),
        "note": "Missing observations are absent rows, never coerced to zero.",
    }
    logger.info("Clean accounting: %s", accounting)
    return accepted, rejected, accounting


def pivot_daily(accepted: DataFrame) -> DataFrame:
    """Wide daily table with TMAX/TMIN/PRCP (and optional others) as columns."""
    base = accepted.select(
        "station_id",
        "obs_date",
        "year",
        "month",
        "element",
        "value_si",
        "qflag",
        "mflag",
        "sflag",
    )
    pivoted = (
        base.groupBy("station_id", "obs_date", "year", "month")
        .pivot("element", ["TMAX", "TMIN", "TAVG", "PRCP", "SNOW", "SNWD"])
        .agg(F.first("value_si"))
    )
    return pivoted


def write_partitioned_parquet(df: DataFrame, path: str, partition_cols: list[str]) -> None:
    (
        df.write.mode("overwrite")
        .partitionBy(*partition_cols)
        .parquet(path)
    )
