"""Distributed climate aggregates: monthly/annual, extremes, station summaries."""

from __future__ import annotations

import logging
from typing import Any

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

logger = logging.getLogger(__name__)


def monthly_aggregates(daily: DataFrame, cfg: dict[str, Any]) -> DataFrame:
    climate = cfg.get("climate", {})
    hot = float(climate.get("hot_day_tmax_c", 32.0))
    cold = float(climate.get("cold_day_tmin_c", 0.0))
    heavy = float(climate.get("heavy_rain_mm", 25.0))

    return (
        daily.groupBy("station_id", "year", "month")
        .agg(
            F.count(F.lit(1)).alias("days_observed"),
            F.round(F.avg("TMAX"), 3).alias("tmax_mean_c"),
            F.round(F.avg("TMIN"), 3).alias("tmin_mean_c"),
            F.round(F.max("TMAX"), 3).alias("tmax_max_c"),
            F.round(F.min("TMIN"), 3).alias("tmin_min_c"),
            F.round(F.sum("PRCP"), 3).alias("prcp_sum_mm"),
            F.round(F.max("PRCP"), 3).alias("prcp_max_mm"),
            F.sum(F.when(F.col("TMAX") >= hot, 1).otherwise(0)).alias("hot_days"),
            F.sum(F.when(F.col("TMIN") <= cold, 1).otherwise(0)).alias("cold_days"),
            F.sum(F.when(F.col("PRCP") >= heavy, 1).otherwise(0)).alias("heavy_rain_days"),
            F.sum(F.when(F.col("TMAX").isNotNull(), 1).otherwise(0)).alias("tmax_obs"),
            F.sum(F.when(F.col("TMIN").isNotNull(), 1).otherwise(0)).alias("tmin_obs"),
            F.sum(F.when(F.col("PRCP").isNotNull(), 1).otherwise(0)).alias("prcp_obs"),
        )
        .orderBy("station_id", "year", "month")
    )


def annual_aggregates(daily: DataFrame, cfg: dict[str, Any]) -> DataFrame:
    climate = cfg.get("climate", {})
    hot = float(climate.get("hot_day_tmax_c", 32.0))
    cold = float(climate.get("cold_day_tmin_c", 0.0))
    heavy = float(climate.get("heavy_rain_mm", 25.0))

    return (
        daily.groupBy("station_id", "year")
        .agg(
            F.count(F.lit(1)).alias("days_observed"),
            F.round(F.avg("TMAX"), 3).alias("tmax_mean_c"),
            F.round(F.avg("TMIN"), 3).alias("tmin_mean_c"),
            F.round(F.max("TMAX"), 3).alias("tmax_max_c"),
            F.round(F.min("TMIN"), 3).alias("tmin_min_c"),
            F.round(F.sum("PRCP"), 3).alias("prcp_sum_mm"),
            F.round(F.max("PRCP"), 3).alias("prcp_max_mm"),
            F.sum(F.when(F.col("TMAX") >= hot, 1).otherwise(0)).alias("hot_days"),
            F.sum(F.when(F.col("TMIN") <= cold, 1).otherwise(0)).alias("cold_days"),
            F.sum(F.when(F.col("PRCP") >= heavy, 1).otherwise(0)).alias("heavy_rain_days"),
        )
        .orderBy("station_id", "year")
    )


def station_summaries(daily: DataFrame, cfg: dict[str, Any]) -> DataFrame:
    climate = cfg.get("climate", {})
    hot = float(climate.get("hot_day_tmax_c", 32.0))
    cold = float(climate.get("cold_day_tmin_c", 0.0))
    return (
        daily.groupBy("station_id")
        .agg(
            F.min("obs_date").alias("date_min"),
            F.max("obs_date").alias("date_max"),
            F.count(F.lit(1)).alias("days_observed"),
            F.round(F.avg("TMAX"), 3).alias("tmax_mean_c"),
            F.round(F.avg("TMIN"), 3).alias("tmin_mean_c"),
            F.round(F.max("TMAX"), 3).alias("tmax_max_c"),
            F.round(F.min("TMIN"), 3).alias("tmin_min_c"),
            F.round(F.sum("PRCP"), 3).alias("prcp_sum_mm"),
            F.round(F.avg("PRCP"), 3).alias("prcp_mean_daily_mm"),
            F.sum(F.when(F.col("TMAX") >= hot, 1).otherwise(0)).alias("hot_days"),
            F.sum(F.when(F.col("TMIN") <= cold, 1).otherwise(0)).alias("cold_days"),
            F.percentile_approx("TMAX", 0.1, 100).alias("tmax_p10"),
            F.percentile_approx("TMAX", 0.5, 100).alias("tmax_p50"),
            F.percentile_approx("TMAX", 0.9, 100).alias("tmax_p90"),
            F.percentile_approx("TMIN", 0.1, 100).alias("tmin_p10"),
            F.percentile_approx("TMIN", 0.5, 100).alias("tmin_p50"),
            F.percentile_approx("TMIN", 0.9, 100).alias("tmin_p90"),
        )
        .orderBy("station_id")
    )


def seasonal_station_year(daily: DataFrame) -> DataFrame:
    """Meteorological seasons (DJF/MAM/JJA/SON) — descriptive only."""
    with_season = daily.withColumn(
        "season",
        F.when(F.col("month").isin(12, 1, 2), F.lit("DJF"))
        .when(F.col("month").isin(3, 4, 5), F.lit("MAM"))
        .when(F.col("month").isin(6, 7, 8), F.lit("JJA"))
        .otherwise(F.lit("SON")),
    )
    return (
        with_season.groupBy("station_id", "year", "season")
        .agg(
            F.count(F.lit(1)).alias("days_observed"),
            F.round(F.avg("TMAX"), 3).alias("tmax_mean_c"),
            F.round(F.avg("TMIN"), 3).alias("tmin_mean_c"),
            F.round(F.sum("PRCP"), 3).alias("prcp_sum_mm"),
        )
        .orderBy("station_id", "year", "season")
    )


def spark_sql_kpis(spark: SparkSession, daily_view: str = "daily_obs") -> dict[str, Any]:
    """High-level descriptive KPIs via Spark SQL."""
    row = spark.sql(
        f"""
        SELECT
          COUNT(*) AS daily_rows,
          COUNT(DISTINCT station_id) AS stations,
          MIN(obs_date) AS date_min,
          MAX(obs_date) AS date_max,
          ROUND(AVG(TMAX), 3) AS tmax_mean_c,
          ROUND(AVG(TMIN), 3) AS tmin_mean_c,
          ROUND(MAX(TMAX), 3) AS tmax_max_c,
          ROUND(MIN(TMIN), 3) AS tmin_min_c,
          ROUND(SUM(PRCP), 1) AS prcp_sum_mm,
          ROUND(AVG(PRCP), 3) AS prcp_mean_daily_mm
        FROM {daily_view}
        """
    ).collect()[0]
    by_year = [
        r.asDict()
        for r in spark.sql(
            f"""
            SELECT year,
                   COUNT(*) AS days,
                   ROUND(AVG(TMAX), 3) AS tmax_mean_c,
                   ROUND(AVG(TMIN), 3) AS tmin_mean_c,
                   ROUND(SUM(PRCP), 1) AS prcp_sum_mm
            FROM {daily_view}
            GROUP BY year
            ORDER BY year
            """
        ).collect()
    ]
    return {
        "overall": {k: (str(v) if hasattr(v, "isoformat") else v) for k, v in row.asDict().items()},
        "by_year": by_year,
        "disclaimer": "Descriptive KPIs only — not causal climate attribution.",
    }


def build_all_aggregates(daily: DataFrame, gold_dir: str, cfg: dict[str, Any]) -> dict[str, str]:
    paths = {
        "agg_monthly": f"{gold_dir}/agg_monthly",
        "agg_annual": f"{gold_dir}/agg_annual",
        "agg_station": f"{gold_dir}/agg_station",
        "agg_seasonal": f"{gold_dir}/agg_seasonal",
    }
    monthly_aggregates(daily, cfg).write.mode("overwrite").parquet(paths["agg_monthly"])
    annual_aggregates(daily, cfg).write.mode("overwrite").parquet(paths["agg_annual"])
    station_summaries(daily, cfg).write.mode("overwrite").parquet(paths["agg_station"])
    seasonal_station_year(daily).write.mode("overwrite").parquet(paths["agg_seasonal"])
    logger.info("Gold aggregates written under %s", gold_dir)
    return paths
