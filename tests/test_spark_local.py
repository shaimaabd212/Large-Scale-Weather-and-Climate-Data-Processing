"""Spark local-mode smoke test (may be skipped if JDK/PySpark unavailable)."""

from __future__ import annotations

import os

import pytest

from bd05.config import load_config
from bd05.spark_session import build_spark, resolve_java_home, stop_spark


@pytest.fixture(scope="module")
def spark():
    if resolve_java_home() is None:
        pytest.skip("No 64-bit JDK found")
    if os.name == "nt":
        os.environ.setdefault("HADOOP_HOME", r"C:\bdcache\hadoop")
        os.environ.setdefault("SPARK_LOCAL_DIRS", r"C:\bdcache\spark_tmp\bd05")
    cfg = load_config()
    cfg["spark"]["master"] = "local[1]"
    cfg["spark"]["driver_memory"] = "2g"
    s = build_spark(cfg)
    yield s
    stop_spark(s)


def test_spark_master_is_local(spark):
    assert spark.sparkContext.master.startswith("local")


def test_spark_unit_convert_and_agg(spark):
    from pyspark.sql import functions as F

    rows = [
        ("USW00094847", "20240101", "TMAX", 250, "", "", "C", ""),
        ("USW00094847", "20240102", "TMAX", 260, "", "", "C", ""),
        ("USW00094847", "20240101", "PRCP", 100, "", "G", "C", ""),  # qflag reject later
    ]
    df = spark.createDataFrame(
        rows,
        ["station_id", "ymd", "element", "value_raw", "mflag", "qflag", "sflag", "obstime"],
    )
    with_units = df.withColumn(
        "value_si",
        F.when(F.col("element") == "TMAX", F.col("value_raw") / 10.0).otherwise(
            F.col("value_raw") / 10.0
        ),
    )
    ok = with_units.filter(F.trim(F.coalesce(F.col("qflag"), F.lit(""))) == "")
    mean_tmax = (
        ok.filter(F.col("element") == "TMAX")
        .agg(F.round(F.avg("value_si"), 3).alias("m"))
        .collect()[0]["m"]
    )
    assert mean_tmax == 25.5
    assert ok.count() == 2
