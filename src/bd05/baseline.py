"""Pandas/DuckDB baseline parity on a bounded sample (educational check)."""

from __future__ import annotations

import logging
from pathlib import Path
from typing import Any

import duckdb
import pandas as pd

from bd05.units import convert_value, plausible, qflag_is_ok

logger = logging.getLogger(__name__)


def load_bronze_sample(bronze_path: str, max_rows: int = 100_000) -> pd.DataFrame:
    """Load a bounded sample of bronze observations via PyArrow (file or directory)."""
    import pyarrow.dataset as ds
    import pyarrow.parquet as pq

    path = Path(bronze_path)
    if path.is_dir():
        table = ds.dataset(str(path), format="parquet").to_table()
    else:
        table = pq.read_table(path)
    pdf = table.to_pandas()
    if len(pdf) > max_rows:
        pdf = pdf.sample(n=max_rows, random_state=42).reset_index(drop=True)
    return pdf


def clean_sample_pandas(pdf: pd.DataFrame, cfg: dict[str, Any]) -> pd.DataFrame:
    cleaning = cfg.get("cleaning", {})
    drop_q = bool(cleaning.get("drop_nonzero_qflag", True))
    rows: list[dict[str, Any]] = []
    for rec in pdf.to_dict(orient="records"):
        if not qflag_is_ok(rec.get("qflag"), drop_nonzero=drop_q):
            continue
        element = rec["element"]
        value_si = convert_value(element, rec["value_raw"])
        if value_si is None:
            continue
        if not plausible(
            element,
            value_si,
            tmax_c_min=float(cleaning.get("tmax_c_min", -60)),
            tmax_c_max=float(cleaning.get("tmax_c_max", 55)),
            tmin_c_min=float(cleaning.get("tmin_c_min", -70)),
            tmin_c_max=float(cleaning.get("tmin_c_max", 45)),
            prcp_mm_min=float(cleaning.get("prcp_mm_min", 0)),
            prcp_mm_max=float(cleaning.get("prcp_mm_max", 500)),
        ):
            continue
        ymd = str(rec["ymd"])
        rows.append(
            {
                "station_id": rec["station_id"],
                "ymd": ymd,
                "obs_date": pd.to_datetime(ymd, format="%Y%m%d", errors="coerce"),
                "year": int(ymd[:4]),
                "month": int(ymd[4:6]),
                "element": element,
                "value_si": value_si,
            }
        )
    return pd.DataFrame(rows)


def monthly_tmax_mean_pandas(cleaned: pd.DataFrame) -> pd.DataFrame:
    sub = cleaned[cleaned["element"] == "TMAX"].copy()
    if sub.empty:
        return pd.DataFrame(columns=["station_id", "year", "month", "tmax_mean_c", "n"])
    g = (
        sub.groupby(["station_id", "year", "month"], as_index=False)
        .agg(tmax_mean_c=("value_si", "mean"), n=("value_si", "count"))
    )
    g["tmax_mean_c"] = g["tmax_mean_c"].round(3)
    return g


def monthly_tmax_mean_duckdb(cleaned: pd.DataFrame) -> pd.DataFrame:
    con = duckdb.connect()
    con.register("obs", cleaned)
    out = con.execute(
        """
        SELECT station_id, year, month,
               ROUND(AVG(value_si), 3) AS tmax_mean_c,
               COUNT(*) AS n
        FROM obs
        WHERE element = 'TMAX'
        GROUP BY 1, 2, 3
        ORDER BY 1, 2, 3
        """
    ).df()
    con.close()
    return out


def compare_monthly(
    spark_pdf: pd.DataFrame,
    baseline_pdf: pd.DataFrame,
    tol: float = 0.05,
) -> dict[str, Any]:
    """Compare station-year-month TMAX means within tolerance."""
    left = spark_pdf.rename(columns={"tmax_mean_c": "spark_tmax"}).copy()
    right = baseline_pdf.rename(columns={"tmax_mean_c": "base_tmax"}).copy()
    keys = ["station_id", "year", "month"]
    for k in keys:
        if k not in left.columns or k not in right.columns:
            return {"parity": False, "reason": f"missing key {k}", "n_compared": 0}
    merged = left.merge(right[keys + ["base_tmax"]], on=keys, how="inner")
    if merged.empty:
        return {"parity": False, "reason": "no overlapping keys", "n_compared": 0}
    merged["abs_diff"] = (merged["spark_tmax"] - merged["base_tmax"]).abs()
    max_diff = float(merged["abs_diff"].max())
    mean_diff = float(merged["abs_diff"].mean())
    within = int((merged["abs_diff"] <= tol).sum())
    return {
        "parity": max_diff <= tol,
        "n_compared": int(len(merged)),
        "within_tol": within,
        "tol_c": tol,
        "max_abs_diff_c": round(max_diff, 6),
        "mean_abs_diff_c": round(mean_diff, 6),
    }
