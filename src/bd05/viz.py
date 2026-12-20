"""Figures for BD05 climate summaries (descriptive only)."""

from __future__ import annotations

import logging
from pathlib import Path
from typing import Any

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import pandas as pd

logger = logging.getLogger(__name__)


def _save(fig, dirs: list[Path], name: str) -> None:
    for d in dirs:
        d.mkdir(parents=True, exist_ok=True)
        fig.savefig(d / name, dpi=140, bbox_inches="tight")
    plt.close(fig)


def write_all_figures(
    *,
    annual: pd.DataFrame,
    station: pd.DataFrame,
    monthly: pd.DataFrame,
    by_year_kpi: list[dict[str, Any]],
    timings: list[dict[str, Any]],
    fig_dirs: list[Path],
) -> list[str]:
    written: list[str] = []

    # 1) Mean annual TMAX by year (all stations pooled via KPI table)
    if by_year_kpi:
        ydf = pd.DataFrame(by_year_kpi)
        fig, ax = plt.subplots(figsize=(7, 4))
        ax.plot(ydf["year"], ydf["tmax_mean_c"], marker="o", color="#1f4e79")
        ax.set_xlabel("Year")
        ax.set_ylabel("Mean TMAX (°C)")
        ax.set_title("Pooled mean daily TMAX by year (descriptive)")
        ax.grid(True, alpha=0.3)
        _save(fig, fig_dirs, "tmax_mean_by_year.png")
        written.append("tmax_mean_by_year.png")

    # 2) Station mean TMAX (bar)
    if station is not None and not station.empty and "tmax_mean_c" in station.columns:
        s = station.sort_values("tmax_mean_c")
        fig, ax = plt.subplots(figsize=(8, 6))
        ax.barh(s["station_id"], s["tmax_mean_c"], color="#2a6f97")
        ax.set_xlabel("Mean TMAX (°C)")
        ax.set_title("Station mean daily TMAX over study period")
        fig.tight_layout()
        _save(fig, fig_dirs, "station_tmax_mean.png")
        written.append("station_tmax_mean.png")

    # 3) Annual precipitation by station-year (sample of stations)
    if annual is not None and not annual.empty:
        top = (
            annual.groupby("station_id")["prcp_sum_mm"]
            .mean()
            .sort_values(ascending=False)
            .head(8)
            .index.tolist()
        )
        sub = annual[annual["station_id"].isin(top)]
        fig, ax = plt.subplots(figsize=(8, 4.5))
        for sid, g in sub.groupby("station_id"):
            ax.plot(g["year"], g["prcp_sum_mm"], marker="o", label=sid)
        ax.set_xlabel("Year")
        ax.set_ylabel("Annual PRCP sum (mm)")
        ax.set_title("Annual precipitation totals (selected stations)")
        ax.legend(fontsize=7, loc="best")
        ax.grid(True, alpha=0.3)
        _save(fig, fig_dirs, "annual_prcp_selected.png")
        written.append("annual_prcp_selected.png")

    # 4) Seasonal cycle: mean monthly TMAX pooled
    if monthly is not None and not monthly.empty:
        cycle = monthly.groupby("month", as_index=False)["tmax_mean_c"].mean()
        fig, ax = plt.subplots(figsize=(7, 4))
        ax.plot(cycle["month"], cycle["tmax_mean_c"], marker="s", color="#bc4749")
        ax.set_xticks(range(1, 13))
        ax.set_xlabel("Month")
        ax.set_ylabel("Mean monthly TMAX (°C)")
        ax.set_title("Seasonal cycle of mean monthly TMAX (pooled)")
        ax.grid(True, alpha=0.3)
        _save(fig, fig_dirs, "seasonal_tmax_cycle.png")
        written.append("seasonal_tmax_cycle.png")

    # 5) Benchmark timings
    if timings:
        tdf = pd.DataFrame(timings)
        fig, ax = plt.subplots(figsize=(8, 4))
        ax.barh(tdf["label"], tdf["seconds"], color="#6c757d")
        ax.set_xlabel("Seconds")
        ax.set_title("Spark benchmark timings (measured wall time)")
        fig.tight_layout()
        _save(fig, fig_dirs, "benchmark_timings.png")
        written.append("benchmark_timings.png")

    logger.info("Wrote figures: %s", written)
    return written
