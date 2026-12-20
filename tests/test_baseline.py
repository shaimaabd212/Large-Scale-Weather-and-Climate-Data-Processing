"""Baseline pandas/duckdb parity on synthetic GHCN-like rows."""

import pandas as pd

from bd05.baseline import (
    clean_sample_pandas,
    compare_monthly,
    monthly_tmax_mean_duckdb,
    monthly_tmax_mean_pandas,
)


def _synthetic() -> pd.DataFrame:
    rows = []
    for day, tmax_raw in enumerate([200, 210, 220, 230, 1000], start=1):
        rows.append(
            {
                "station_id": "USW00094847",
                "ymd": f"202401{day:02d}",
                "element": "TMAX",
                "value_raw": tmax_raw,
                "mflag": "",
                "qflag": "" if tmax_raw != 1000 else "G",
                "sflag": "C",
                "obstime": "",
            }
        )
    rows.append(
        {
            "station_id": "USW00094847",
            "ymd": "20240101",
            "element": "PRCP",
            "value_raw": 50,
            "mflag": "",
            "qflag": "",
            "sflag": "C",
            "obstime": "",
        }
    )
    return pd.DataFrame(rows)


def test_clean_drops_qflag_and_converts():
    cfg = {
        "cleaning": {
            "drop_nonzero_qflag": True,
            "tmax_c_min": -60,
            "tmax_c_max": 55,
            "tmin_c_min": -70,
            "tmin_c_max": 45,
            "prcp_mm_min": 0,
            "prcp_mm_max": 500,
        }
    }
    cleaned = clean_sample_pandas(_synthetic(), cfg)
    assert set(cleaned["element"]) <= {"TMAX", "PRCP"}
    tmax = cleaned[cleaned["element"] == "TMAX"]["value_si"].tolist()
    assert 100.0 not in tmax  # qflag row dropped (raw 1000 → would be 100°C)
    assert 20.0 in tmax


def test_pandas_duckdb_monthly_agree():
    cfg = {"cleaning": {"drop_nonzero_qflag": True}}
    cleaned = clean_sample_pandas(_synthetic(), cfg)
    a = monthly_tmax_mean_pandas(cleaned)
    b = monthly_tmax_mean_duckdb(cleaned)
    parity = compare_monthly(a, b, tol=1e-9)
    assert parity["parity"] is True
    assert parity["n_compared"] >= 1
