#!/usr/bin/env python3
"""Validate GHCN cache, bronze subset, and (if present) silver/gold outputs."""

from __future__ import annotations

import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from bd05.config import ensure_dirs, load_config  # noqa: E402
from bd05.units import convert_value  # noqa: E402


def _bronze_rows(bronze_dir: Path) -> int | None:
    import pyarrow.dataset as ds
    import pyarrow.parquet as pq

    obs_dir = bronze_dir / "observations"
    legacy = bronze_dir / "observations.parquet"
    if obs_dir.is_dir() and any(obs_dir.glob("*.parquet")):
        return int(ds.dataset(str(obs_dir), format="parquet").count_rows())
    if legacy.is_file():
        return int(pq.read_metadata(legacy).num_rows)
    return None


def main() -> int:
    cfg = load_config()
    paths = ensure_dirs(cfg)
    cache = paths["raw_cache"]
    issues: list[str] = []
    checks: dict = {"project": "BD05", "status": "PASS"}

    year_ok = []
    for y in cfg["years"]:
        p = cache / f"{y}.csv.gz"
        ok = p.is_file() and p.stat().st_size > 1_000_000
        year_ok.append(
            {
                "year": y,
                "path": str(p),
                "bytes": p.stat().st_size if p.is_file() else 0,
                "ok": ok,
            }
        )
        if not ok:
            issues.append(f"Missing/small year file: {p}")
    checks["year_files"] = year_ok

    stations = cache / cfg["ghcn"]["stations_filename"]
    checks["stations_inventory"] = {
        "path": str(stations),
        "ok": stations.is_file() and stations.stat().st_size > 1000,
        "bytes": stations.stat().st_size if stations.is_file() else 0,
    }
    if not checks["stations_inventory"]["ok"]:
        issues.append("Stations inventory missing")

    assert convert_value("TMAX", 250) == 25.0
    assert convert_value("PRCP", 100) == 10.0
    checks["unit_conversion_smoke"] = True

    bronze_meta_path = paths["bronze"] / "bronze_meta.json"
    n = _bronze_rows(paths["bronze"])
    if n is not None and n > 0:
        checks["bronze"] = {"rows": n, "ok": True}
        if bronze_meta_path.is_file():
            meta = json.loads(bronze_meta_path.read_text(encoding="utf-8"))
            checks["bronze"]["meta_kept_rows"] = meta.get("kept_rows")
            checks["bronze"]["path"] = meta.get("bronze_path")
            if int(meta.get("kept_rows", -1)) != int(n):
                issues.append(f"Bronze row mismatch meta={meta.get('kept_rows')} file={n}")
                checks["bronze"]["ok"] = False
    else:
        checks["bronze"] = {"ok": False, "note": "Bronze not built yet — run download_data.py"}
        issues.append("Bronze parquet missing")

    silver = paths["silver"] / "daily"
    if silver.exists():
        names_ok = True
        try:
            import pyarrow.dataset as ds

            # Hive partition columns (year, station_id) live in paths; discover them.
            dataset = ds.dataset(str(silver), format="parquet", partitioning="hive")
            names = set(dataset.schema.names)
            for col in ("station_id", "obs_date", "TMAX", "TMIN", "PRCP", "year"):
                if col not in names:
                    issues.append(f"Silver missing column {col}")
                    names_ok = False
            checks["silver_daily"] = {
                "path": str(silver),
                "ok": names_ok,
                "files": len(list(Path(silver).rglob("*.parquet"))),
                "rows": int(dataset.count_rows()) if names_ok else None,
            }
        except Exception as exc:  # noqa: BLE001
            checks["silver_daily"] = {"ok": False, "error": str(exc)}
            issues.append(f"Silver unreadable: {exc}")
    else:
        checks["silver_daily"] = {"ok": None, "note": "Silver not built yet (optional for validate)"}

    kpi_path = paths["tables"] / "climate_kpis.json"
    if kpi_path.is_file():
        kpis = json.loads(kpi_path.read_text(encoding="utf-8"))
        overall = kpis.get("overall", {})
        checks["climate_kpis"] = {
            "ok": overall.get("daily_rows", 0) > 0,
            "daily_rows": overall.get("daily_rows"),
            "stations": overall.get("stations"),
            "tmax_mean_c": overall.get("tmax_mean_c"),
        }
        if not checks["climate_kpis"]["ok"]:
            issues.append("climate_kpis empty")
    else:
        checks["climate_kpis"] = {"ok": None, "note": "KPIs not generated yet"}

    checks["issues"] = issues
    checks["status"] = "PASS" if not issues else "FAIL"
    out = paths["tables"] / "validate_data.json"
    out.write_text(json.dumps(checks, indent=2), encoding="utf-8")
    print(json.dumps(checks, indent=2))
    print(f"Wrote {out}")
    return 0 if checks["status"] == "PASS" else 1


if __name__ == "__main__":
    raise SystemExit(main())
