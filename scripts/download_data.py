#!/usr/bin/env python3
"""Download GHCN-Daily by_year files + stations inventory; build bronze subset."""

from __future__ import annotations

import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from bd05.config import ensure_dirs, load_config  # noqa: E402
from bd05.ingest import (  # noqa: E402
    ensure_stations_inventory,
    ensure_years,
    filter_years_to_bronze,
    parse_station_meta,
    write_manifest,
)


def main() -> int:
    cfg = load_config()
    paths = ensure_dirs(cfg)
    years = ensure_years(cfg)
    stations_inv = ensure_stations_inventory(cfg)
    detail = parse_station_meta(Path(stations_inv["path"]), cfg["stations"])
    bronze = filter_years_to_bronze(years, cfg, paths["bronze"])
    manifest = write_manifest(
        years, stations_inv, detail, bronze, paths["tables"] / "data_manifest.json"
    )
    print(
        f"OK: {manifest['totals']['year_files']} year files, "
        f"{manifest['totals']['raw_bytes']} raw bytes, "
        f"{manifest['totals']['stations']} stations, "
        f"{manifest['totals']['bronze_rows']} bronze rows "
        f"(scanned {manifest['totals']['scanned_lines']} lines)"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
