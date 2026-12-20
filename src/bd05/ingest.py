"""Download GHCN-Daily by_year files, station inventory, and build bronze subset."""

from __future__ import annotations

import gzip
import hashlib
import json
import logging
import subprocess
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable

import pyarrow as pa
import pyarrow.parquet as pq

logger = logging.getLogger(__name__)

GHCN_COLUMNS = [
    "station_id",
    "ymd",
    "element",
    "value_raw",
    "mflag",
    "qflag",
    "sflag",
    "obstime",
]


def sha256_file(path: Path, chunk: int = 1 << 20) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        while True:
            block = fh.read(chunk)
            if not block:
                break
            h.update(block)
    return h.hexdigest()


def _download_powershell(url: str, dest: Path) -> None:
    """PowerShell download — works when Python sockets hit WinError 10013."""
    dest.parent.mkdir(parents=True, exist_ok=True)
    tmp = dest.with_suffix(dest.suffix + ".partial")
    ps = (
        f"Invoke-WebRequest -Uri '{url}' -OutFile '{tmp}' -UseBasicParsing; "
        f"Move-Item -Force '{tmp}' '{dest}'"
    )
    subprocess.run(
        ["powershell", "-NoProfile", "-Command", ps],
        check=True,
        capture_output=True,
        text=True,
    )


def _download_curl(url: str, dest: Path) -> None:
    dest.parent.mkdir(parents=True, exist_ok=True)
    tmp = dest.with_suffix(dest.suffix + ".partial")
    subprocess.run(
        ["curl", "-L", "--fail", "--retry", "3", "-o", str(tmp), url],
        check=True,
        capture_output=True,
        text=True,
    )
    tmp.replace(dest)


def _download_requests(url: str, dest: Path, retries: int = 3) -> None:
    import requests

    dest.parent.mkdir(parents=True, exist_ok=True)
    tmp = dest.with_suffix(dest.suffix + ".partial")
    last_err: Exception | None = None
    for attempt in range(1, retries + 1):
        try:
            with requests.get(url, stream=True, timeout=180) as resp:
                resp.raise_for_status()
                with tmp.open("wb") as fh:
                    for chunk in resp.iter_content(chunk_size=1 << 20):
                        if chunk:
                            fh.write(chunk)
            tmp.replace(dest)
            return
        except Exception as exc:  # noqa: BLE001
            last_err = exc
            logger.warning("requests download attempt %s failed: %s", attempt, exc)
            time.sleep(2**attempt)
    raise RuntimeError(f"Failed to download {url}: {last_err}")


def download_file(url: str, dest: Path) -> Path:
    if dest.is_file() and dest.stat().st_size > 0:
        logger.info("Reuse cached file %s (%s bytes)", dest, dest.stat().st_size)
        return dest
    logger.info("Downloading %s -> %s", url, dest)
    try:
        _download_requests(url, dest)
    except Exception as exc:  # noqa: BLE001
        logger.warning("Python download failed (%s); trying PowerShell", exc)
        try:
            _download_powershell(url, dest)
        except Exception as exc2:  # noqa: BLE001
            logger.warning("PowerShell download failed (%s); trying curl", exc2)
            _download_curl(url, dest)
    return dest


def year_filename(year: int) -> str:
    return f"{year}.csv.gz"


def ensure_stations_inventory(cfg: dict[str, Any]) -> dict[str, Any]:
    cache = Path(cfg["raw_cache_dir"])
    name = cfg["ghcn"]["stations_filename"]
    dest = cache / name
    url = cfg["ghcn"]["stations_url"]
    download_file(url, dest)
    text = dest.read_text(encoding="utf-8", errors="replace")
    n_lines = text.count("\n")
    return {
        "filename": name,
        "path": str(dest.resolve()),
        "url": url,
        "bytes": dest.stat().st_size,
        "approx_rows": n_lines,
        "sha256": sha256_file(dest),
        "accessed_utc": datetime.now(timezone.utc).isoformat(),
    }


def parse_station_meta(stations_path: Path, station_ids: Iterable[str]) -> list[dict[str, Any]]:
    """Parse fixed-width ghcnd-stations.txt for selected IDs."""
    wanted = set(station_ids)
    rows: list[dict[str, Any]] = []
    with stations_path.open(encoding="utf-8", errors="replace") as fh:
        for line in fh:
            sid = line[0:11].strip()
            if sid not in wanted:
                continue
            rows.append(
                {
                    "station_id": sid,
                    "latitude": float(line[12:20].strip()),
                    "longitude": float(line[21:30].strip()),
                    "elevation_m": float(line[31:37].strip()) if line[31:37].strip() else None,
                    "name": line[41:71].strip(),
                }
            )
    return rows


def ensure_years(cfg: dict[str, Any]) -> list[dict[str, Any]]:
    """Ensure configured by_year CSV.gz files exist in raw cache."""
    cache = Path(cfg["raw_cache_dir"])
    cache.mkdir(parents=True, exist_ok=True)
    template = cfg["ghcn"]["by_year_template"]
    rows: list[dict[str, Any]] = []
    for year in cfg["years"]:
        year = int(year)
        name = year_filename(year)
        dest = cache / name
        url = template.format(year=year)
        download_file(url, dest)
        digest = sha256_file(dest)
        rows.append(
            {
                "year": year,
                "filename": name,
                "path": str(dest.resolve()),
                "url": url,
                "bytes": dest.stat().st_size,
                "sha256": digest,
                "accessed_utc": datetime.now(timezone.utc).isoformat(),
            }
        )
        logger.info("Year %s: %s bytes, sha256=%s…", year, rows[-1]["bytes"], digest[:12])
    return rows


def _parse_ghcn_line(line: str) -> tuple[str, str, str, int, str, str, str, str] | None:
    parts = line.rstrip("\n").split(",")
    if len(parts) < 4:
        return None
    station_id = parts[0].strip()
    ymd = parts[1].strip()
    element = parts[2].strip()
    try:
        value_raw = int(parts[3].strip())
    except ValueError:
        return None
    mflag = parts[4].strip() if len(parts) > 4 else ""
    qflag = parts[5].strip() if len(parts) > 5 else ""
    sflag = parts[6].strip() if len(parts) > 6 else ""
    obstime = parts[7].strip() if len(parts) > 7 else ""
    return station_id, ymd, element, value_raw, mflag, qflag, sflag, obstime


def _bronze_is_valid(out_dir: Path, meta_path: Path, expected_stations: set[str]) -> dict[str, Any] | None:
    """Return existing bronze meta if Parquet dataset is readable and non-empty."""
    if not meta_path.is_file() or not out_dir.is_dir():
        return None
    try:
        meta = json.loads(meta_path.read_text(encoding="utf-8"))
        parts = list(out_dir.glob("*.parquet"))
        if not parts:
            return None
        n = sum(pq.read_metadata(p).num_rows for p in parts)
        if n <= 0 or int(meta.get("kept_rows", 0)) != n:
            return None
        if set(meta.get("stations", [])) != expected_stations:
            return None
        # Footer sanity on first part
        data = parts[0].read_bytes()
        if data[:4] != b"PAR1" or data[-4:] != b"PAR1":
            return None
        meta["bronze_path"] = str(out_dir.resolve())
        meta["reused"] = True
        logger.info("Reusing valid bronze at %s (%s rows)", out_dir, n)
        return meta
    except Exception as exc:  # noqa: BLE001
        logger.warning("Bronze reuse check failed: %s", exc)
        return None


def filter_years_to_bronze(
    year_rows: list[dict[str, Any]],
    cfg: dict[str, Any],
    bronze_dir: Path,
    *,
    force: bool = False,
) -> dict[str, Any]:
    """Stream by_year gzip CSVs and write station/element-filtered Parquet bronze directory."""
    stations = set(cfg["stations"])
    elements = set(cfg["elements"])
    missing = int(cfg.get("cleaning", {}).get("missing_value", -9999))
    bronze_dir.mkdir(parents=True, exist_ok=True)
    out_dir = bronze_dir / "observations"
    meta_path = bronze_dir / "bronze_meta.json"

    if not force:
        reused = _bronze_is_valid(out_dir, meta_path, stations)
        if reused is not None:
            return reused

    # Clean prior outputs (file or directory)
    legacy = bronze_dir / "observations.parquet"
    if legacy.exists():
        if legacy.is_dir():
            import shutil

            shutil.rmtree(legacy, ignore_errors=True)
        else:
            legacy.unlink(missing_ok=True)
    if out_dir.exists():
        import shutil

        shutil.rmtree(out_dir, ignore_errors=True)
    out_dir.mkdir(parents=True, exist_ok=True)

    batch_size = 50_000
    buffers: dict[str, list] = {c: [] for c in GHCN_COLUMNS}
    part_idx = 0
    kept = 0
    scanned = 0
    per_year: list[dict[str, Any]] = []

    def flush() -> None:
        nonlocal part_idx, kept
        if not buffers["station_id"]:
            return
        table = pa.table(
            {
                "station_id": pa.array(buffers["station_id"], type=pa.string()),
                "ymd": pa.array(buffers["ymd"], type=pa.string()),
                "element": pa.array(buffers["element"], type=pa.string()),
                "value_raw": pa.array(buffers["value_raw"], type=pa.int32()),
                "mflag": pa.array(buffers["mflag"], type=pa.string()),
                "qflag": pa.array(buffers["qflag"], type=pa.string()),
                "sflag": pa.array(buffers["sflag"], type=pa.string()),
                "obstime": pa.array(buffers["obstime"], type=pa.string()),
            }
        )
        part = out_dir / f"part-{part_idx:05d}.parquet"
        pq.write_table(table, part, compression="snappy")
        part_idx += 1
        kept += len(buffers["station_id"])
        for c in GHCN_COLUMNS:
            buffers[c].clear()

    for yr in year_rows:
        path = Path(yr["path"])
        year_kept = 0
        year_scanned = 0
        logger.info("Filtering %s for %s stations / %s elements…", path.name, len(stations), len(elements))
        with gzip.open(path, "rt", encoding="utf-8", errors="replace") as fh:
            for line in fh:
                year_scanned += 1
                scanned += 1
                parsed = _parse_ghcn_line(line)
                if parsed is None:
                    continue
                sid, ymd, element, value_raw, mflag, qflag, sflag, obstime = parsed
                if sid not in stations or element not in elements:
                    continue
                if value_raw == missing:
                    continue
                buffers["station_id"].append(sid)
                buffers["ymd"].append(ymd)
                buffers["element"].append(element)
                buffers["value_raw"].append(value_raw)
                buffers["mflag"].append(mflag)
                buffers["qflag"].append(qflag)
                buffers["sflag"].append(sflag)
                buffers["obstime"].append(obstime)
                year_kept += 1
                if len(buffers["station_id"]) >= batch_size:
                    flush()
        per_year.append(
            {
                "year": yr["year"],
                "scanned_lines": year_scanned,
                "kept_rows": year_kept,
                "source_bytes": yr["bytes"],
            }
        )
        logger.info("Year %s: scanned=%s kept=%s", yr["year"], year_scanned, year_kept)

    flush()

    parts = sorted(out_dir.glob("*.parquet"))
    part_rows = sum(pq.read_metadata(p).num_rows for p in parts)
    if part_rows != kept or len(parts) != part_idx:
        raise RuntimeError(
            f"Bronze integrity failed: kept={kept} part_rows={part_rows} "
            f"part_idx={part_idx} files={len(parts)}"
        )

    meta = {
        "bronze_path": str(out_dir.resolve()),
        "stations": sorted(stations),
        "elements": sorted(elements),
        "scanned_lines": scanned,
        "kept_rows": kept,
        "part_files": part_idx,
        "per_year": per_year,
        "reused": False,
        "built_utc": datetime.now(timezone.utc).isoformat(),
    }
    meta_path.write_text(json.dumps(meta, indent=2), encoding="utf-8")
    logger.info("Bronze written: %s rows in %s part files", kept, part_idx)
    return meta


def write_manifest(
    year_rows: list[dict[str, Any]],
    stations_inv: dict[str, Any],
    station_detail: list[dict[str, Any]],
    bronze_meta: dict[str, Any],
    out_path: Path,
) -> dict[str, Any]:
    """Write a provenance manifest (sources, sizes, checksums, bronze totals)."""
    out_path.parent.mkdir(parents=True, exist_ok=True)
    manifest = {
        "project": "BD05",
        "generated_utc": datetime.now(timezone.utc).isoformat(),
        "source": "NOAA NCEI GHCN-Daily by_year extracts (public domain)",
        "year_files": year_rows,
        "stations_inventory": stations_inv,
        "stations_found": station_detail,
        "bronze": {
            "path": bronze_meta.get("bronze_path"),
            "kept_rows": bronze_meta.get("kept_rows"),
            "scanned_lines": bronze_meta.get("scanned_lines"),
            "part_files": bronze_meta.get("part_files"),
            "per_year": bronze_meta.get("per_year"),
            "elements": bronze_meta.get("elements"),
            "reused": bronze_meta.get("reused", False),
        },
        "totals": {
            "year_files": len(year_rows),
            "raw_bytes": int(sum(int(r.get("bytes", 0)) for r in year_rows)),
            "stations": len(station_detail),
            "bronze_rows": int(bronze_meta.get("kept_rows", 0)),
            "scanned_lines": int(bronze_meta.get("scanned_lines", 0)),
        },
        "notes": [
            "Rows with value -9999 (missing) are dropped at ingest, never set to zero.",
            "Descriptive climate statistics only - no causal attribution.",
        ],
    }
    out_path.write_text(json.dumps(manifest, indent=2, default=str), encoding="utf-8")
    logger.info("Manifest written to %s", out_path)
    return manifest
