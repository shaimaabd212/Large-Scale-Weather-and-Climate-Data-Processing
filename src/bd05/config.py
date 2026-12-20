"""Configuration loader for BD05."""

from __future__ import annotations

import os
from pathlib import Path
from typing import Any

import yaml

PROJECT_ROOT = Path(__file__).resolve().parents[2]
DEFAULT_CONFIG = PROJECT_ROOT / "config" / "config.yaml"


def _load_dotenv(path: Path) -> None:
    if not path.is_file():
        return
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, _, val = line.partition("=")
        key, val = key.strip(), val.strip().strip('"').strip("'")
        os.environ.setdefault(key, val)


def load_config(path: Path | str | None = None) -> dict[str, Any]:
    """Load YAML config and apply environment overrides."""
    _load_dotenv(PROJECT_ROOT / ".env")
    cfg_path = Path(path) if path else Path(os.environ.get("BD05_CONFIG", DEFAULT_CONFIG))
    with cfg_path.open(encoding="utf-8") as fh:
        cfg: dict[str, Any] = yaml.safe_load(fh)

    if os.environ.get("BD05_RAW_CACHE"):
        cfg["raw_cache_dir"] = os.environ["BD05_RAW_CACHE"]
    if os.environ.get("BD05_WORKDIR"):
        cfg["workdir"] = os.environ["BD05_WORKDIR"]
    if os.environ.get("BD05_YEARS"):
        cfg["years"] = [int(y.strip()) for y in os.environ["BD05_YEARS"].split(",") if y.strip()]
    if os.environ.get("BD05_STATIONS"):
        cfg["stations"] = [s.strip() for s in os.environ["BD05_STATIONS"].split(",") if s.strip()]
    if os.environ.get("JAVA_HOME"):
        cfg.setdefault("spark", {})["java_home"] = os.environ["JAVA_HOME"]

    # Cluster-lab overrides (all optional; unset = local defaults from YAML)
    if os.environ.get("BD05_LAKE_URI"):
        cfg["lake_uri"] = os.environ["BD05_LAKE_URI"].rstrip("/")
    spark_env = {
        "BD05_DRIVER_MEMORY": "driver_memory",
        "BD05_EXECUTOR_MEMORY": "executor_memory",
        "BD05_SHUFFLE_PARTITIONS": "shuffle_partitions",
    }
    for env_key, cfg_key in spark_env.items():
        if os.environ.get(env_key):
            cfg.setdefault("spark", {})[cfg_key] = os.environ[env_key]

    # Expand "~" / $VARS so the same YAML works on Linux nodes and Windows.
    for key in ("raw_cache_dir", "workdir"):
        if cfg.get(key):
            cfg[key] = os.path.expanduser(os.path.expandvars(str(cfg[key])))
    if cfg.get("spark", {}).get("local_dirs"):
        cfg["spark"]["local_dirs"] = os.path.expanduser(
            os.path.expandvars(str(cfg["spark"]["local_dirs"]))
        )

    cfg["_project_root"] = str(PROJECT_ROOT)
    cfg["_config_path"] = str(cfg_path.resolve())
    return cfg


def ensure_dirs(cfg: dict[str, Any]) -> dict[str, Path]:
    """Create cache/workdir/output directories; return resolved paths."""
    root = Path(cfg["_project_root"])
    paths = {
        "raw_cache": Path(cfg["raw_cache_dir"]),
        "workdir": Path(cfg["workdir"]),
        "bronze": Path(cfg["workdir"]) / "bronze",
        "silver": Path(cfg["workdir"]) / "silver",
        "gold": Path(cfg["workdir"]) / "gold",
        "outputs": root / "outputs",
        "figures": root / "outputs" / "figures",
        "tables": root / "outputs" / "tables",
        "logs": root / "outputs" / "logs",
        "benchmarks": root / "outputs" / "benchmarks",
        "report_figures": root / "report" / "figures",
        "sample": root / "data" / "sample",
        "processed_link": root / "data" / "processed",
    }
    for p in paths.values():
        p.mkdir(parents=True, exist_ok=True)
    return paths
