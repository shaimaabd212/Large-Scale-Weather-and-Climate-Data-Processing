"""Config loader tests."""

from pathlib import Path

from bd05.config import PROJECT_ROOT, ensure_dirs, load_config


def test_load_default_config():
    cfg = load_config()
    assert cfg["project_id"] == "BD05"
    assert len(cfg["years"]) >= 3
    assert len(cfg["stations"]) >= 10
    assert str(cfg["spark"]["master"]).startswith("local")


def test_ensure_dirs(tmp_path, monkeypatch):
    cfg = load_config()
    # Redirect workdir to temp for isolation
    cfg["workdir"] = str(tmp_path / "workdir")
    paths = ensure_dirs(cfg)
    assert paths["bronze"].is_dir()
    assert paths["silver"].is_dir()
    assert paths["gold"].is_dir()
    assert Path(cfg["_project_root"]) == PROJECT_ROOT
