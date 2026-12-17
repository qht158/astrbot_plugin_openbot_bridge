"""Shared pytest fixtures and environment isolation for openbot_bridge v1.5.1 tests."""

from __future__ import annotations

import sys
from pathlib import Path

import pytest

TESTS_DIR = Path(__file__).resolve().parent
PLUGIN_DIR = TESTS_DIR.parent
WORKSPACE_PARENT = PLUGIN_DIR.parent

for p in (str(TESTS_DIR), str(WORKSPACE_PARENT)):
    if p not in sys.path:
        sys.path.insert(0, p)


@pytest.fixture(autouse=True)
def isolate_bridge_dirs(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> dict[str, Path]:
    """Ensure no test ever reads or mutates real %APPDATA%\\OpenBot or .astrbot."""
    data_dir = tmp_path / "bridge_data"
    auto_dir = tmp_path / "openbot_automation"
    cb_dir = tmp_path / "astrbot_callback"
    data_dir.mkdir(parents=True, exist_ok=True)
    auto_dir.mkdir(parents=True, exist_ok=True)
    cb_dir.mkdir(parents=True, exist_ok=True)

    monkeypatch.setenv("OPENBOT_BRIDGE_DATA_DIR", str(data_dir))
    monkeypatch.setenv("OPENBOT_AUTOMATION_DIR", str(auto_dir))
    monkeypatch.setenv("OPENBOT_ASTRBOT_CALLBACK_DIR", str(cb_dir))
    return {"data": data_dir, "automation": auto_dir, "callback": cb_dir}
