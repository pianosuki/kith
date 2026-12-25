"""Check Postgres test placement with real xdist workers and no database setup."""

from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

import pytest
from _postgres import is_postgres_test


_ROOT = Path(__file__).resolve().parents[2]
_POSTGRES_MODULES = {
    "test_db_transactions.py",
    "test_postgres_example.py",
    "test_postgres_store.py",
}
_CONTROL_MODULE = "test_db_connect_timeout.py"


def pytest_collection_modifyitems(items: list[pytest.Item]) -> None:
    """Select the full marked group and one independent scheduling unit."""
    items[:] = [
        item for item in items if is_postgres_test(item) or item.path.name == _CONTROL_MODULE
    ]


def pytest_runtest_protocol(item: pytest.Item) -> None:
    """Record each assignment before pytest's setup plan skips test execution."""
    worker = os.environ["PYTEST_XDIST_WORKER"]
    with Path(f"{worker}.assignments").open("a", encoding="utf-8") as stream:
        print(item.path.name, file=stream)


def test_loadgroup_keeps_postgres_on_one_worker(tmp_path: Path) -> None:
    """All Postgres modules share a worker while an independent test runs elsewhere."""
    pytest.importorskip("xdist")
    env = os.environ.copy()
    env.pop("PYTEST_ADDOPTS", None)
    env["PYTHONPATH"] = os.pathsep.join(str(_ROOT / "tests" / d) for d in ("python", "integration"))
    env["PYTEST_DISABLE_PLUGIN_AUTOLOAD"] = "1"
    result = subprocess.run(
        [
            sys.executable,
            "-m",
            "pytest",
            "-c",
            str(_ROOT / "pyproject.toml"),
            "-p",
            "xdist.plugin",
            "-p",
            "test_xdist_group",
            "-p",
            "no:cacheprovider",
            "--setup-plan",
            "-n",
            "2",
            "--dist",
            "loadgroup",
            "--max-worker-restart=0",
            str(_ROOT / "tests" / "integration"),
        ],
        cwd=tmp_path,
        env=env,
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )
    assert result.returncode == 0, result.stdout + result.stderr
    assignments = {
        path.stem: set(path.read_text(encoding="utf-8").splitlines())
        for path in tmp_path.glob("*.assignments")
    }
    assert len(assignments) == 2, assignments
    assert any(modules >= _POSTGRES_MODULES for modules in assignments.values()), assignments
    assert {_CONTROL_MODULE} in assignments.values(), assignments
