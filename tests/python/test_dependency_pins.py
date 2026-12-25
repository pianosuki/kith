"""Offline consistency checks against isolated copies of the reviewed inputs."""

from __future__ import annotations

import shutil
from pathlib import Path

import pytest
from tools.check_dependency_pins import check


_ROOT = Path(__file__).resolve().parents[2]


@pytest.fixture
def checkout(tmp_path: Path) -> Path:
    """Copy only the inputs read by the checker."""
    for name in (".github/workflows", ".devcontainer", "ci", "scripts"):
        shutil.copytree(_ROOT / name, tmp_path / name, ignore=shutil.ignore_patterns("__pycache__"))
    for name in (
        "pyproject.toml",
        "uv.lock",
        ".pre-commit-config.yaml",
        "tools/ci-pins.toml",
        "cmake/checks.cmake",
    ):
        target = tmp_path / name
        target.parent.mkdir(exist_ok=True)
        shutil.copyfile(_ROOT / name, target)
    return tmp_path


def _replace(path: Path, old: str, new: str) -> None:
    text = path.read_text()
    assert old in text
    path.write_text(text.replace(old, new, 1))


def test_reviewed_pins_pass_without_writes(checkout: Path) -> None:
    files = {p: p.read_bytes() for p in checkout.rglob("*") if p.is_file()}
    assert check(checkout) == []
    assert files == {p: p.read_bytes() for p in checkout.rglob("*") if p.is_file()}


def test_supported_floors_can_differ_from_exact_tools(checkout: Path) -> None:
    project = checkout / "pyproject.toml"
    _replace(project, "cmake>=4.4.4", "cmake>=4.4.5")
    _replace(project, 'required-version = ">=0.12.0"', 'required-version = ">=0.13.0"')
    assert check(checkout) == []


@pytest.mark.parametrize(
    ("name", "old", "new"),
    [
        ("pyproject.toml", "cmake>=4.4.4", "cmake>=99.0"),
        ("pyproject.toml", "pytest>=9.2.0", "pytest>=9.1.0"),
        ("pyproject.toml", "arcade==4.0.0.dev8", "arcade==4.0.0.dev9"),
        ("uv.lock", "2026-12-24T10:00:00Z", "2026-12-23T10:00:00Z"),
        ("uv.lock", 'version = "0.17.8"', 'version = "0.17.9"'),
        ("scripts/test-requirements.txt", "pytest-xdist==3.9.0", "pytest-xdist==3.8.0"),
        ("scripts/verify.sh", "-r scripts/test-requirements.txt", "pytest"),
        ("scripts/setup.sh", "3.15.3t", "3.15.3"),
        ("scripts/provision-ci.sh", "llvm-23.1.8", "llvm-23.1.7"),
        ("scripts/provision-ci.sh", "libclang1-22 python3-pip", "libclang1-23 python3-pip"),
        ("scripts/build-wheel-libpq.sh", "version=19.0", "version=18.7"),
        ("scripts/build-wheel-hiredis.sh", "sha256=f5", "sha256=f6"),
        ("scripts/ci-local.sh", "python_version=3.15.3", "python_version=3.15.2"),
        ("scripts/ci-local.sh", "postgres:18.7", "postgres:19.0"),
        (".devcontainer/Dockerfile", "3.14.11t", "3.14.11"),
        (".devcontainer/Dockerfile", "llvm-22/lib", "llvm-23/lib"),
        (".devcontainer/Dockerfile", "LIBURING_VERSION=2.15", "LIBURING_VERSION=2.16"),
        ("ci/ubuntu-26.04/Dockerfile", "@sha256:a8", "@sha256:b8"),
        (".github/workflows/ci.yml", 'python: "3.14.11"', 'python: "3.14.10"'),
        (".github/workflows/coverage.yml", "ubuntu-26.04", "ubuntu-latest"),
        (".github/workflows/pages.yml", "upload-pages-artifact@184", "upload-pages-artifact@284"),
        (".github/workflows/release.yml", 'free_threaded: "1"', 'free_threaded: "0"'),
        (".github/workflows/release.yml", "3.15.3-slim-trixie", "3.15.2-slim-trixie"),
        (".github/workflows/sanitizers.yml", "runner: ubuntu-24.04", "runner: ubuntu-26.04"),
        (".pre-commit-config.yaml", "v0.12.0.1", "v0.12.0.2"),
        (".pre-commit-config.yaml", "pyyaml==6.0.5", "pyyaml==6.0.4"),
    ],
)
def test_dependency_drift_fails(checkout: Path, name: str, old: str, new: str) -> None:
    path = checkout / name
    _replace(path, old, new)
    before = path.read_bytes()
    assert check(checkout)
    assert path.read_bytes() == before
