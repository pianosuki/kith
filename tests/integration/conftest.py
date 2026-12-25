"""Shared fixtures for integration tests.

The shared helpers (ClientEngine, data types, constants) live in
``_helpers.py`` so both the test files and this conftest can import them
through the ``pythonpath`` entry that includes ``tests/integration``.
"""

from __future__ import annotations

import os
from collections.abc import Callable, Iterator

import pytest
from _helpers import ClientEngine
from _postgres import is_postgres_test, isolated_schema

from kith._bridge import Bridge, load, reset
from kith._generated import configure as configure_all


@pytest.fixture(autouse=True)
def _isolate_bridge(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    """Pin the framework and AHC library search at the debug build dir.

    Resets the bridge singleton around every test so one test's loaded
    bridge never leaks into the next.
    """
    from _helpers import _BUILD_DEBUG

    monkeypatch.setenv("KITH_LIB", str(_BUILD_DEBUG))
    monkeypatch.setenv("KITH_PROTO_LIB", str(_BUILD_DEBUG / "libkith_proto.so.1"))
    monkeypatch.setenv("KITH_CLIENT_LIB", str(_BUILD_DEBUG / "libkith_client.so.1"))
    reset()
    yield
    reset()


@pytest.fixture
def bridge() -> Iterator[Bridge]:
    """Load and configure the bridge for the current test."""
    loaded = load()
    configure_all(loaded)
    yield loaded


@pytest.fixture
def make_client(bridge: Bridge) -> Iterator[Callable[..., ClientEngine]]:
    """Factory for :class:`ClientEngine` instances; closes unclosed engines after the test.

    Every engine is closed even when one engine's ``close`` raises; the
    first failure is re-raised after the loop so the error still fails
    the test.
    """
    instances: list[ClientEngine] = []

    def _make(
        proto_handle: object,
        *,
        ping_type_id: int = 0,
        pong_type_id: int = 0,
        ping_interval_ms: int = 0,
    ) -> ClientEngine:
        engine = ClientEngine(
            bridge,
            proto_handle,
            ping_type_id=ping_type_id,
            pong_type_id=pong_type_id,
            ping_interval_ms=ping_interval_ms,
        )
        instances.append(engine)
        return engine

    yield _make
    first_error: Exception | None = None
    for engine in instances:
        try:
            engine.close()
        except Exception as exc:
            first_error = first_error or exc
    if first_error is not None:
        raise first_error


@pytest.fixture
def pg_schema() -> Iterator[str]:
    """Keep each live database test independent of worker and invocation order."""
    with isolated_schema() as name:
        yield name


def pytest_collection_finish(session: pytest.Session) -> None:
    """Require group scheduling only when parallel workers collect Postgres tests."""
    config = session.config
    if not hasattr(config, "workerinput") or int(os.environ["PYTEST_XDIST_WORKER_COUNT"]) < 2:
        return
    # xdist resets dist to "no" on workers and preserves the grouping flag separately.
    if config.getoption("loadgroup", False):
        return
    if any(is_postgres_test(item) for item in session.items):
        raise pytest.UsageError("parallel Postgres tests require --dist loadgroup")
