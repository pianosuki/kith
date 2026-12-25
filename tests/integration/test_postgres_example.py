"""Integration test: the postgres example's save/load cycle end-to-end.

Boots the example's :class:`~examples.postgres.server.PostgresServer` —
the embedded topology plus the out-of-band db pool on its standalone
reactor — against the live dev Postgres and drives the control-plane
persistence cycle: login, move, save, move away, load. The load must
restore the saved position, which proves the pool-only reactor delivered
the reply callbacks: a dead pump times the save out and every subsequent
db exec returns ``KITH_EBUSY`` (the keepalive timer in the example exists
to keep that reactor's run loop alive between query bursts).
"""

from __future__ import annotations

import json
import threading
import time
import urllib.request
from collections.abc import Iterator
from typing import Any, cast
from urllib.error import HTTPError

import pytest
from _control_http import open_control
from _helpers import needs_build
from _postgres import isolated_schema
from examples.postgres.server import PostgresServer


pytestmark = pytest.mark.xdist_group("postgres")


def _post(base: str, path: str, body: dict[str, object]) -> tuple[int, dict[str, Any]]:
    req = urllib.request.Request(
        base + path,
        data=json.dumps(body).encode("utf-8"),
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    with open_control(req, timeout=15.0) as resp:
        return resp.status, cast("dict[str, Any]", json.loads(resp.read().decode("utf-8")))


def _get(base: str, path: str) -> tuple[int, dict[str, Any]]:
    with open_control(base + path, timeout=15.0) as resp:
        return resp.status, cast("dict[str, Any]", json.loads(resp.read().decode("utf-8")))


@pytest.fixture
def persisted_state() -> Iterator[str]:
    """Provision the example's operator-owned table in an isolated namespace."""
    with isolated_schema(game_state=True) as name:
        yield name


@needs_build
class TestPostgresExamplePersistence:
    def test_save_and_load_round_trip(self, persisted_state: str) -> None:
        server = PostgresServer()
        facade, _, control_port = server.start()
        run_thread = threading.Thread(target=facade.run, daemon=True)
        run_thread.start()
        try:
            base = f"http://127.0.0.1:{control_port}"
            # The control plane answering proves the server reached RUNNING
            # before the persistence cycle starts.
            deadline = time.monotonic() + 10.0
            while True:
                try:
                    _get(base, "/query_state")
                    break
                except HTTPError:
                    raise
                except OSError:
                    if time.monotonic() > deadline:
                        raise
                    time.sleep(0.05)

            status, body = _post(base, "/login", {"principal_id": 9042})
            assert status == 200
            actor_id = int(body["actor_id"])

            with pytest.raises(HTTPError) as missing:
                _get(base, f"/load?actor_id={actor_id}")
            assert missing.value.code == 404
            assert missing.value.closed
            assert "no saved state" in missing.value.__notes__[0]

            _, saved = _post(
                base,
                "/move",
                {"actor_id": actor_id, "move_x": 32767, "move_y": 16383},
            )
            saved_position = (saved["pos_x"], saved["pos_y"])

            status, body = _post(base, "/save", {"actor_id": actor_id})
            assert status == 200, f"save failed: {body}"
            assert body["saved"] is True

            # Move away from the saved state so the load's teleport is
            # observable rather than a no-op on an unmoved actor.
            _, drifted = _post(
                base,
                "/move",
                {"actor_id": actor_id, "move_x": -65534, "move_y": -32766},
            )
            assert (drifted["pos_x"], drifted["pos_y"]) != saved_position

            status, body = _get(base, f"/load?actor_id={actor_id}")
            assert status == 200, f"load failed: {body}"
            assert (body["pos_x"], body["pos_y"]) == saved_position
        finally:
            facade.shutdown()
            run_thread.join(timeout=5.0)
            server.stop()
