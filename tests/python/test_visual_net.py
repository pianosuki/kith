"""Network thread lifecycle for the visual client without a window."""

from __future__ import annotations

import asyncio
import threading
from unittest.mock import create_autospec

from kith._agent.server_control import ServerControlClient
from kith.examples.visual._net import NetClient, NetThread


def test_network_thread_closes_client_and_control() -> None:
    """Stopping the window drains the status poll before releasing either client."""
    polling = threading.Event()
    closed: list[str] = []

    async def poll() -> None:
        polling.set()
        try:
            await asyncio.Event().wait()
        finally:
            closed.append("poll")

    client = create_autospec(NetClient, instance=True)
    client._control = create_autospec(ServerControlClient, instance=True)
    client._poll_status.side_effect = poll
    client.stop.side_effect = lambda: closed.append("client")
    client._control.close.side_effect = lambda: closed.append("control")
    network = NetThread(client)
    network.start()
    try:
        assert polling.wait(timeout=5.0)
    finally:
        network.stop()
    assert not network._thread.is_alive()
    assert network._loop.is_closed()
    assert closed == ["poll", "client", "control"]
