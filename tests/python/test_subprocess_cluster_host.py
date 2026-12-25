"""Subprocess cluster lifecycle checks using real child exit statuses and signals."""

from __future__ import annotations

import asyncio
import select
import signal
import subprocess
import sys

import pytest
from tools.agent import dual_driver
from tools.agent import subprocess_cluster_host as host
from tools.agent.load_harness import SMOKE_DISTRIBUTED, run_profile
from tools.agent.proc_sampler import ProcSampler


_READY = """\
import os
import signal
import sys

signal.alarm(30)
signal.pthread_sigmask(signal.SIG_SETMASK, {signal.SIGINT})
print("embedded: gateway=12345 control=12346", flush=True)
"""
_STOP = _READY + "signal.sigwait({signal.SIGINT})\n"


def test_clean_shutdown_reaps_all_children(monkeypatch: pytest.MonkeyPatch) -> None:
    children = _servers(monkeypatch, _STOP, _STOP)
    orch = host.subprocess_cluster_factory()()
    asyncio.run(orch.shutdown())
    _assert_reaped(children, [0, 0])


@pytest.mark.parametrize("status", [0, 23])
def test_early_exit_fails_even_when_clean(monkeypatch: pytest.MonkeyPatch, status: int) -> None:
    children = _servers(monkeypatch, _READY + f"sys.exit({status})", _STOP)
    orch = host.subprocess_cluster_factory()()
    assert children[0].wait(timeout=10) == status
    with pytest.raises(ExceptionGroup) as failure:
        asyncio.run(orch.shutdown())
    _assert_reaped(children, [status, 0])
    assert failure.group_contains(
        RuntimeError, match=rf"instance-0.*pid={children[0].pid}.*before shutdown.*exit {status}"
    )


def test_shutdown_reports_each_failure_and_reaps_peers(
    monkeypatch: pytest.MonkeyPatch, capfd: pytest.CaptureFixture[str]
) -> None:
    children = _servers(
        monkeypatch,
        _STOP + 'print("child diagnostic", file=sys.stderr)\nsys.exit(31)',
        _STOP + "os.kill(os.getpid(), signal.SIGTERM)",
        _STOP,
    )
    orch = host.subprocess_cluster_factory(instance_count=3)()
    with pytest.raises(ExceptionGroup) as failure:
        asyncio.run(orch.shutdown())
    _assert_reaped(children, [31, -signal.SIGTERM, 0])
    assert failure.group_contains(RuntimeError, match="instance-0.*exit 31")
    assert failure.group_contains(RuntimeError, match="instance-1.*SIGTERM")
    assert "child diagnostic" in capfd.readouterr().err


def test_forced_shutdown_fails(monkeypatch: pytest.MonkeyPatch) -> None:
    children = _servers(monkeypatch, _READY + "signal.pause()")
    orch = host.subprocess_cluster_factory(instance_count=1)()
    monkeypatch.setattr(host, "_SHUTDOWN_GRACE_S", 0.0)
    with pytest.raises(ExceptionGroup) as failure:
        asyncio.run(orch.shutdown())
    _assert_reaped(children, [-signal.SIGKILL])
    assert failure.group_contains(RuntimeError, match="instance-0.*timed out.*SIGKILL")


def test_boot_failure_preserves_handshake_and_cleanup_errors(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    children = _servers(
        monkeypatch, _STOP + "sys.exit(41)", 'import sys\nprint("boot failed")\nsys.exit(42)'
    )
    with pytest.raises(RuntimeError, match="boot failed") as failure:
        host.subprocess_cluster_factory()()
    _assert_reaped(children, [41, 42])
    assert any("instance-0" in n and "exit 41" in n for n in failure.value.__notes__)
    assert any("instance-1" in n and "exit 42" in n for n in failure.value.__notes__)


def test_incomplete_handshake_cannot_block_past_deadline() -> None:
    script = 'import signal\nsignal.alarm(10)\nprint("partial", end="", flush=True)\nsignal.pause()'
    with subprocess.Popen([sys.executable, "-c", script], stdout=subprocess.PIPE) as proc:
        try:
            assert proc.stdout is not None
            assert select.select([proc.stdout], [], [], 10)[0]
            with pytest.raises(RuntimeError, match="timed out") as failure:
                host._await_handshake(proc, 0.1)
            assert "partial" in str(failure.value)
            assert proc.poll() is None
        finally:
            proc.kill()


def test_sampler_failure_keeps_primary_error_and_reaps_cluster(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    children = _servers(monkeypatch, _STOP + "sys.exit(51)", _STOP)
    primary = OSError("sampler unavailable")

    def fail_sampler(targets: object) -> None:
        raise primary

    monkeypatch.setattr(ProcSampler, "start", staticmethod(fail_sampler))
    with pytest.raises(OSError, match="sampler unavailable") as failure:
        asyncio.run(run_profile(SMOKE_DISTRIBUTED, host.subprocess_cluster_factory()))
    assert failure.value is primary
    _assert_reaped(children, [51, 0])
    assert "exit 51" in primary.__notes__[0]


def test_driver_failure_keeps_primary_error_and_reaps_cluster(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    workers: list[subprocess.Popen[str]] = []
    children = _servers(monkeypatch, _STOP, _STOP + "sys.exit(52)", workers=workers)
    with pytest.raises(ValueError, match="driver unavailable") as failure:
        asyncio.run(
            dual_driver.run_dual_drivers(
                SMOKE_DISTRIBUTED,
                python_workers=0,
                delivery_strategy=None,
                instance_count=2,
                server_affinity=None,
                stagger_ms=0,
                proc_trace_output=None,
                invocation=None,
            )
        )
    _assert_reaped(children, [0, 52])
    assert workers[0].returncode == -signal.SIGKILL
    assert workers[0].stderr is not None and workers[0].stderr.closed
    assert "exit 52" in failure.value.__notes__[0]


def _servers(
    monkeypatch: pytest.MonkeyPatch,
    *scripts: str,
    workers: list[subprocess.Popen[str]] | None = None,
) -> list[subprocess.Popen[bytes]]:
    """Substitute child programs while retaining the host's pipes and signal handling."""
    children: list[subprocess.Popen[bytes]] = []
    popen = subprocess.Popen

    def spawn(
        cmd: list[str], *, stdout: int, stderr: int | None, text: bool, env: dict[str, str]
    ) -> subprocess.Popen[bytes] | subprocess.Popen[str]:
        if text:
            assert workers is not None
            if workers:
                raise ValueError("driver unavailable")
            worker = popen(
                [sys.executable, "-c", "import signal; signal.alarm(30); signal.pause()"],
                stdout=stdout,
                stderr=stderr,
                text=True,
                env=env,
            )
            workers.append(worker)
            return worker
        child = popen(
            [sys.executable, "-c", scripts[len(children)]],
            stdout=stdout,
            stderr=stderr,
            text=False,
            env=env,
        )
        children.append(child)
        return child

    monkeypatch.setattr(subprocess, "Popen", spawn)
    return children


def _assert_reaped(children: list[subprocess.Popen[bytes]], statuses: list[int]) -> None:
    assert [child.returncode for child in children] == statuses
    assert all(child.stdout is not None and child.stdout.closed for child in children)
