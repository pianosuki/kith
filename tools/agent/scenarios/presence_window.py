"""Presence window scenario.

Two clients start co-located (same cell) and confirm mutual visibility.
One client is then teleported into a separate cell outside the other's
subscription window — both views withdraw the other — and teleported back —
both views restore it. Each client observes the withdrawal membership
event before a common absence window checks both streams for new state
records, and the restore is asserted as a new state record on both streams
after a baseline snapshot, pinning the cell-scoped publish contract at a
subscription-window boundary in both directions.

The observer (alpha) stays at the origin while the mover (beta) is
teleported across the boundary; the mover's own subscription window
relocates with it, so both directions of presence withdraw and restore.

Actor ids are pinned against the server's binding map at the guard step:
the alpha and beta constants hold only when the server allocated the
first two principals as the fresh-server convention does, and a warm
server fails the guard loudly instead of mismatching actors silently.
The cell size is one tile (``1 << 16`` Q16.16 units) and the subscription
radius is 1, so 16 tiles away is well outside the neighborhood.
"""

from __future__ import annotations

import asyncio

from examples.spatial import messages
from examples.spatial.client import actor_state_for, membership_event_for

from tools.agent.ahc import ClientEvent
from tools.agent.assertions import (
    assert_event,
    assert_new_event,
    assert_no_event,
    assert_state_predicate,
)
from tools.agent.scenario import Scenario, ScenarioContext, step
from tools.agent.scenarios._support import assert_bound_actor


__all__ = ["PresenceWindow"]


_CLIENT_ALPHA = "alpha"
_CLIENT_BETA = "beta"

_ACTOR_ALPHA: int = 1
_ACTOR_BETA: int = 2

_APART_X: int = 16 << 16


class PresenceWindow(Scenario):
    """Assert presence withdraws across a window boundary and restores on return."""

    scenario_name = "presence_window"

    connect_timeout_s: float = 30.0
    no_event_window_s: float = 1.5
    event_timeout_s: float = 10.0
    binding_timeout_s: float = 10.0

    def build(self, ctx: ScenarioContext) -> None:
        del ctx
        self.client(_CLIENT_ALPHA).connect()
        self.client(_CLIENT_BETA).connect()
        self._alpha_baseline: set[ClientEvent] = set()
        self._beta_baseline: set[ClientEvent] = set()

    @step
    async def assert_both_connected(self, ctx: ScenarioContext) -> None:
        await assert_state_predicate(
            ctx, _CLIENT_ALPHA, lambda s: s.connected, timeout_s=self.connect_timeout_s
        )
        await assert_state_predicate(
            ctx, _CLIENT_BETA, lambda s: s.connected, timeout_s=self.connect_timeout_s
        )

    @step
    async def assert_bound_actors(self, ctx: ScenarioContext) -> None:
        await assert_bound_actor(ctx, _CLIENT_ALPHA, _ACTOR_ALPHA, timeout_s=self.binding_timeout_s)
        await assert_bound_actor(ctx, _CLIENT_BETA, _ACTOR_BETA, timeout_s=self.binding_timeout_s)

    @step
    async def assert_initial_presence(self, ctx: ScenarioContext) -> None:
        await assert_event(
            ctx,
            _CLIENT_ALPHA,
            messages.ACTOR_STATE_TYPE,
            actor_state_for(_ACTOR_BETA),
            timeout_s=self.event_timeout_s,
        )
        await assert_event(
            ctx,
            _CLIENT_BETA,
            messages.ACTOR_STATE_TYPE,
            actor_state_for(_ACTOR_ALPHA),
            timeout_s=self.event_timeout_s,
        )

    @step
    async def teleport_apart(self, ctx: ScenarioContext) -> None:
        await ctx.server_command(
            "/teleport",
            {"actor_id": _ACTOR_BETA, "pos_x": _APART_X, "pos_y": 0},
        )

    @step
    async def assert_no_presence_while_apart(self, ctx: ScenarioContext) -> None:
        # The withdrawal membership records are the observable convergence
        # boundary: each view has dropped the other before either stream is
        # observed for new state records.
        await assert_event(
            ctx,
            _CLIENT_ALPHA,
            messages.ACTOR_STATE_TYPE,
            membership_event_for(_ACTOR_BETA),
            timeout_s=self.event_timeout_s,
        )
        await assert_event(
            ctx,
            _CLIENT_BETA,
            messages.ACTOR_STATE_TYPE,
            membership_event_for(_ACTOR_ALPHA),
            timeout_s=self.event_timeout_s,
        )
        alpha_baseline = set(await ctx.events(_CLIENT_ALPHA))
        beta_baseline = set(await ctx.events(_CLIENT_BETA))
        results = await asyncio.gather(
            assert_no_event(
                ctx,
                _CLIENT_ALPHA,
                messages.ACTOR_STATE_TYPE,
                actor_state_for(_ACTOR_BETA),
                window_s=self.no_event_window_s,
                baseline=alpha_baseline,
            ),
            assert_no_event(
                ctx,
                _CLIENT_BETA,
                messages.ACTOR_STATE_TYPE,
                actor_state_for(_ACTOR_ALPHA),
                window_s=self.no_event_window_s,
                baseline=beta_baseline,
            ),
            return_exceptions=True,
        )
        for result in results:
            if isinstance(result, BaseException):
                raise result

    @step
    async def teleport_together(self, ctx: ScenarioContext) -> None:
        self._alpha_baseline = set(await ctx.events(_CLIENT_ALPHA))
        self._beta_baseline = set(await ctx.events(_CLIENT_BETA))
        await ctx.server_command(
            "/teleport",
            {"actor_id": _ACTOR_BETA, "pos_x": 0, "pos_y": 0},
        )

    @step
    async def assert_presence_restored(self, ctx: ScenarioContext) -> None:
        await assert_new_event(
            ctx,
            _CLIENT_ALPHA,
            messages.ACTOR_STATE_TYPE,
            actor_state_for(_ACTOR_BETA),
            baseline=self._alpha_baseline,
            timeout_s=self.event_timeout_s,
        )
        await assert_new_event(
            ctx,
            _CLIENT_BETA,
            messages.ACTOR_STATE_TYPE,
            actor_state_for(_ACTOR_ALPHA),
            baseline=self._beta_baseline,
            timeout_s=self.event_timeout_s,
        )
