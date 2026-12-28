"""Whether this process may send: the ownership claim and the shadow switch.

One runner trades a Redis namespace, and a live book may be held back by an
operator. Both are read from Redis before anything goes out, and both fail
closed. The claim has no expiry and no automatic failover.
"""

from __future__ import annotations

import asyncio
import contextlib
import time
from uuid import uuid4

from qte_shared.instance import container_instance_token
from qte_shared.logging_setup import get_logger
from qte_strategy_engine.runner_context import SERVICE_NAME, RunnerContext, RunnerHooks
from qte_strategy_engine.settings import RunnerSettings

log = get_logger(__name__)

#: Seconds between two attempts to read an ownership claim that could not be read.
OWNERSHIP_REREAD_SECONDS = 1.0


class OwnershipGuard:
    """This runner's claim on the namespace, and the sink's shadow switch."""

    def __init__(
        self,
        context: RunnerContext,
        hooks: RunnerHooks,
        *,
        settings_for_runner: RunnerSettings,
    ) -> None:
        self._context = context
        self._hooks = hooks
        self._settings = settings_for_runner
        self.configured_shadow_mode = context.sink.shadow_mode
        #: Set only for a container's PID 1, whose stale claim is provably dead.
        self.instance_token = (
            container_instance_token(self._settings.instance_file)
            if self._settings.reclaim_own_claim
            else None
        )
        self.owner_id = f"{self.instance_token}:{uuid4()}" if self.instance_token else str(uuid4())
        self.acquired = False
        #: When the claim first could not be read, on the monotonic clock;
        #: ``None`` while it can. Shared by every caller waiting on it.
        self.unreadable_since: float | None = None

    async def acquire(self) -> None:
        """Claim the namespace, or take back this container's own stale claim.

        A held claim is refused, with one exception: a holder that carries this
        container's instance token is an earlier process of the container we
        are PID 1 of, so it is gone. Recovery after that runs exactly as on any
        other start — an ambiguous delivery still blocks its pair.
        """
        if await self._context.state.claim_runner(self.owner_id):
            self.acquired = True
            return
        if self.instance_token is not None and await self._context.state.reclaim_runner(
            self.instance_token, self.owner_id
        ):
            self.acquired = True
            log.warning(
                "Reclaimed the runner ownership left by an earlier process of this "
                "container owner_id=%s",
                self.owner_id,
            )
            with contextlib.suppress(Exception):
                await self._context.events.record_event(
                    service=SERVICE_NAME,
                    event="ownership_reclaimed",
                    level="WARNING",
                    payload={"owner_id": self.owner_id},
                )
            return
        holder = None
        with contextlib.suppress(Exception):
            holder = await self._context.state.runner_owner()
        # The audit trail is what an operator can alert on; never let it mask
        # the refusal itself.
        with contextlib.suppress(Exception):
            await self._context.events.record_event(
                service=SERVICE_NAME,
                event="ownership_refused",
                level="ERROR",
                payload={"holder": holder, "namespace": self._context.scope.namespace},
            )
        raise RuntimeError(
            "Runner ownership is already held in this Redis namespace "
            f"(namespace={self._context.scope.namespace}, holder={holder}). Stop the other runner; "
            "after an unclean exit verify it is gone, then run `qte-control owner clear` "
            "(make owner-clear) to remove the stale runner:owner key. Automatic failover "
            "is disabled."
        )

    async def refresh_shadow_mode(self) -> None:
        """Read the durable control before recovery and every new delivery.

        Missing state uses the configured default. Invalid/unreadable state
        fails closed, including when a control broadcast never reached us.
        """
        try:
            stored_mode = await self._context.state.get_flag("shadow_mode", None)
            if stored_mode is not None and not isinstance(stored_mode, bool):
                raise ValueError("Persisted shadow_mode must be a boolean")
        except Exception:
            self._context.sink.set_shadow_mode(True)
            raise
        effective_mode = (
            self._context.scope.is_paper
            or self._context.sink.force_shadow_mode
            or (self.configured_shadow_mode if stored_mode is None else stored_mode)
        )
        if self._context.sink.shadow_mode != effective_mode:
            self._context.sink.set_shadow_mode(effective_mode)

    async def live_delivery_paused(self) -> bool:
        await self._hooks.refresh_shadow_mode()
        return not self._context.scope.is_paper and self._context.sink.shadow_mode

    async def check_ownership(self) -> None:
        """Return only on a fresh reading that this process owns the book.

        Two answers are not that, and they are not the same one:

        * **The claim is not ours**, or the runner is stopping. Refused at once,
          and the runner stops: another process may be trading this book.
        * **The claim cannot be read.** The caller is held here, so nothing is
          decided or sent while it lasts, and the claim is read again every
          :data:`OWNERSHIP_REREAD_SECONDS`. The claim never expires, so an
          unreachable Redis cannot have handed it to another runner; waiting
          keeps a decision under way — an exit above all — that stopping would
          lose. Past ``QTE_RUNNER__OWNERSHIP_READ_GRACE`` the runner stops, and
          the read's own error is raised for the caller to classify.
        """
        while self.acquired and not self._context.stopping.is_set():
            try:
                owns_state = await self._context.state.owns_runner(self.owner_id)
                if owns_state and self.unreadable_since is not None:
                    # Undo the pause below from the stored switch, not from what
                    # the sink held before: an operator may have flipped it since.
                    await self._hooks.refresh_shadow_mode()
            except Exception as unreadable:  # noqa: BLE001 - bounded, and re-raised at the end
                if self._ownership_grace_is_over(unreadable):
                    raise
                with contextlib.suppress(TimeoutError):
                    await asyncio.wait_for(self._context.stopping.wait(), OWNERSHIP_REREAD_SECONDS)
                continue
            if not owns_state or self._context.stopping.is_set():
                break
            if self.unreadable_since is not None:
                log.info(
                    "Runner ownership confirmed again after %.1fs; deliveries resume "
                    "shadow_mode=%s",
                    time.monotonic() - self.unreadable_since,
                    self._context.sink.shadow_mode,
                )
                self.unreadable_since = None
            return
        self._context.sink.set_shadow_mode(True)
        self._hooks.request_stop()
        raise RuntimeError("Runner no longer owns the trading state")

    def _ownership_grace_is_over(self, unreadable: Exception) -> bool:
        """Pause deliveries over an unreadable claim; ``True`` once it lasted too long."""
        if not self._context.sink.shadow_mode:
            self._context.sink.set_shadow_mode(True)
        failed_at = time.monotonic()
        if self.unreadable_since is None:
            self.unreadable_since = failed_at
            log.warning(
                "Runner ownership cannot be read (%s: %s): holding every decision and "
                "delivery for up to %gs",
                type(unreadable).__name__,
                unreadable,
                self._settings.ownership_read_grace,
            )
        unreadable_for = failed_at - self.unreadable_since
        if unreadable_for < self._settings.ownership_read_grace:
            return False
        log.error(
            "Runner ownership could not be read for %.0fs, past "
            "QTE_RUNNER__OWNERSHIP_READ_GRACE: stopping",
            unreadable_for,
        )
        self._hooks.request_stop()
        return True
