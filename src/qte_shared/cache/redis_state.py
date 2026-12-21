"""Hot state in Redis: last tick, recent candles, per-strategy cycle ids.

This is the state that must survive a container restart but is far too hot for
Postgres — the strategy runner rebuilds its warm-up window from here on boot
instead of replaying history over the network. Redis runs with AOF on
(``docker-compose.yml``) so a restart loses at most the last write, not the
whole book.

Postgres stays the audit trail; nothing here is a system of record.
"""

from __future__ import annotations

import json
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

import redis.asyncio as redis

from qte_shared.config import settings
from qte_shared.logging_setup import get_logger
from qte_shared.models import Candle, OpenPosition, Tick
from qte_shared.state_scope import stamp_in_scope
from qte_shared.timeframes import CLOCK_TOLERANCE

log = get_logger(__name__)

#: Undeliverable outbox candles kept for an operator to read; older ones are trimmed.
DEAD_LETTER_LIMIT = 1000


@dataclass(frozen=True, slots=True)
class StagedCandle:
    """One candle outbox entry: the bytes as stored, and what they decode to.

    The bytes are kept because acknowledging a published batch compares them
    against the list's head rather than trusting a count — see
    :data:`ACK_PENDING_CANDLES`. Re-serialising the candle would compare a
    value this process produced against one another process stored, which is a
    guess about field order; the stored bytes are not a guess.
    """

    stored: str
    candle: Candle | None


STAGE_CLOSED_CANDLE = """
local previous = redis.call('GET', KEYS[4])
if previous and tonumber(previous) >= tonumber(ARGV[2]) then return 0 end
local history_type = redis.call('TYPE', KEYS[1]).ok
local outbox_type = redis.call('TYPE', KEYS[2]).ok
if (history_type ~= 'none' and history_type ~= 'list') or
   (outbox_type ~= 'none' and outbox_type ~= 'list') then
    return redis.error_reply('Candle history and outbox must be lists')
end
local opened = redis.call('GET', KEYS[3])
local remove_open = false
if opened then
    local decoded, stored = pcall(cjson.decode, opened)
    if not decoded or type(stored) ~= 'table' then
        return redis.error_reply('Open candle must contain valid JSON')
    end
    local candle = cjson.decode(ARGV[1])
    remove_open = stored.open_time == candle.open_time
end
redis.call('RPUSH', KEYS[1], ARGV[1])
redis.call('LTRIM', KEYS[1], -tonumber(ARGV[3]), -1)
if tonumber(ARGV[4]) > 0 then redis.call('EXPIRE', KEYS[1], ARGV[4]) end
redis.call('RPUSH', KEYS[2], ARGV[1])
redis.call('SET', KEYS[4], ARGV[2])
if remove_open then redis.call('DEL', KEYS[3]) end
return 1
"""


#: Remove the staged closes a drain has just published, but only while they are
#: still the entries it published.
#:
#: The drain reads a batch, publishes it, then removes it, and only its own
#: process-local lock keeps a second drain out of that window. A second
#: *process* — one ingestion too many on a namespace — is not kept out by that
#: lock, and a positional ``LTRIM`` by count would then remove entries nobody
#: published: both drains trim the same length, so the second trim eats the
#: batch behind the first. Those closes can never be staged again, because
#: :data:`STAGE_CLOSED_CANDLE`'s watermark has already passed them.
#:
#: So the entries are compared, byte for byte, against the ones that went out
#: before anything is removed. The bytes are the ones ``LRANGE`` returned, kept
#: rather than re-serialised, so a mismatch means the list really did change.
#: Nothing removed means the batch is published again on the next drain, which
#: the runner drops by candle open time.
ACK_PENDING_CANDLES = """
local wanted = tonumber(ARGV[1])
local staged = redis.call('LRANGE', KEYS[1], 0, wanted - 1)
if #staged ~= wanted then return -1 end
for index = 1, wanted do
    if staged[index] ~= ARGV[index + 1] then return -1 end
end
redis.call('LTRIM', KEYS[1], wanted, -1)
return wanted
"""


#: Move the outbox head to the dead-letter list and cap that list, in one step.
#:
#: Two commands left a crash between them able to grow the dead-letter list past
#: its cap until the next quarantine trimmed it.
QUARANTINE_PENDING_CANDLE = """
local moved = redis.call('LMOVE', KEYS[1], KEYS[2], 'LEFT', 'RIGHT')
if not moved then return 0 end
redis.call('LTRIM', KEYS[2], -tonumber(ARGV[1]), -1)
return 1
"""


#: Swap a merged candle window in, but only if the live path has not staged a
#: close since it was read.
#:
#: The ordering is decided in Python, where ``open_time`` is a real datetime;
#: Lua only swaps. That split is deliberate — stored bars carry their open time
#: as an ISO-8601 string, and sorting those lexicographically inside Redis would
#: be a guess about the serialiser's width, not a comparison.
#:
#: What it guards against is the one other writer of this list: a live close
#: landing between the read and the rewrite, which a blind rewrite would drop.
#: The staging watermark is the right token to check, because that writer always
#: moves it. Checking the list's length instead would not work — pushing a bar
#: onto an already-trimmed list leaves the length unchanged.
MERGE_HISTORY_CANDLES = """
local history_type = redis.call('TYPE', KEYS[1]).ok
if history_type ~= 'none' and history_type ~= 'list' then
    return redis.error_reply('Candle history must be a list')
end
local staged = redis.call('GET', KEYS[2])
if staged == false then staged = '' end
if staged ~= ARGV[1] then return -1 end
redis.call('DEL', KEYS[1])
-- One RPUSH per bar rather than `unpack(ARGV, 5)`: a full window is thousands
-- of entries and Lua's stack is not.
for index = 5, #ARGV do
    redis.call('RPUSH', KEYS[1], ARGV[index])
end
redis.call('LTRIM', KEYS[1], -tonumber(ARGV[2]), -1)
if tonumber(ARGV[3]) > 0 then redis.call('EXPIRE', KEYS[1], ARGV[3]) end
redis.call('SET', KEYS[2], ARGV[4])
return redis.call('LLEN', KEYS[1])
"""


class RedisState:
    """Namespaced async Redis accessor. One instance per service."""

    def __init__(self, url: str | None = None, prefix: str | None = None) -> None:
        self._url = url or settings.redis.url
        self._scope = settings.state_scope
        self._prefix = f"{prefix or settings.redis.key_prefix}:{self._scope.namespace}"
        self._client: redis.Redis | None = None

    @property
    def client(self) -> redis.Redis:
        if self._client is None:
            raise RuntimeError("Redis is not connected — call connect() first")
        return self._client

    async def connect(self) -> None:
        if self._client is not None:
            return
        self._client = redis.from_url(
            self._url,
            decode_responses=True,
            protocol=settings.redis.resp_protocol,
            socket_timeout=settings.redis.socket_timeout,
            socket_connect_timeout=settings.redis.socket_connect_timeout,
            socket_keepalive=True,
            health_check_interval=settings.redis.health_check_interval,
            retry_on_timeout=True,
        )
        await self._client.ping()
        log.info("Redis connected url=%s prefix=%s", self._url, self._prefix)

    async def close(self) -> None:
        if self._client is not None:
            await self._client.aclose()
            self._client = None

    def key(self, *parts: str) -> str:
        return ":".join((self._prefix, *parts))

    # ── Service ownership ─────────────────────────────────────────────
    #
    # One writer per service per state namespace. The runner claims ``runner``
    # because two runners trading one book is a disaster; ingestion claims
    # ``ingestion`` because two of them share a candle outbox whose drain is
    # only serialised inside a process — see ``IngestionService.start``.

    async def claim_service(self, service: str, owner_id: str) -> bool:
        """Allow one *service* process per state namespace, with no lease expiry.

        A paused process must not outlive a lease and resume alongside a new
        writer. After an unclean exit an operator must first stop that process
        and explicitly remove the stale ownership key before restarting.
        """
        return bool(await self.client.set(self.key(service, "owner"), owner_id, nx=True))

    async def reclaim_service(self, service: str, instance_token: str, owner_id: str) -> bool:
        """Replace a claim left by an earlier process of the same container.

        The caller must be that container's PID 1: its PID namespace died with
        the previous PID 1, so a holder carrying this instance token cannot
        still be running. Any other holder is left alone, and the claim still
        never expires.
        """
        return bool(
            await self.client.eval(
                "local holder = redis.call('GET', KEYS[1]) "
                "if holder and string.sub(holder, 1, string.len(ARGV[1])) == ARGV[1] then "
                "redis.call('SET', KEYS[1], ARGV[2]) return 1 else return 0 end",
                1,
                self.key(service, "owner"),
                f"{instance_token}:",
                owner_id,
            )
        )

    async def service_owner(self, service: str) -> str | None:
        """The current claim's holder, for the operator and the refusal message."""
        return await self.client.get(self.key(service, "owner"))

    async def owns_service(self, service: str, owner_id: str) -> bool:
        return await self.client.get(self.key(service, "owner")) == owner_id

    async def release_service(self, service: str, owner_id: str) -> bool:
        """Release only our own claim, never a replacement process's claim."""
        return bool(
            await self.client.eval(
                "if redis.call('GET', KEYS[1]) == ARGV[1] then "
                "return redis.call('DEL', KEYS[1]) else return 0 end",
                1,
                self.key(service, "owner"),
                owner_id,
            )
        )

    # The runner's own claim, named for its caller. The key is unchanged, so a
    # runner upgraded in place keeps the claim it already holds.

    async def claim_runner(self, owner_id: str) -> bool:
        return await self.claim_service("runner", owner_id)

    async def reclaim_runner(self, instance_token: str, owner_id: str) -> bool:
        return await self.reclaim_service("runner", instance_token, owner_id)

    async def runner_owner(self) -> str | None:
        return await self.service_owner("runner")

    async def owns_runner(self, owner_id: str) -> bool:
        return await self.owns_service("runner", owner_id)

    async def release_runner(self, owner_id: str) -> bool:
        return await self.release_service("runner", owner_id)

    # ── Ticks ─────────────────────────────────────────────────────────

    async def set_last_tick(self, tick: Tick) -> None:
        tick = stamp_in_scope(tick, self._scope)
        await self.client.set(self.key("tick", tick.symbol), tick.model_dump_json())

    async def get_last_tick(self, symbol: str) -> Tick | None:
        raw = await self.client.get(self.key("tick", symbol))
        if not raw:
            return None
        tick = Tick.model_validate_json(raw)
        if not self._scope.accepts(tick.origin):
            return None
        if tick.ts.tzinfo is None or (
            not tick.origin.synthetic and tick.ts > datetime.now(UTC) + CLOCK_TOLERANCE
        ):
            return None
        return tick

    async def discard_last_tick(self, symbol: str) -> None:
        await self.client.delete(self.key("tick", symbol))

    # ── Candles ───────────────────────────────────────────────────────

    async def push_candle(self, candle: Candle, max_len: int | None = None) -> None:
        """Append a closed candle to its capped history list.

        Newest is pushed on the right and the list trimmed from the left, so
        :meth:`get_candles` can return oldest-first without reversing.
        """
        candle = stamp_in_scope(candle, self._scope)
        limit = max_len or settings.redis.candle_history
        key = self.key("candles", candle.symbol, candle.timeframe)
        pipe = self.client.pipeline()
        pipe.rpush(key, candle.model_dump_json())
        pipe.ltrim(key, -limit, -1)
        if settings.redis.ttl_seconds:
            pipe.expire(key, settings.redis.ttl_seconds)
        await pipe.execute()

    async def stage_closed_candle(self, candle: Candle, max_len: int | None = None) -> None:
        """Persist and enqueue a close atomically, once per series/open time.

        The resampler has already retired the bucket by the time this is
        called.  If NATS is unavailable, the queue is therefore the only place
        from which the event can be replayed.  Keeping the history write and
        queue append in one transaction also prevents a restart from seeing a
        candle in one representation but not the other.
        """
        candle = stamp_in_scope(candle, self._scope)
        await self.client.eval(
            STAGE_CLOSED_CANDLE,
            4,
            self.key("candles", candle.symbol, candle.timeframe),
            self.key("outbox", "candles"),
            self.key("open_candle", candle.symbol, candle.timeframe),
            self.key("staged", candle.symbol, candle.timeframe),
            candle.model_dump_json(),
            candle.open_time.timestamp(),
            max_len or settings.redis.candle_history,
            settings.redis.ttl_seconds,
        )

    async def peek_pending_candle(self) -> Candle | None:
        """Oldest closed candle whose NATS event has not been acknowledged."""
        raw = await self.client.lindex(self.key("outbox", "candles"), 0)
        return Candle.model_validate_json(raw) if raw else None

    async def ack_pending_candle(self) -> None:
        """Remove the oldest candle after its Core NATS publish succeeds."""
        await self.client.lpop(self.key("outbox", "candles"))

    async def pending_candle_batch(self, batch_limit: int) -> list[StagedCandle]:
        """The oldest *batch_limit* staged closes, oldest first.

        Each entry carries the bytes as stored as well as the candle they decode
        to, because :meth:`ack_pending_candles` removes an entry only while
        those bytes are still at the head. A :attr:`StagedCandle.candle` of
        ``None`` stands for an entry that does not decode.

        A batch rather than one at a time so the drain can publish them all and
        confirm the lot with one server round trip. Nothing is removed here.

        A *batch_limit* of zero or less reads nothing. Passing it straight to
        ``LRANGE`` would ask for ``0..-1``, which is Redis for *every* element.
        """
        if batch_limit <= 0:
            return []
        raw_entries = await self.client.lrange(self.key("outbox", "candles"), 0, batch_limit - 1)
        staged: list[StagedCandle] = []
        for raw_entry in raw_entries:
            try:
                candle = Candle.model_validate_json(raw_entry)
            except ValueError:
                candle = None
            staged.append(StagedCandle(stored=raw_entry, candle=candle))
        return staged

    async def ack_pending_candles(self, published: Sequence[StagedCandle]) -> bool:
        """Remove *published* from the head, and say whether it was removed.

        ``False`` means the head is no longer what was published, so nothing was
        removed: another writer reached the outbox between the read and here —
        on a healthy namespace, one ingestion process too many. The batch goes
        out again on the next drain rather than being acknowledged unpublished.
        See :data:`ACK_PENDING_CANDLES`.
        """
        if not published:
            return True
        removed = int(
            await self.client.eval(
                ACK_PENDING_CANDLES,
                1,
                self.key("outbox", "candles"),
                len(published),
                *[entry.stored for entry in published],
            )
        )
        return removed >= 0

    async def quarantine_pending_candle(self) -> None:
        """Move the oldest staged candle to the dead-letter list.

        For a head the drain can never publish — it does not decode, or it
        belongs to another state scope. Left in place it would stop every later
        candle, for every symbol, behind it. Moved rather than deleted, so an
        operator can still read what it was; the list keeps the newest
        :data:`DEAD_LETTER_LIMIT` entries.
        """
        await self.client.eval(
            QUARANTINE_PENDING_CANDLE,
            2,
            self.key("outbox", "candles"),
            self.key("outbox", "candles", "dead"),
            DEAD_LETTER_LIMIT,
        )

    async def get_candles(self, symbol: str, timeframe: str, count: int = 0) -> list[Candle]:
        """Oldest-first history; ``count=0`` returns everything stored."""
        key = self.key("candles", symbol, timeframe)
        start = -count if count else 0
        raw = await self.client.lrange(key, start, -1)
        return [Candle.model_validate_json(item) for item in raw]

    async def count_candles(self, symbol: str, timeframe: str) -> int:
        """How many bars the history list holds, without decoding any of them."""
        return int(await self.client.llen(self.key("candles", symbol, timeframe)))

    async def replace_candles(
        self, symbol: str, timeframe: str, candles: list[Candle], max_len: int | None = None
    ) -> int:
        """Rewrite the whole history list, oldest first, in one transaction.

        Warm-up backfill cannot use :meth:`push_candle`: appending historical
        bars to a list that already ends at *now* would leave the newest bar in
        the middle, and the runner reads the tail as its most recent window. So
        the merged series is written whole, and a reader either sees the old
        list or the new one -- never a half-filled key.
        """
        if not candles:
            return 0
        limit = max_len or settings.redis.candle_history
        retained = [stamp_in_scope(candle, self._scope) for candle in candles[-limit:]]
        key = self.key("candles", symbol, timeframe)
        pipe = self.client.pipeline()
        pipe.delete(key)
        pipe.rpush(key, *[candle.model_dump_json() for candle in retained])
        if settings.redis.ttl_seconds:
            pipe.expire(key, settings.redis.ttl_seconds)
        await pipe.execute()
        return len(retained)

    async def merge_history_candles(
        self,
        symbol: str,
        timeframe: str,
        candles: list[Candle],
        max_len: int | None = None,
        attempts: int = 3,
    ) -> int:
        """Merge warm-up history into the stored window by open time.

        This is the one write that is allowed to place a bar *behind* the
        staging watermark, and it exists because :meth:`stage_closed_candle`
        cannot. That watermark is a single number, so to the live path any bar
        at or below it is a duplicate replay — which is the correct reading of a
        forward-only feed, and the wrong one for a vendor replaying the history
        a window is missing. The bars missing from a half-filled window are
        precisely the old ones, so staging would reject exactly what is needed.

        Merging rather than replacing: a batch may end before the newest bar
        Redis already holds, when the vendor's replay is a moment behind the
        live stream. Keyed by open time, with the incoming bar winning a tie,
        no live close is ever lost to a warm-up that arrived after it.

        The watermark is then raised to the newest bar merged, but never
        lowered — dropping it back would reopen the duplicate window it is there
        to close. Returns how many bars the window holds afterwards.
        """
        if not candles:
            return 0
        limit = max_len or settings.redis.candle_history
        incoming = {
            candle.open_time: stamp_in_scope(candle, self._scope).model_dump_json()
            for candle in candles
        }
        history_key = self.key("candles", symbol, timeframe)
        staged_key = self.key("staged", symbol, timeframe)
        newest_incoming = max(incoming).timestamp()
        for attempt in range(1, attempts + 1):
            # One transaction, so the window and the watermark cannot disagree:
            # the watermark read here is what the swap below is checked against.
            reader = self.client.pipeline(transaction=True)
            reader.lrange(history_key, 0, -1)
            reader.get(staged_key)
            stored_raw, staged = await reader.execute()
            # Stored payloads are carried over byte for byte rather than
            # re-serialised, so a merge never rewrites a bar it did not change.
            merged = {Candle.model_validate_json(item).open_time: item for item in stored_raw}
            merged.update(incoming)
            ordered = [merged[open_time] for open_time in sorted(merged)][-limit:]
            watermark = max(float(staged or 0.0), newest_incoming)
            written = int(
                await self.client.eval(
                    MERGE_HISTORY_CANDLES,
                    2,
                    history_key,
                    staged_key,
                    staged or "",
                    limit,
                    settings.redis.ttl_seconds,
                    repr(watermark),
                    *ordered,
                )
            )
            if written >= 0:
                log.info(
                    "Merged %d warm-up bar(s) into %s %s: the window now holds %d, newest "
                    "staged %s",
                    len(incoming),
                    symbol,
                    timeframe,
                    written,
                    watermark,
                )
                return written
            log.info(
                "A close was staged for %s %s while its warm-up batch was being merged; "
                "retrying (attempt %d of %d)",
                symbol,
                timeframe,
                attempt,
                attempts,
            )
        # Losing the race `attempts` times means the feed is staging closes
        # faster than a window can be merged, which no retry count fixes. The
        # batch is re-sendable, so say so and let the caller carry on.
        log.warning(
            "Gave up merging %d warm-up bar(s) into %s %s after %d attempts — the window "
            "keeps changing underneath. It stays as it is; resend the batch.",
            len(incoming),
            symbol,
            timeframe,
            attempts,
        )
        return 0

    async def set_open_candle(self, candle: Candle) -> None:
        """Persist the bar currently being built so a restart mid-bar resumes it."""
        candle = stamp_in_scope(candle, self._scope)
        await self.client.set(
            self.key("open_candle", candle.symbol, candle.timeframe),
            candle.model_dump_json(),
        )

    async def get_open_candle(self, symbol: str, timeframe: str) -> Candle | None:
        raw = await self.client.get(self.key("open_candle", symbol, timeframe))
        return Candle.model_validate_json(raw) if raw else None

    async def pending_candles(self) -> list[Candle]:
        """Every staged close still waiting in the outbox, oldest first."""
        staged = await self.client.lrange(self.key("outbox", "candles"), 0, -1)
        return [Candle.model_validate_json(staged_json) for staged_json in staged]

    # ── Candle state provenance ───────────────────────────────────────
    #
    # Redis outlives a change of market-data provider, and bars one provider
    # wrote are not market history for another. See
    # :mod:`qte_ingestion.state_guard`.

    async def get_history_provider(self) -> str | None:
        """The provider whose feed last wrote the candle state, if recorded."""
        return await self.client.get(self.key("history", "provider"))

    async def set_history_provider(self, provider_name: str) -> None:
        await self.client.set(self.key("history", "provider"), provider_name)

    async def discard_candle_state(self, symbol: str, timeframe: str) -> None:
        """Forget one pair's closed history and its open bar. Positions stay."""
        await self.client.delete(
            self.key("candles", symbol, timeframe),
            self.key("open_candle", symbol, timeframe),
            self.key("staged", symbol, timeframe),
        )

    async def discard_candle_outbox(self) -> None:
        """Drop every staged close that has not been published yet."""
        await self.client.delete(self.key("outbox", "candles"))

    # ── Decision watermark ────────────────────────────────────────────
    #
    # The open time of the newest bar each (strategy, symbol, timeframe) was fed.
    # Closes published while a runner was down or still starting are the bars
    # newer than this; see ``HistorySync.catch_up``.

    async def get_decided_open_time(
        self, strategy: str, symbol: str, timeframe: str
    ) -> datetime | None:
        stored = await self.client.get(self.key("decided", strategy, symbol, timeframe))
        return datetime.fromisoformat(stored) if stored else None

    async def set_decided_open_time(
        self, strategy: str, symbol: str, timeframe: str, open_time: datetime
    ) -> None:
        """Record the newest bar a slot was fed; never move the mark backwards.

        Every caller feeds bars oldest first, so the mark only advances — but
        that is a property of four call sites rather than of this key, and what
        it decides is whether a close this runner missed is traded or filed as
        history. A mark nudged backwards would reopen a window already closed
        and hand the strategy a bar it has decided on. So the stored value is
        compared here instead of being overwritten.

        A mark dated after now is the exception, and it is always replaced. A
        synthetic feed running ahead of the clock leaves one behind, nothing
        ever deletes this key — ``discard_candle_state`` clears the window, not
        the mark — and
        :meth:`~qte_strategy_engine.history_sync.HistorySync.decided_open_time`
        only works around such a mark when it reads it. Refusing the write
        because the poisoned value is "newer" would make it permanent; the
        first real bar is what repairs it.

        Read-then-write rather than a script: one runner owns the namespace, so
        this key has a single writer, and the comparison is about call order
        rather than concurrency. An unreadable mark is replaced too, since
        :meth:`get_decided_open_time` could not parse it either.
        """
        key = self.key("decided", strategy, symbol, timeframe)
        stored = await self.client.get(key)
        if stored:
            try:
                stored_moment = datetime.fromisoformat(stored)
                believable = stored_moment <= datetime.now(UTC) + CLOCK_TOLERANCE
                if believable and stored_moment >= open_time:
                    return
            except (TypeError, ValueError):
                log.warning("Replacing the unreadable decided-bar mark %s=%r", key, stored)
        await self.client.set(key, open_time.isoformat())

    # ── Strategy cycle state ──────────────────────────────────────────
    #
    # One hash per strategy, one field per cycle — ``SYMBOL|SIGNAL_UXID`` —
    # holding the whole :class:`~qte_shared.models.OpenPosition` as JSON. A pair
    # allowed several cycles has several fields; one allowed a single cycle has
    # at most one. A field named by the bare symbol predates this layout and is
    # still read, so a runner upgraded mid-trade keeps the position it holds;
    # the next write of that cycle moves it to its own field. The size matters as
    # much as the id: a TP1 that closed the entry's full quantity ends the
    # cycle, and a runner that reloaded only the uxid could not tell that from
    # a partial. Redis runs with AOF on, so a restart loses at most the last
    # write — and the strategy runner mirrors the same record into Postgres,
    # which is what covers a flushed cache.

    async def set_open_position(self, position: OpenPosition) -> None:
        """Remember the whole cycle *position* describes.

        Every close the strategy emits later must carry its ``signal_uxid``, or
        the broker renders the exit as an unrelated trade instead of closing
        the entry's broadcast.
        """
        if position.state_namespace not in (None, self._scope.namespace):
            raise ValueError("Cannot persist a position from another state namespace")
        position = position.model_copy(update={"state_namespace": self._scope.namespace})
        hash_key = self.key("cycle", position.strategy)
        await self.client.hset(
            hash_key,
            cycle_field(position.symbol, position.signal_uxid),
            position.model_dump_json(),
        )
        await self._drop_legacy_field(hash_key, position.symbol, position.signal_uxid)

    async def _drop_legacy_field(self, hash_key: str, symbol: str, signal_uxid: str) -> None:
        """Remove the pre-cycle-field record of *signal_uxid*, if it is still there."""
        legacy = _decode_position(
            await self.client.hget(hash_key, symbol), strategy="", symbol=symbol
        )
        if legacy is not None and legacy.signal_uxid == signal_uxid:
            await self.client.hdel(hash_key, symbol)

    async def get_open_positions_for(self, strategy: str, symbol: str) -> list[OpenPosition]:
        """Every cycle *strategy* holds on *symbol*, oldest first."""
        stored = await self.client.hgetall(self.key("cycle", strategy))
        found: dict[str, OpenPosition] = {}
        for field_name, raw in (stored or {}).items():
            if cycle_symbol(field_name) != symbol:
                continue
            position = _decode_position(raw, strategy=strategy, symbol=symbol)
            self._validate_position_scope(position)
            if position is not None:
                found.setdefault(position.signal_uxid, position)
        return sorted(found.values(), key=lambda position: _as_sortable(position.opened_at))

    async def get_open_position(self, strategy: str, symbol: str) -> OpenPosition | None:
        """The most recent cycle on *symbol* — the whole book for a single-cycle pair."""
        positions = await self.get_open_positions_for(strategy, symbol)
        return positions[-1] if positions else None

    def _validate_position_scope(self, position: OpenPosition | None) -> None:
        if position is not None and position.state_namespace != self._scope.namespace:
            raise ValueError("Stored position has missing or foreign state provenance")

    async def get_open_positions(self, strategy: str) -> dict[str, OpenPosition]:
        """Every cycle *strategy* holds, keyed by ``signal_uxid``."""
        stored = await self.client.hgetall(self.key("cycle", strategy))
        positions = {}
        for field_name, raw in (stored or {}).items():
            position = _decode_position(raw, strategy=strategy, symbol=cycle_symbol(field_name))
            self._validate_position_scope(position)
            if position is not None:
                positions[position.signal_uxid] = position
        return positions

    async def set_open_cycle(self, strategy: str, symbol: str, uxid: str) -> None:
        """Remember a cycle by id alone, with no size attached.

        The lossy form of :meth:`set_open_position`, kept for a caller that has
        nothing but the id.
        """
        await self.set_open_position(
            OpenPosition(signal_uxid=uxid, strategy=strategy, symbol=symbol)
        )

    async def get_open_cycle(self, strategy: str, symbol: str) -> str | None:
        position = await self.get_open_position(strategy, symbol)
        return position.signal_uxid if position else None

    async def clear_open_cycle(self, strategy: str, symbol: str) -> None:
        """Forget every cycle *strategy* holds on *symbol*."""
        hash_key = self.key("cycle", strategy)
        stored = await self.client.hgetall(hash_key)
        fields = [name for name in (stored or {}) if cycle_symbol(name) == symbol]
        if fields:
            await self.client.hdel(hash_key, *fields)

    async def clear_open_position(self, strategy: str, symbol: str, signal_uxid: str) -> None:
        """Forget one cycle — the others on the pair stay open."""
        hash_key = self.key("cycle", strategy)
        await self.client.hdel(hash_key, cycle_field(symbol, signal_uxid))
        await self._drop_legacy_field(hash_key, symbol, signal_uxid)

    # ── Forecasts ─────────────────────────────────────────────────────

    async def set_forecast(
        self, symbol: str, model_name: str, timeframe: str, record: dict[str, Any]
    ) -> None:
        """Keep the newest scheduled result of one series, over the one before it."""
        await self.client.hset(
            self.key("forecast", symbol), f"{model_name}:{timeframe}", json.dumps(record)
        )

    async def get_forecasts(self, symbol: str) -> list[dict[str, Any]]:
        """The newest result of every model and timeframe that has run on *symbol*."""
        stored = await self.client.hgetall(self.key("forecast", symbol))
        return [json.loads(raw) for raw in (stored or {}).values()]

    # ── Generic flags (shadow mode, kill switch, …) ───────────────────

    async def set_flag(self, name: str, value: Any) -> None:
        await self.client.set(self.key("flag", name), json.dumps(value))

    async def get_flag(self, name: str, default: Any = None) -> Any:
        raw = await self.client.get(self.key("flag", name))
        return json.loads(raw) if raw is not None else default

    async def ping(self) -> bool:
        try:
            return bool(await self.client.ping())
        except Exception:  # noqa: BLE001 - a failed ping is the answer
            return False


#: Separates the symbol from the cycle id in a cycle hash field.
CYCLE_FIELD_SEPARATOR = "|"


def cycle_field(symbol: str, signal_uxid: str) -> str:
    """The hash field one cycle is stored under."""
    return f"{symbol}{CYCLE_FIELD_SEPARATOR}{signal_uxid}"


def cycle_symbol(field_name: str) -> str:
    """The symbol a cycle field belongs to — the whole name for a legacy field."""
    return field_name.split(CYCLE_FIELD_SEPARATOR, 1)[0]


def _as_sortable(moment: Any) -> str:
    return moment.isoformat() if moment is not None else ""


def _decode_position(raw: str | None, *, strategy: str, symbol: str) -> OpenPosition | None:
    """Parse a stored cycle, tolerating the bare-uxid values that predate this.

    A value written before the position record existed is just the id. Reading
    it as one — rather than discarding it as unparseable — is what lets a
    runner upgraded mid-trade still close the position it is holding.
    """
    text = (raw or "").strip()
    if not text:
        return None
    if text.startswith("{"):
        try:
            return OpenPosition.model_validate_json(text)
        except ValueError:
            log.error("Unreadable cycle record for %s %s: %.120r", strategy, symbol, raw)
            return None
    return OpenPosition(signal_uxid=text, strategy=strategy, symbol=symbol)
