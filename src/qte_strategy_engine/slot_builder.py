"""Builds one slot per (strategy, symbol) pair the runner is to trade.

Reads the mapping table and the strategy directory once, at start. Each slot is
handed over as it is built, not in a list at the end, so a start that fails
half-way still stops the strategies it had already created.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping
from pathlib import Path
from zoneinfo import ZoneInfo

from qte_shared.config import settings
from qte_shared.logging_setup import get_logger
from qte_shared.strategies.mapping import SymbolMapping
from qte_shared.strategies.plugin_loader import DISABLED_HOOK, read_strategy_directory
from qte_shared.strategies.signal_factory import BracketPolicy, SignalFactory
from qte_shared.strategies.sizing import PositionSizer
from qte_shared.strategies.strategy_settings import (
    describe_warmup,
    resolve_warmup,
    resolve_weekend_flat,
)
from qte_strategy_engine.history_sync import HistorySync
from qte_strategy_engine.runner_context import RunnerContext
from qte_strategy_engine.settings import RunnerSettings
from qte_strategy_engine.slot import StrategySlot

log = get_logger(__name__)


class SlotBuilder:
    """Turns the mapping table and the strategy directory into slots."""

    def __init__(
        self,
        context: RunnerContext,
        history: HistorySync,
        *,
        settings_for_runner: RunnerSettings,
        market_zone: ZoneInfo,
        add_slot: Callable[[StrategySlot], None],
    ) -> None:
        self._context = context
        self.history = history
        self._settings = settings_for_runner
        self._market_zone = market_zone
        self._add_slot = add_slot

    def build(self) -> None:
        """Instantiate one slot per (strategy, symbol) pair we are to trade.

        The mapping table decides the pairs when there is one. Without it each
        strategy keeps the symbols it declares on itself, which is what
        happened before the table existed — see :mod:`qte_shared.strategies.mapping`.
        """
        mapping = SymbolMapping.load(settings.engine.mapping_file)
        directory = read_strategy_directory(settings.engine.strategies_dir)
        discovered = directory.loaded
        # Read from the pairings rather than from the file, so a symbol carrying
        # `enabled = false` is already absent: the parser drops those, and a
        # disabled symbol is exactly a pair the operator retired.
        self._context.declared_pairs = (
            {(pairing.strategy, pairing.symbol.upper()) for pairing in mapping.pairings}
            if mapping
            else None
        )
        if mapping:
            loaded_names = [entry.name for entry in discovered]
            self._warn_on_unmapped(mapping, loaded_names, directory.disabled)
            self._warn_on_unused_strategy_defaults(mapping, loaded_names, directory.disabled)

        for entry in discovered:
            defaults = mapping.defaults_for(entry.name)
            if mapping:
                symbols = mapping.symbols_for(entry.name)
                if not symbols:
                    log.info(
                        "Strategy %s is loaded but mapped to no symbol in %s — not running it",
                        entry.name,
                        mapping.source,
                    )
                    continue
            else:
                declared = entry.cls.symbols or settings.engine.symbols
                symbols = [symbol.upper() for symbol in declared]

            for symbol in symbols:
                # One instance per pair: a strategy carries per-symbol state
                # between bars, and sharing it across symbols would let gold's
                # last bar decide what happens on bitcoin's next one.
                # Params layer: the strategy's [strategies.<name>] defaults,
                # then this pair's [symbols.<symbol>.params.<name>] on top.
                params = {**defaults, **mapping.params_for(symbol, entry.name)}
                # The repo declares the window; this pair's `use_weekend_flat`
                # decides whether it is enforced — the same call the backtest makes.
                # A value that cannot be honoured stops the start, never reads as off.
                try:
                    weekend_flat = resolve_weekend_flat(entry.settings.weekend_flat, params)
                except ValueError as error:
                    raise ValueError(f"{entry.name} on {symbol}: {error}") from None
                strategy = entry.instantiate(params)
                # The strategy declares the bars its indicators need; this pair's
                # `warmup` may ask for a different count. Resolved from the same
                # params the backtest resolves it from, so a replay starts
                # deciding on the same bar this slot will.
                try:
                    warmup = resolve_warmup(
                        strategy.warmup,
                        strategy.history_window(),
                        params,
                        subject=f"{entry.name} on {symbol}",
                    )
                except ValueError as error:
                    raise ValueError(f"{entry.name} on {symbol}: {error}") from None
                # Size against the account, at the risk this pair is mapped at.
                # The strategy is never told either — see qte_shared.strategies.sizing.
                sizer = PositionSizer.from_settings(params)
                factory = SignalFactory(
                    strategy.name,
                    timeframe=strategy.timeframe,
                    bracket=BracketPolicy(),
                    inputs=strategy.params,
                    sizer=sizer,
                    default_quantity=self._settings.default_quantity,
                )
                slot = StrategySlot(
                    strategy, symbol, factory, weekend_flat=weekend_flat, warmup=warmup
                )
                self.history.warn_if_history_exceeds_redis(slot)
                self._add_slot(slot)
                log.info(
                    "Slot ready strategy=%s symbol=%s tf=%s warmup=%s risk=%.3f%% of %.2f "
                    "weekend_flat=%s (%s)",
                    strategy.name,
                    symbol,
                    slot.timeframe,
                    describe_warmup(slot.warmup, strategy.warmup),
                    sizer.risk_percent,
                    sizer.capital,
                    slot.weekend_flat.describe(),
                    self._market_zone.key,
                )

    @staticmethod
    def _warn_on_unmapped(
        mapping: SymbolMapping, loaded: list[str], disabled: Mapping[str, Path]
    ) -> None:
        """Say so when the table names a strategy the loader never found.

        Almost always a typo or a stale name after a rename, and the symptom
        without this line is a symbol that quietly trades nothing — which reads
        exactly like a strategy that found no setups.

        A strategy its repository disabled is still an error here — the table
        and the repository disagree about whether it trades — but it is named
        as such, because the fix is a deliberate edit to one of the two rather
        than a hunt for the misspelling.
        """
        unknown = [name for name in mapping.strategies if name not in set(loaded)]
        switched_off = sorted(name for name in unknown if name in disabled)
        missing = sorted(name for name in unknown if name not in disabled)
        if switched_off:
            log.error(
                "Mapping table %s names %s, which %s keeps disabled (%s). Those symbols will "
                "not run it: remove it from the table, or move it back into that "
                "repository's ALIASES.",
                mapping.source,
                ", ".join(switched_off),
                ", ".join(sorted({str(disabled[name]) for name in switched_off})),
                DISABLED_HOOK,
            )
        if missing:
            log.error(
                "Mapping table %s names %s, which %s did not publish. Those symbols will "
                "trade nothing. Available: %s",
                mapping.source,
                ", ".join(missing),
                settings.engine.strategies_dir,
                ", ".join(sorted(loaded)) or "none",
            )

    @staticmethod
    def _warn_on_unused_strategy_defaults(
        mapping: SymbolMapping, loaded: list[str], disabled: Mapping[str, Path]
    ) -> None:
        """Say so when ``[strategies.<name>]`` names a strategy nobody publishes.

        Unlike an unmapped pairing this trades nothing wrong — the defaults are
        simply never read — but a typo here means an intended ``risk_percent``
        override silently does not apply, so it is worth a line. One for a
        strategy its repository disabled waits, unread, for it to come back.
        """
        unknown = [name for name in mapping.strategy_defaults if name not in set(loaded)]
        switched_off = sorted(name for name in unknown if name in disabled)
        missing = sorted(name for name in unknown if name not in disabled)
        if switched_off:
            log.warning(
                "Mapping table %s has [strategies.*] defaults for %s, which its repository "
                "keeps disabled (%s) — they apply to nothing until it is back in ALIASES.",
                mapping.source,
                ", ".join(switched_off),
                DISABLED_HOOK,
            )
        if missing:
            log.warning(
                "Mapping table %s has [strategies.*] defaults for %s, which %s did not "
                "publish — those defaults will not apply anywhere.",
                mapping.source,
                ", ".join(missing),
                settings.engine.strategies_dir,
            )
