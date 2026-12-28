"""What the ingestion service's collaborators read, held by reference.

One mutable object, as the strategy runner's
:class:`~qte_strategy_engine.runner_context.RunnerContext` is: assigning
``service.state`` or ``service.bus`` reaches every collaborator at once instead
of leaving them on the old one.
"""

from __future__ import annotations

from dataclasses import dataclass

from qte_ingestion.resampler import Resampler
from qte_shared.bus import NatsBus, Subjects
from qte_shared.cache import RedisState
from qte_shared.interfaces.market_data import MarketDataProvider
from qte_shared.market_data_plan import SymbolFeed
from qte_shared.state_scope import StateScope

SERVICE_NAME = "data-ingestion"


@dataclass(slots=True)
class IngestionContext:
    """The connections and scope the service and its collaborators share."""

    bus: NatsBus
    state: RedisState
    subjects: Subjects
    scope: StateScope
    subscriptions: list[SymbolFeed]
    #: Symbol to the provider that feeds it.
    symbol_providers: dict[str, str]
    #: Every configured provider, by name, in the order configured.
    providers: dict[str, MarketDataProvider]
    resamplers: dict[str, Resampler]
