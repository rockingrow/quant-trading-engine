"""Forecast service configuration (prefix ``QTE_FORECAST__``)."""

from __future__ import annotations

from pathlib import Path

from pydantic import Field
from pydantic_settings import SettingsConfigDict

from qte_shared.config import REPO_ROOT
from qte_shared.forecasts.mount_manifest import ForecastMountSettings


class ForecastSettings(ForecastMountSettings):
    """Everything the service reads. ``forecasts_dir``, where the private model
    repositories are mounted, comes from the base: the operator bot reads it too."""

    model_config = SettingsConfigDict(env_prefix="QTE_FORECAST__", extra="ignore")

    #: Which model runs on what. Git-ignored, with a tracked template beside it.
    #: Absent means every mounted model runs on its own defaults.
    config_file: Path = REPO_ROOT / "config" / "forecast.toml"
    #: Chats the scheduled forecasts go to, spelled like the other chat lists.
    #: Empty falls back to ``QTE_TELEGRAM__PRIVATE_CHAT_IDS``, never to the
    #: broadcast audience.
    chat_ids: str = ""
    #: Seconds one model may take on one symbol before it is reported as failed.
    model_timeout: float = Field(default=20.0, gt=0)
    #: How long the first result of a daily or weekly run waits for its other
    #: symbols and timeframes, so that one run is one message.
    group_seconds: float = Field(default=10.0, ge=0)


forecast_settings = ForecastSettings()

__all__ = ["ForecastSettings", "forecast_settings"]
