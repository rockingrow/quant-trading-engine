"""The forecast service: runs the models mounted in ``__forecasts__/``.

Shaped after the strategy runner — private plugins, loaded by path, fed closed
candles — minus everything that trades. It reaches no broker and holds
no position, so it can be stopped and started at any moment. What it forecast, and how
each one ended, it keeps in Postgres.

* :mod:`~qte_forecast.forecast_loader` — finds the models.
* :mod:`~qte_forecast.schedule` — when a model runs by itself.
* :mod:`~qte_forecast.parameters` — what a model lets an operator set.
* :mod:`~qte_forecast.forecast_plan` — ``config/forecast.toml``: which model
  runs on which symbols and timeframes.
* :mod:`~qte_forecast.model_runner` — one model, one window, one result.
* :mod:`~qte_forecast.review` — what became of a forecast, and its message.
* :mod:`~qte_forecast.service` — the live loop and the control plane.
"""
