"""The command menu, and the help text that describes it.

One list, because this bot has one audience: the operators in
``QTE_BOT__ADMIN_IDS``. The broker's bot needs three menus because it serves
end users who may or may not have linked an account; here every command reads
or changes a live trading engine, so there is nothing to show someone who is
not an operator.

Ordered the way the work goes: look first (``/redis`` … ``/provider``), then
act (``/flat`` … ``/demo``). ``/demo`` sits with the acting half although it
changes nothing in this engine: it publishes, and what it publishes reaches the
operators' Telegram channel. The three ``/broadcast*`` commands change the public
forecast feed and sit beside ``/forecast``, which they follow.
"""

from __future__ import annotations

from aiogram.types import BotCommand

COMMANDS = [
    BotCommand(command="redis", description="Warm-up bars held per symbol"),
    BotCommand(command="runner", description="Strategies and whether they can decide"),
    BotCommand(command="strategies", description="Mounted strategy repos and their build"),
    BotCommand(command="mapping", description="Which strategies trade which symbols"),
    BotCommand(command="provider", description="What each data provider is asked to feed"),
    BotCommand(command="forecast", description="Run forecasts: pick a model, then a symbol"),
    BotCommand(command="models", description="Mounted forecast repos and their build"),
    BotCommand(command="broadcast", description="Public forecast feed: on | off"),
    BotCommand(command="broadcast_models", description="Models posted publicly: add | remove"),
    BotCommand(command="broadcast_channels", description="Public channels: add | remove"),
    BotCommand(command="positions", description="Open positions"),
    BotCommand(command="closed", description="Recently closed positions"),
    BotCommand(command="flat", description="Close positions: all | SYMBOL | STRATEGY"),
    BotCommand(command="entries", description="Stop or resume new positions of one strategy"),
    BotCommand(command="weekend", description="Weekend mode: stop or resume all new positions"),
    BotCommand(command="prevent", description="Stop deciding: all | SYMBOL | STRATEGY"),
    BotCommand(command="allow", description="Resume deciding: all | SYMBOL | STRATEGY"),
    BotCommand(command="warmup", description="Re-request warm-up bars: all | SYMBOL"),
    BotCommand(command="flush", description="Drop warm-up bars: all | SYMBOL"),
    BotCommand(command="demo", description="Fire a demo signal: all | STRATEGY"),
    BotCommand(command="help", description="What each command does"),
]

HELP = """<b>QTE engine</b> — book <code>{namespace}</code>

<b>Look</b>
/redis — bars held per symbol and timeframe, and the newest one
/runner — every strategy, its window, and whether it can decide on the next bar
/strategies — each mounted strategy repository: the build deployed and what it publishes
/mapping — the symbol to strategy table, and the parameters each pair runs with
/provider — each data provider's plan: the symbols it feeds, and its own knobs
/forecast <code>all | MODEL  all | SYMBOL</code> — run forecasts now; bare, it offers buttons
/models — each mounted forecast model repository: the build deployed and what it publishes
/positions — what is open right now
/closed — positions that are over, newest first

<b>Act</b>
/flat <code>all | SYMBOL | STRATEGY</code> — close positions (asks first)
/entries — stop or resume new positions of one strategy, picked from a list
/weekend — weekend mode: stop or resume new positions of every strategy
/prevent <code>all | SYMBOL | STRATEGY</code> — stop deciding on closed bars
/allow <code>all | SYMBOL | STRATEGY</code> — resume deciding
/warmup <code>all | SYMBOL</code> — ask the vendor for the warm-up window again
/flush <code>all | SYMBOL</code> — drop the warm-up bars Redis holds
/demo <code>all | STRATEGY</code> — fire one demo open cycle per strategy

<b>Public forecasts</b>
/broadcast <code>on | off</code> — the switch for the public forecast feed; bare, it shows it
/broadcast_models <code>add | remove  MODEL | all</code> — which models are posted
/broadcast_channels <code>add | remove  CHAT_ID</code> — where they are posted

<b>What /demo is for</b>
It drives each mounted strategy over ideal candles and publishes what comes
out on the broker's drill subject, so the broker shows a card and no worker is
commanded. Nothing is written to Redis, Postgres or the outbox, and a running
runner is untouched — but every fired strategy puts one card in the channel,
so name a strategy rather than /demo all when one is all you need.

<b>What the broadcast does</b>
Off, and with no model or channel named, is how it starts. A model that is not
named stays private, and so does every manual /forecast. The setting is kept in
Redis and read again before each scheduled message, so it applies to the next
one without a restart.

<b>What /entries and /weekend do</b>
Only new positions stop. Open ones are still managed to their own exit, unless
you pick the button that also sends a FLAT. Both stay on until you turn them off.

<b>What /prevent does not do</b>
Bars keep arriving and keep filling the window; only the decision is skipped,
so /allow resumes on the next bar with no hole behind it. It survives a runner
restart. An open position keeps only its resting stop and target meanwhile.
"""
