"""What every number on the dashboard means, and which way is good.

One list per section or tab, drawn as the footer of that section. The text is
kept here rather than in the script so a test can hold it against the labels the
page shows: a statistic added without its explanation fails, instead of being
the one number on the page nobody can read.

Each entry says what the figure measures, which direction helps, and what a high
and a low value tell you. Where high is only good up to a point the direction is
``balance``, and where a figure is a fact about the run it is ``context``.
"""

from __future__ import annotations

HIGHER = "higher"
LOWER = "lower"
BALANCE = "balance"
CONTEXT = "context"

#: term, what it measures, direction, when it is high, when it is low
Entry = tuple[str, str, str, str, str]

_PROFIT_FACTOR: Entry = (
    "Profit factor",
    "Gross profit divided by gross loss: money won for each unit of money lost.",
    HIGHER,
    "Above 1.5 is a comfortable edge. Above 3 on few trades is more often luck or overfitting.",
    "Below 1.2 a small rise in costs erases it. Below 1 the strategy loses money.",
)
_NET: Entry = (
    "Net P&L",
    "Profit after spread, slippage and commission, in account currency.",
    HIGHER,
    "The run made money. Read it with the drawdown it took to get there.",
    "Negative means costs and losers outweighed the winners.",
)
_CAGR: Entry = (
    "Annualised return (CAGR)",
    "The total return restated as a steady yearly rate, so runs of different length compare.",
    HIGHER,
    "Faster growth, usually bought with more risk per trade: check drawdown before cheering.",
    "Near zero is not worth the risk; negative means the account shrank.",
)
_WIN_RATE_TEXT = "Share of trades closed with a profit."
_MAE: Entry = (
    "MAE",
    "Maximum adverse excursion: the furthest price went against the trade while open, in R.",
    LOWER,
    "Near 1R on winners means they almost stopped out first: the stop sits in the noise.",
    "Entries are well timed. Very low on all winners suggests the stop could be tighter.",
)
_MFE: Entry = (
    "MFE",
    "Maximum favourable excursion: the furthest price went in the trade's favour, in R.",
    BALANCE,
    "Good when it is banked. High on losers means exits give back what entries found.",
    "Price rarely moves the trade's way: the entry has little to offer.",
)
_R_MULTIPLE: Entry = (
    "R",
    "Profit or loss divided by the risk taken at entry. −1R is a full stop-out.",
    HIGHER,
    "+3R earned three times what was risked.",
    "Below −1R means the loss exceeded the plan: a gap, slippage or costs.",
)

GUIDE: dict[str, list[Entry]] = {
    "headline": [
        (
            "Total P&L",
            "Net profit after all costs, with its share of the starting capital below.",
            HIGHER,
            "The run made money.",
            "Negative means it lost money after costs.",
        ),
        (
            "Max drawdown",
            "Deepest fall from an equity peak, in money and in percent of the peak it fell "
            "from. The two worst points need not be the same episode.",
            LOWER,
            "Hard to sit through and to recover from: −50% needs +100% to get back.",
            "Below about 20% is tolerable for most accounts. Live trading usually goes deeper.",
        ),
        (
            "Profitable trades",
            _WIN_RATE_TEXT + " It means nothing without the size of wins against losses.",
            BALANCE,
            "Comfortable to trade, but often paired with rare, large losses.",
            "Fine when winners are much larger than losers; it brings longer losing streaks.",
        ),
        _PROFIT_FACTOR,
    ],
    "performance": [
        (
            "Cumulative P&L",
            "Realised profit after each closed trade. It is flat while a position is open.",
            HIGHER,
            "A steady climb to the right is the goal.",
            "Long flat or falling stretches are periods when the edge was absent.",
        ),
        (
            "Buy and hold",
            "The same instrument held from the first tradable bar at the strategy's default "
            "size, free of costs.",
            CONTEXT,
            "Above the strategy: compare the sizes first, then ask whether trading was worth it.",
            "Below the strategy: the profit did not come from simply holding the market.",
        ),
        (
            "Trades excursion",
            "Per trade, the best and worst open profit before it closed.",
            BALANCE,
            "Tall bars below the line are open losses that the equity curve hides.",
            "Short bars mean trades went to their exit without much of a detour.",
        ),
        (
            "Run-ups and drawdowns",
            "The shaded gap between equity and its previous peak.",
            LOWER,
            "Deep or wide shading: large losses, or a long wait for a new high.",
            "Thin shading: setbacks were small and quickly recovered.",
        ),
    ],
    "scorecard": [
        (
            "Expectancy (R per trade)",
            "Average result of one trade in units of its risk. The edge itself.",
            HIGHER,
            "0.2R or more survives normal slippage. Above 1R deserves suspicion.",
            "Below 0.05R costs decide the outcome; below 0 every trade loses on average.",
        ),
        _PROFIT_FACTOR,
        (
            "Payoff ratio",
            "Average win divided by average loss, both in currency.",
            BALANCE,
            "Few wins are enough, at the price of long losing streaks.",
            "Below 1 the strategy must win more than half its trades to break even.",
        ),
        (
            "Win rate above breakeven",
            "Win rate minus the rate this payoff ratio needs to break even, in points.",
            HIGHER,
            "More than 5 points leaves room for live trading to be worse than the test.",
            "Near 0 a few extra losers turn it into a losing strategy.",
        ),
        (
            "Cost headroom",
            "How many times the tested costs the strategy could pay before profit reaches zero.",
            HIGHER,
            "3× or more: a wider spread or worse fills will not kill it.",
            "Close to 1×: the broker takes almost the whole edge. Below 1× it already does.",
        ),
        _CAGR,
        (
            "Sharpe ratio (daily)",
            "Average daily return over its volatility, annualised. Flat days are counted.",
            HIGHER,
            "Above 1 is good, above 2 very good. Above 3 in a backtest usually means overfitting.",
            "Below 0.5 the return is small against its swings.",
        ),
        (
            "Sortino ratio (daily)",
            "Like Sharpe, but only losing days count as risk.",
            HIGHER,
            "Above 2 is good. Well above Sharpe means the volatility is mostly on the upside.",
            "Below 1 losing days are large against the average gain.",
        ),
        (
            "Calmar ratio",
            "Annualised return divided by max drawdown in percent.",
            HIGHER,
            "Above 1 a typical year earns more than the worst drawdown cost.",
            "Below 0.5 the worst drawdown takes over two years of profit to earn back.",
        ),
        (
            "Recovery factor",
            "Net profit divided by max drawdown in currency. It grows with the length of the test.",
            HIGHER,
            "Above 3 the profit dwarfs the worst setback.",
            "Below 1 the worst drawdown was larger than everything the run earned.",
        ),
        (
            "Gain-to-pain (monthly)",
            "Sum of all monthly results divided by the sum of the losing months.",
            HIGHER,
            "Above 1 is very good: more was kept than all losing months took together.",
            "Below 0.5 good months barely cover the bad ones.",
        ),
        (
            "Max drawdown",
            "Deepest fall from an equity peak, in percent of that peak.",
            LOWER,
            "Above 35% few people keep trading the plan.",
            "Below 20% is comfortable. Expect live trading to exceed the tested value.",
        ),
        (
            "Ulcer index",
            "Depth and duration of all drawdowns in one number (root mean square, in percent).",
            LOWER,
            "Above 10 the account spends long periods well below its peak.",
            "Below 5 setbacks are shallow or short.",
        ),
        (
            "Longest time under water",
            "Longest wait from an equity peak to the next one, in percent of the tested period.",
            LOWER,
            "Above 50% more than half the test passed without a new high.",
            "Below 25% new highs come regularly.",
        ),
        (
            "Expected shortfall 5%",
            "Average result of the worst 5% of trades, in R (also called CVaR).",
            HIGHER,
            "Close to −1R: stops hold and the worst case is the planned one.",
            "Below −1.5R losses run past the stop: gaps, slippage or costs.",
        ),
        (
            "Tail ratio",
            "The 95th percentile trade divided by the size of the 5th percentile trade.",
            HIGHER,
            "Above 1 the big wins are larger than the big losses.",
            "Below 1 the rare extremes work against the account.",
        ),
        (
            "Kelly fraction",
            "The share of capital per trade that would maximise growth if the test were exact.",
            CONTEXT,
            "A larger edge. It is a ceiling, never a target: practice uses a quarter or less.",
            "Zero or below: no position size makes this strategy profitable.",
        ),
        (
            "Sample size",
            "Number of closed trades. Every ratio on this page rests on it.",
            HIGHER,
            "100 or more: the averages start to mean something.",
            "Below 30 any figure here can be luck.",
        ),
        (
            "System quality number (SQN)",
            "Expectancy over the spread of R results, times √trades (capped at 100 trades).",
            HIGHER,
            "Above 2.5 is excellent. Above 7 check the test for errors.",
            "Below 1.6 the edge is hard to tell from noise.",
        ),
        (
            "Probabilistic Sharpe",
            "Chance that the true Sharpe is above zero, given sample size, skew and fat tails.",
            HIGHER,
            "Above 95% luck alone is unlikely, unless many variants were tried: this number "
            "cannot see the discarded ones and is then too optimistic.",
            "Below 90% the result does not prove an edge.",
        ),
        (
            "Equity linearity",
            "How closely equity follows a straight line (R²), negative when the line falls.",
            HIGHER,
            "Near 1 profit arrived evenly.",
            "Low values: a few bursts made the result, or long flat periods broke it.",
        ),
        (
            "Profit without the best 5% of trades",
            "Share of net profit left after removing the best 5% of trades.",
            HIGHER,
            "Above 50% the result does not depend on a few lucky trades.",
            "Below 0 without those trades the strategy loses. Common for trend following, but "
            "then missing one live trade matters.",
        ),
        (
            "Second-half expectancy",
            "Expectancy of the later half of the trades, in percent of the earlier half's.",
            HIGHER,
            "Around 100% the edge held. Far above, recent conditions were unusually kind.",
            "Below 30% the edge is fading, or was fitted to the older data.",
        ),
        (
            "Profitable months",
            "Share of months with a closed trade that ended in profit.",
            HIGHER,
            "Above 60% is easy to stay with.",
            "Below 50% most months lose and a few carry the year.",
        ),
    ],
    "robustness": [
        (
            "Median drawdown",
            "The middle max drawdown when this run's trades are redrawn at random many times.",
            LOWER,
            "Above the tested drawdown: the real order of trades was a lucky one.",
            "Below the tested drawdown: the test already saw a bad order.",
        ),
        (
            "Bad-luck drawdown (95%)",
            "Only 1 redrawn run in 20 had a deeper max drawdown. Plan the capital on this one.",
            LOWER,
            "More than you could sit through: reduce the risk per trade.",
            "Within your limit: the risk per trade leaves room for bad luck.",
        ),
        (
            "Bad-luck result (5%)",
            "Net profit that 95% of the redrawn runs exceeded.",
            HIGHER,
            "Positive: even an unlucky draw of these trades made money.",
            "Negative: ordinary bad luck is enough to lose money.",
        ),
        (
            "Chance of a losing run",
            "Share of redrawn runs that ended without a profit.",
            LOWER,
            "Above 5% the edge is not yet established.",
            "Near 0% the profit does not depend on which trades came up.",
        ),
        (
            "Chance of halving the account",
            "Share of redrawn runs whose equity fell to half the starting capital or lower.",
            LOWER,
            "Above 1% the position size is too large for this edge.",
            "Near 0% ruin is unlikely, as long as losses do not cluster more than chance.",
        ),
        (
            "Range of outcomes",
            "The band holding 90% of the redrawn runs, with their median and the real run.",
            CONTEXT,
            "Real run along the top edge: it was lucky, expect less.",
            "Real run along the bottom edge: it was unlucky, or losses came in clusters.",
        ),
        (
            "Rolling expectancy",
            "Average R over a moving window of trades.",
            HIGHER,
            "Staying above 0 throughout: the edge works in different conditions.",
            "Drifting towards or below 0 at the right end: the edge is fading now.",
        ),
    ],
    "price": [
        (
            "Entry and exit markers",
            "Triangles are entries (up for long, down for short), diamonds are exits. The dashed "
            "line joining them is green for a winner and red for a loser.",
            CONTEXT,
            "Dense markers: many trades in one market condition, which are not independent.",
            "Long empty stretches: the filters stayed out, or conditions never came.",
        ),
        (
            "TP and SL stubs",
            "Targets and stop as they stood at entry. Zoom in to see them.",
            BALANCE,
            "Far from entry: larger moves needed, fewer targets reached.",
            "Close to entry: normal noise and the spread can hit the stop.",
        ),
    ],
    "breakdown": [
        (
            "Gross profit",
            "Sum of all winning trades after costs.",
            HIGHER,
            "Good only when it is well above gross loss.",
            "There is little to pay for losses and costs with.",
        ),
        (
            "Gross loss",
            "Sum of all losing trades after costs, shown as a negative number.",
            LOWER,
            "A large amount: losers eat most of what winners make.",
            "A small amount: losses are cut early or are rare.",
        ),
        _PROFIT_FACTOR,
        (
            "Commission load",
            "Commission as a share of gross profit. Spread and slippage are not in it.",
            LOWER,
            "Above 20% the broker is a major partner: trade less often or for larger moves.",
            "Near 0% may only mean the account charges through the spread instead.",
        ),
        (
            "Total cost share",
            "Spread, slippage and commission together, as a share of profit before costs.",
            LOWER,
            "Above 50% costs take more than the trader. Above 100% they take everything.",
            "Below 20% the edge is large against its costs.",
        ),
        _NET,
        (
            "Profit and loss groups",
            "The same result split by exit, direction, month of the close, or weekday and hour of "
            "the entry (UTC).",
            CONTEXT,
            "One group carrying the whole result is a dependency: check it has enough trades.",
            "A losing group is a question, not a filter: removing it afterwards fits the past.",
        ),
    ],
    "periodical": [
        _CAGR,
        (
            "Total return",
            "Net profit in percent of the starting capital. Sizing is fixed, so no compounding.",
            HIGHER,
            "More profit for the same capital. It grows with risk per trade and test length.",
            "Negative means the account ended below where it started.",
        ),
        (
            "Sharpe ratio (daily)",
            "Average daily return over its volatility, annualised. The usual definition.",
            HIGHER,
            "Above 1 is good. Above 3 in a backtest usually means overfitting.",
            "Below 0.5 the return is small against its swings.",
        ),
        (
            "Sortino ratio (daily)",
            "Like Sharpe, but only losing days count as risk.",
            HIGHER,
            "Above 2 is good.",
            "Below 1 losing days are large against the average gain.",
        ),
        (
            "Sharpe (from trades)",
            "Per-trade Sharpe scaled by trades per year; the value stored in the JSON.",
            HIGHER,
            "Use it to compare QTE runs with each other.",
            "Overlapping trades make it differ from the daily figure; trust the daily one.",
        ),
        (
            "P&L by period",
            "Profit and loss by the date trades closed. Pale bars show the open excursion.",
            HIGHER,
            "Many modest green bars are better than one large one.",
            "Consecutive red bars are the losing periods you would have to sit through.",
        ),
    ],
    "monthly": [
        (
            "Monthly return",
            "Net result of the trades closed in a month, in percent of the starting capital "
            "(in currency when the report has none). An empty cell had no closed trade.",
            HIGHER,
            "Green spread over many months and years: the edge is not tied to one period.",
            "Red clusters show the conditions the strategy cannot handle.",
        ),
        (
            "Year",
            "Sum of the twelve months, without compounding.",
            HIGHER,
            "Every year green is a stronger claim than one outstanding year.",
            "A losing recent year weighs more than a losing old one.",
        ),
        (
            "Best month",
            "The single best month.",
            BALANCE,
            "Far above the others: the result leans on that month.",
            "Similar to the others: returns are even.",
        ),
        (
            "Worst month",
            "The single worst month. Expect a worse one in live trading.",
            LOWER,
            "A loss larger than you would accept: reduce the risk per trade.",
            "A small loss: bad months are contained.",
        ),
        (
            "Profitable months",
            "Share of months with a closed trade that ended in profit.",
            HIGHER,
            "Above 60% is easy to stay with.",
            "Below 50% most months lose and a few carry the year.",
        ),
        (
            "Average month",
            "Mean result over the months that had a closed trade.",
            HIGHER,
            "A higher pace of profit.",
            "Near zero the months cancel each other out.",
        ),
    ],
    "benchmarking": [
        (
            "Strategy return",
            "Net return of the strategy after costs.",
            HIGHER,
            "Read against its drawdown as well as against the market.",
            "Negative means the account shrank.",
        ),
        (
            "Buy and hold return",
            "Return from holding the instrument at the strategy's default size, without costs.",
            CONTEXT,
            "The market itself rose; a long-only strategy had the wind behind it.",
            "The market fell or the default size is small, which makes it easy to beat.",
        ),
        (
            "Outperformance",
            "Strategy return minus buy-and-hold return, in points. The sizes differ.",
            HIGHER,
            "Positive: trading added something over holding.",
            "Negative: holding would have earned more, though perhaps with more risk.",
        ),
        (
            "Correlation (weekly P&L)",
            "How alike the weekly results of the strategy and the market are, from −1 to +1.",
            BALANCE,
            "Near +1 the strategy is the market in disguise and will fall with it.",
            "Near 0 it earns independently, which diversifies. Near −1 it is a bet against it.",
        ),
    ],
    "growth": [
        (
            "Average run-up duration",
            "Average days from a trough to the next peak.",
            BALANCE,
            "Long climbs: gains build slowly but persistently.",
            "Short bursts: profits come in clusters that are easy to miss.",
        ),
        (
            "Average drawdown duration",
            "Average days from a peak to the bottom. The way back up is not included.",
            LOWER,
            "Losses drag on, which tests discipline.",
            "Setbacks reach their bottom quickly.",
        ),
        (
            "Longest time under water",
            "Longest wait from an equity peak to the next new peak, recovery included.",
            LOWER,
            "Many months without a new high: most people stop trading the plan here.",
            "New highs come regularly.",
        ),
        (
            "Max drawdown",
            "Deepest fall from a peak, in money and in percent.",
            LOWER,
            "Above 35% few people keep trading the plan.",
            "Below 20% is comfortable.",
        ),
        (
            "Growth and decline periods",
            "Number of run-ups and drawdowns.",
            CONTEXT,
            "Many: equity alternates often, each episode is evidence.",
            "Few: the result rests on a handful of episodes.",
        ),
        (
            "Maximum, average and current",
            "The largest, the typical and the still open run-up or drawdown, in percent.",
            CONTEXT,
            "Current drawdown near the maximum: the run ended at a bad moment.",
            "Current drawdown near zero: the run ended close to its peak.",
        ),
    ],
    "distribution": [
        (
            "Expected payoff",
            "Average net result per trade in currency.",
            HIGHER,
            "Well above the cost of one trade.",
            "Close to zero: slightly worse fills turn it negative.",
        ),
        (
            "Outliers P&L",
            "Combined result of trades far outside the usual range (Tukey's fence).",
            BALANCE,
            "A large share of net profit: the result depends on rare trades.",
            "Zero or small: typical trades make the result. Negative: rare losses hurt.",
        ),
        (
            "Largest profit",
            "The best single trade.",
            BALANCE,
            "Fine unless it is a large part of the net profit.",
            "Close to the average win: profits are even, targets cap the upside.",
        ),
        (
            "Largest loss",
            "The worst single trade.",
            LOWER,
            "Several times the average loss: a stop was missing or was jumped by a gap.",
            "Close to the average loss: stops do their job.",
        ),
        (
            "Returns distribution",
            "How many trades landed at each result, with the average loss and average win.",
            CONTEXT,
            "A long tail to the right is healthy.",
            "A long tail to the left means rare large losses.",
        ),
        (
            "Winners, losers, breakevens",
            "Trades by outcome.",
            BALANCE,
            "Many winners feel good but say nothing about size.",
            "Many breakevens: the stop moves to entry too early.",
        ),
    ],
    "streaks": [
        (
            "Longest winning streak",
            "Most winners in a row.",
            CONTEXT,
            "Pleasant, but no reason to raise the risk.",
            "Normal for a strategy with a low win rate.",
        ),
        (
            "Longest losing streak",
            "Most losers in a row. Multiplied by the risk per trade it is roughly the hole dug.",
            LOWER,
            "10 losses at 2% risk cost about 20%. Expect a longer one in live trading.",
            "Easier to stay with the plan.",
        ),
        (
            "Average winning streak",
            "Typical length of a run of winners.",
            HIGHER,
            "Winners cluster: the strategy fits certain conditions.",
            "Close to 1: wins are isolated.",
        ),
        (
            "Average losing streak",
            "Typical length of a run of losers.",
            LOWER,
            "Losses cluster: a filter for that condition may be missing.",
            "Losses are isolated and quickly followed by a win.",
        ),
    ],
    "details": [
        (
            "Total trades",
            "Closed trades. Long and Short split every row by direction.",
            HIGHER,
            "Over 100: the averages mean something.",
            "Below 30 any figure can be luck, in one direction column as well.",
        ),
        (
            "Total winners",
            "Trades closed with a profit.",
            HIGHER,
            "Read against total trades.",
            "Needs large winners to compensate.",
        ),
        (
            "Total losers",
            "Trades closed with a loss.",
            LOWER,
            "Acceptable when each loss is small.",
            "Check it is not hiding a few very large ones.",
        ),
        (
            "Percent profitable",
            _WIN_RATE_TEXT,
            BALANCE,
            "Comfortable, but often paired with rare large losses.",
            "Fine with a high average profit / average loss.",
        ),
        (
            "Average P&L",
            "Net result per trade.",
            HIGHER,
            "Room for worse fills.",
            "Near zero costs decide the outcome.",
        ),
        (
            "Average profit",
            "Mean of the winning trades.",
            HIGHER,
            "Winners are allowed to run.",
            "Exits may be cutting winners short.",
        ),
        (
            "Average loss",
            "Mean of the losing trades, a negative number.",
            LOWER,
            "Larger than the planned risk: stops slip.",
            "Losers are cut early.",
        ),
        (
            "Average profit / average loss",
            "The payoff ratio.",
            BALANCE,
            "A low win rate is enough.",
            "Below 1 more than half the trades must win.",
        ),
        (
            "Largest profit",
            "The best single trade.",
            BALANCE,
            "Check its share of gross profit.",
            "Targets cap the upside.",
        ),
        (
            "Largest loss",
            "The worst single trade.",
            LOWER,
            "Far beyond the average loss: a missing or jumped stop.",
            "Stops do their job.",
        ),
        (
            "Largest profit as % of gross profit",
            "How much of all winnings came from one trade.",
            LOWER,
            "Above 20% the result leans on one trade.",
            "Profit is spread over many trades.",
        ),
        (
            "Largest loss as % of gross loss",
            "How much of all losses came from one trade.",
            LOWER,
            "One accident dominates the losses: find out why.",
            "Losses are even and planned.",
        ),
        (
            "Outliers",
            "Trades outside Tukey's fence (1.5 × the inter-quartile range).",
            BALANCE,
            "Averages stop describing the typical trade.",
            "Results are uniform.",
        ),
        (
            "Outliers P&L",
            "Combined result of those trades.",
            BALANCE,
            "Positive and large: the profit rests on rare trades.",
            "Negative: rare large losses need a cause.",
        ),
        (
            "Average bars in trades",
            "Mean holding time in bars.",
            CONTEXT,
            "Long holds: overnight financing and gaps matter, and neither is priced here.",
            "Under 2 bars the fill model inside a bar decides the result.",
        ),
        (
            "Average bars in winners",
            "Mean holding time of winners.",
            CONTEXT,
            "Longer than losers: winners run and losers are cut, as it should be.",
            "Shorter than losers: profits are taken early while losses are held.",
        ),
        (
            "Average bars in losers",
            "Mean holding time of losers.",
            LOWER,
            "Losing trades tie up capital before they stop out.",
            "Bad trades end quickly.",
        ),
        (
            "Average R-multiple",
            "Expectancy in units of risk.",
            HIGHER,
            "0.2R or more is a solid edge.",
            "Below 0 every trade loses on average.",
        ),
        (
            "Average MAE",
            "Mean of the furthest move against the trade, in R.",
            LOWER,
            "Close to 1R: most trades come near their stop.",
            "Entries are well timed.",
        ),
        (
            "Average MFE",
            "Mean of the furthest move for the trade, in R.",
            HIGHER,
            "Entries find moves. If it is far above the average R, exits give them back.",
            "Entries find little movement.",
        ),
        (
            "Total fees",
            "Commission paid. Spread and slippage are inside the prices.",
            LOWER,
            "Trading frequency is expensive.",
            "0 may mean the account charges through the spread.",
        ),
    ],
    "excursion": [
        _MAE,
        _MFE,
        (
            "Adverse excursion against result",
            "Each dot is a trade: how far it went against you, and how it ended.",
            LOWER,
            "Green dots far to the right were nearly stopped out. Tighter stops would kill them.",
            "Green dots gathered at the left: winners work at once and the stop has room.",
        ),
        (
            "Favourable excursion against result",
            "Each dot is a trade: how far it went for you, and how it ended.",
            HIGHER,
            "Red dots far to the right were good trades that turned: consider an earlier target.",
            "Red dots at the left were simply wrong entries, which no exit rule can save.",
        ),
        (
            "R-multiple, trade by trade",
            "Results in R in the order trades closed.",
            HIGHER,
            "Tall green bars spread over the whole width.",
            "Bars well below −1R: losses exceeded the planned risk.",
        ),
    ],
    "diagnostics": [
        (
            "Critical",
            "The result cannot be trusted or the strategy is broken.",
            LOWER,
            "Any at all: fix it before reading another number.",
            "None: the figures can be read at face value.",
        ),
        (
            "Warning",
            "A real weakness with a concrete change to try.",
            LOWER,
            "Several: work through them from the top.",
            "None: no known weakness was detected.",
        ),
        (
            "Info",
            "Worth knowing, not necessarily wrong.",
            CONTEXT,
            "Read once and decide whether it is intended.",
            "Nothing unusual to report.",
        ),
        (
            "Evidence",
            "The numbers that triggered a finding, under each one.",
            CONTEXT,
            "Far beyond its threshold: act on it.",
            "Just beyond it: disagree with the threshold if you have a reason.",
        ),
    ],
    "trades": [
        _R_MULTIPLE,
        _MAE,
        _MFE,
        (
            "Bars",
            "Holding time in bars of the run's timeframe.",
            CONTEXT,
            "Exposed to overnight financing and gaps, which are not priced here.",
            "Under 2 bars the fill model decides the result.",
        ),
        (
            "Qty",
            "Position size, set so that a stop-out costs the configured risk.",
            CONTEXT,
            "The stop was close to the entry, so costs weigh more.",
            "The stop was far from the entry.",
        ),
        (
            "Exit",
            "TP, TP1 and TP2 are targets, SL the stop, R_SL a stop moved to breakeven, FLAT a "
            "close by the strategy, END_OF_DATA the end of the history.",
            CONTEXT,
            "Mostly SL: targets are too far or entries too early.",
            "END_OF_DATA on more than the last trade usually points to wrong levels.",
        ),
        (
            "Fees",
            "Commission for the trade. Spread and slippage are inside the prices.",
            LOWER,
            "Large against net P&L: the trade was not worth taking.",
            "0 may mean the account charges through the spread.",
        ),
        (
            "Net P&L",
            "Result of the trade after costs.",
            HIGHER,
            "Sort by it to see whether a few trades carry the run.",
            "Sort the other way to find losses beyond the planned risk.",
        ),
    ],
    "context": [
        (
            "Bars after warm-up",
            "Bars on which the strategy was allowed to decide.",
            HIGHER,
            "A longer history covers more market conditions.",
            "A short history proves little, whatever the ratios say.",
        ),
        (
            "Data gaps",
            "Places where bars are further apart than one timeframe. Weekends count.",
            LOWER,
            "Beyond weekends and holidays, missing bars hide stops that would have been hit.",
            "The history is complete.",
        ),
        (
            "Spread, slippage, commission",
            "What each fill was charged, in price units.",
            BALANCE,
            "Higher than your broker: the test is pessimistic, which is the safe side.",
            "Lower than your broker: live results will be worse than this page.",
        ),
        (
            "Round-trip cost",
            "Spread plus slippage on both sides, per unit traded.",
            LOWER,
            "It must stay small against the distance to the stop.",
            "Costs hardly matter for this strategy.",
        ),
        (
            "Rejected entries",
            "Entry signals from which no valid order could be built.",
            LOWER,
            "The strategy produces invalid levels or sizes: check its log.",
            "0: every signal was usable.",
        ),
        (
            "Rejected closes",
            "Close signals that could not be used, for example with nothing left to close.",
            LOWER,
            "The strategy loses track of its open positions.",
            "0: every close was usable.",
        ),
    ],
}


def build_guide() -> dict[str, list[dict[str, str]]]:
    """:data:`GUIDE` as the objects the page draws."""
    return {
        section: [
            {
                "term": term,
                "meaning": meaning,
                "better": better,
                "high": when_high,
                "low": when_low,
            }
            for term, meaning, better, when_high, when_low in entries
        ]
        for section, entries in GUIDE.items()
    }
