# Backtest harness

The backtest answers one question: **were a screen's signals followed by
better returns and more breakouts than its own base rate?**

For every as-of date D and every *variant* (a [run spec](run_spec.md)), it
runs the normal scan with End = D. That is the same resolver and scan code
the window and `Trade_Scanner_CLI scan` use, so the scan's point-in-time
rules are the ones under test. It keeps the passers with their factor values
and Score.

A separate step then reads the bars **after** D and measures what happened.
Only that step ever reads past D.

```text
Trade_Scanner_CLI backtest --config study.json [--out FOLDER] [--quiet]
```

From Python: `from trade_scanner_fh.backtest import run_backtest`.

The backtest is read-only. It writes only its output folder, and refuses one
inside the data directory.

## The config

```json
{
  "backtest_version": 1,
  "description": "Low-volatility bases vs the placebo",
  "variants": [
    {"name": "A", "description": "gates + HV Percentile <= 25 + ATR Ratio <= 0.75",
     "spec": {"spec_version": 1,
              "window": {"timeframes": ["1M"]},
              "indicators": {"sma1": {"mode": "off"}, "sma2": {"mode": "off"},
                             "sti": {"mode": "off"}, "dist_high": {"mode": "off"},
                             "pct_gain": {"mode": "off"}, "adr": {"mode": "off"},
                             "hv_pct": {"mode": "filter", "max_pct": 25},
                             "atr_ratio": {"mode": "filter", "short": 10,
                                           "long": 50, "max_ratio": 0.75}}}},
    {"name": "P", "spec": {"spec_version": 1,
                           "window": {"timeframes": ["1M"]},
                           "indicators": {"sma1": {"mode": "off"},
                                          "sma2": {"mode": "off"},
                                          "sti": {"mode": "off"},
                                          "dist_high": {"mode": "off"},
                                          "pct_gain": {"mode": "off"},
                                          "adr": {"mode": "off"}}},
     "score": "random"}
  ],
  "dates": {"start": "2024-01-01", "end": "auto", "cadence": "weekly"},
  "horizons": [20, 60],
  "benchmark": "SPY",
  "breakouts": {"new_high": {"base": 60, "within": 20},
                "pct_move": {"min_pct": 20, "within": 20}},
  "cooldown": 20,
  "hard_gates": ["min_price", "avg_vol", "dollar_vol"],
  "allow_non_pit": false,
  "bootstrap": {"reps": 1000},
  "seed": 1,
  "output": "study_out"
}
```

Only `backtest_version`, `variants` and `dates.start` are required. Every
other key has the default shown above. Relative paths (`spec_file`,
`output`) are relative to the config file. Every problem is reported with
its key and the valid choices, like the run spec's validator.

| Key | Meaning |
|---|---|
| `variants` | Each has a `name` and a run spec: `spec` (inline) or `spec_file` (a run spec JSON file). Optional: `baseline` and `score` (see below), `description`. |
| `dates.start` | The first as-of date. |
| `dates.end` | `"auto"` (default): the last session that still has the longest horizon after it. `"latest"`: the store's last session; later dates then count as N/A. Or a date. |
| `dates.cadence` | `"weekly"` (default): each week's last session, which is Friday's close, or Thursday's when Friday is a holiday. `{"sessions": N}`: every Nth session from the first. |
| `horizons` | Forward horizons in sessions (1–252). |
| `benchmark` | The excess-return benchmark, and the session calendar. |
| `breakouts.new_high` | Breakout A: a close above the highest High of the `base` sessions ending at D, within `within` sessions after D. |
| `breakouts.pct_move` | Breakout B: a close at least `min_pct`% above D's close, within `within` sessions. |
| `cooldown` | A ticker signalled again within this many sessions of its last *counted* signal counts once ("dedup" rows). 0 turns it off. |
| `hard_gates` | The families that define each variant's base rate (see Baseline). |
| `allow_non_pit` | Allow families whose values are today's, not as of each date (the finviz snapshot rows and the FCF/NI proxy). Every table is then flagged. |
| `bootstrap.reps` | Resamples for the 95% intervals (0 = standard error only). |
| `seed` | Seeds the bootstrap and the random score. Two runs with the same config and store are identical. |

### What a variant spec may hold

A variant's spec must give **exactly one window**: `window.timeframes` with
one of `1D 1W 1M 3M 6M`, and no custom range. The window ends at each as-of
date.

The harness refuses, with the reason:

- a Sequenced Run;
- a Lookup (`universe.tickers`), because the backtest scans the universe;
- `universe.ipo_max_days`, because listing age counts today's bars, not the
  bars at each date;
- `refresh.revisions = "passers"`, because a backtest never writes the store;
- a non-point-in-time family, unless `allow_non_pit` is set.

A spec starts from the app's defaults, which switch on the breakout set (the
two SMAs, Trend Intensity, Distance from High, % Gain and ADR%) and the
three liquidity floors. Switch off what the variant should not use.

### Baseline and score

- `baseline` is `"hard_gates"` (default) or another variant's name. The
  hard-gate baseline is the variant with every family off except the
  `hard_gates`, kept at the variant's own settings, and no Score. Each
  signal's **lift** is its outcome minus that date's baseline mean.
- `score` is `"spec"` (default: the spec's own Score, if it is on) or
  `"random"`: a deterministic random score per date and ticker. This is the
  placebo, whose quintiles should show no spread.

When a variant is scored, its signals are split into quintiles per date by
Rank (Q1 = the top fifth). The summary adds a Q1 − Q5 row.

## Outcomes

Entry is the as-of date's close. A horizon of h sessions ends at the h-th
session after D on the benchmark's calendar, valued at the ticker's last
close on or before it.

| Column | Meaning |
|---|---|
| `ret_h` | Close at the horizon / entry − 1 |
| `bench_h`, `excess_h` | The benchmark's return over the same sessions; `ret_h − bench_h` |
| `runup_h`, `drawdown_h` | Highest High / lowest Low inside the horizon, against the entry |
| `bo_high`, `bo_high_day`, `bo_base_high` | Breakout A: 1 / 0, the session of the first breakout, and the base High |
| `bo_pct`, `bo_pct_day` | Breakout B: 1 / 0, and the session of the first such close |
| `na_h`, `na_bo_high`, `na_bo_pct` | Why an outcome is N/A (blank when it has a value) |
| `base_*`, `lift_*` | That date's baseline mean, and the signal minus it |

**An outcome is N/A, never partial.** These cases are N/A:

- the ticker has no bar on D;
- the horizon runs past the store's last session;
- the ticker's bars end before the horizon;
- the window holds no bar at all;
- the base is shorter than `base` sessions;
- a split seam falls inside the window, on a ticker in the split-seam
  quarantine.

N/A outcomes are counted in the summary.

## Outputs

| File | What |
|---|---|
| `signals.csv` | Every signal: variant, date, ticker, quintile, `counted` (after the cooldown), the outcomes, the baseline and lift columns, then the scan's own columns |
| `summary.xlsx` | **Summary**: per variant × {raw, dedup} × {all, Q1–Q5, Q1 − Q5}: counts, mean / median / 95% interval of every outcome, hit rate (return > 0), beat rate (excess > 0), the breakout rates, baseline and lift. **Baseline by date**, **Limits**, **Variants** (each canonical spec), **Settings** |
| `summary.md` | The limits, the settings and one table per variant |
| `run.json` | Machine-readable: settings, variant keys and specs, scan counts, timings, peak memory, the funnel of every scan |
| `cache/` | One file per (variant, date) |

Intervals resample whole dates, because signals on one date move together.
The cache is keyed by the variant's resolved spec, the store's fingerprint
and the scan code. A stopped or crashed run resumes where it stopped, and a
changed store never reuses an old scan.

## Limits (printed at the top of every report)

- The universe is **today's**: tickers delisted or pruned since a date are
  missing (survivorship), and the ETF / ADR flags are today's.
- Estimate-revision history starts in July 2023, so a 60-day revision filter
  has no value before about September 2023.
- OHLCV depth is five years. Families with long lookbacks have no value on
  the earliest dates.
- Split-seam quarantine applies as in any scan.
- Estimates are the final consensus for reported quarters (the surprise and
  beat families), not the consensus as it stood on each date.
- EPS estimate revisions and the forward P/E are N/A around a split,
  including a split up to a year after the date: finviz restates per-share
  history only partly, so the guard looks ahead on purpose. Stocks that later
  split, often after big gains, lose those values on earlier dates.
- Prices are back-adjusted for splits and dividends as of each ticker's last
  refresh. Returns include dividends, and price-level gates (the $ floor,
  dollar volume) see today's adjustment basis.
- Signals are taken at the as-of date's close. There are no costs, slippage
  or position sizing.
