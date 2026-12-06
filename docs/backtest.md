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

The backtest is read-only. It writes only its output folder and the test
ledger beside it (see [The Scorecard](#the-scorecard)), and refuses either
inside the data directory.

## The config

A ready-to-run study over the two v9 presets is in
[examples/growth_quiet_study.json](examples/growth_quiet_study.json).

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
| `variants` | Each has a `name` and a run spec: `spec` (inline) or `spec_file` (a run spec JSON file). Optional: `baseline` and `score` (see below), `description`, `sweep` (see [Parameter sweeps](#parameter-sweeps)). |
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
| `statistics` | The Scorecard's settings (see [The Scorecard](#the-scorecard)). |

### What a variant spec may hold

A variant's spec must give **exactly one window**: `window.timeframes` with
one of `1D 1W 1M 3M 6M`, **or** (since 9.3.0) `window.lookback_days: N` with
no timeframe (`"timeframes": []`), and no custom range. The window ends at
each as-of date; a lookback is the N calendar days before it, counted as the
timeframes are (`30` scans exactly what `1M` does), so a 10-day or 45-day
screen moves with each date. The variant's window column shows `45D`.

The harness refuses, with the reason:

- a Sequenced Run;
- a Lookup (`universe.tickers`), because the backtest scans the universe;
- `universe.ipo_max_days`, because listing age counts today's bars, not the
  bars at each date;
- `refresh.revisions = "passers"`, because a backtest never writes the store;
- a non-point-in-time family, unless `allow_non_pit` is set: the snapshot
  families (finviz attributes, sector / industry) and the hindsight families
  Days Until ER / Days Until ER (Max), which read the report that actually
  came next. `describe` flags all of them (`point_in_time: false`, with a
  `point_in_time_note` since 9.3.0).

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

### Parameter sweeps

A variant's `sweep` turns it into one variant per combination of values:

```json
{"name": "A", "spec": {...},
 "sweep": {"indicators.hv_pct.max_pct": [15, 25, 35],
           "indicators.atr_ratio.max_ratio": [0.6, 0.75]}}
```

This makes six variants, `A[15,0.6]` to `A[35,0.75]`. Each path is a setting
inside the spec (`window`, `universe`, `earnings`, `indicators`, `score` or
`refresh`), and every combination is checked like any spec. Since 9.3.0 a
sweep can vary the window's length: `"window.lookback_days": [20, 30, 45, 60]`
(the spec gives `"timeframes": []`). A config may
expand to at most 50 variants: each one is a full set of scans. A swept
variant cannot be another variant's baseline. Every swept variant is counted
by the Scorecard's corrections, which is the point: trying many thresholds
and keeping the best is exactly what the corrections guard against.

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

## The Scorecard

The Scorecard answers "did this screen really differ from its base, after
allowing for every test I have run?" It is the first sheet of `summary.xlsx`
and the first table in `summary.md`.

**What is tested.** For each variant, its *counted* signals (after the
cooldown) are compared with its base on the same dates, on each **primary
metric**. A variant ranked by its own Score is also tested on Q1 − Q5. A
variant whose signals are its base (the placebo, or a variant whose only
filters are the hard gates) has no lift test. Only primary metrics are
corrected for; the Summary sheet describes everything else.

**For each test:**

| Column | Meaning |
|---|---|
| Effect | The signals' mean minus the base's mean on the same dates (each date's base weighted to its signal count), with its 95% interval |
| Trimmed | The same with the top and bottom `trim` of the signals and of the base removed first (returns only) |
| Chance beats base | For returns: the chance a signal beat a random base stock on the same date; 50% = no edge |
| Ratio | For rates: the signals' rate over the base's (1.3× = 30% more often) |
| Median shift | For returns: the Hodges–Lehmann estimate, the median of every same-date signal − base difference |
| p | Two-sided, from the bootstrap standard error of the tested statistic (the trimmed mean for returns unless `test_on` is `"mean"`; the rate difference for rates) |
| Holm p | Holm's correction over this run's tests **and every earlier test in the ledger on overlapping dates** |
| RW p | Romano–Wolf's correction over this run's tests; it allows for tests that move together |
| Smallest detectable | The smallest true effect this many signals would detect 80% of the time at the corrected level |
| Result | **significant: higher / lower** when both corrected p-values are below `alpha` |

**Intervals.** Every interval in the report, the Summary's included,
resamples the as-of dates in blocks of consecutive dates (a stationary
bootstrap). Outcome windows overlap from date to date (a 60-session outcome
spans a dozen weekly dates) and the same tickers signal week after week, so
resampling single dates would make intervals too narrow. The block length
defaults to the longest outcome window in dates.

**The ledger.** `backtest_ledger.json`, beside the output folder, records
every distinct test ever run: the variant's resolved spec, its base, the
test, the metric and the statistics settings, never the variant's name. A
re-run of the same test counts once. Holm counts every ledger test whose
dates overlap this run's, so trying screen after screen on the same years
cannot produce a false winner. Point `ledger` at another file to keep
separate families, or set it to `false`.

### statistics

```json
"statistics": {
  "primary": ["excess_20", "bo_pct", "bo_high"],
  "alpha": 0.05, "trim": 0.05, "test_on": "trimmed",
  "block": "auto", "mde": true, "ledger": true,
  "holdout": null, "placebo_seeds": 0,
  "edge_ratio": false, "stability": false, "rank_ic": false
}
```

| Key | Meaning |
|---|---|
| `primary` | The metrics corrected for. Default: the first horizon's excess return, the +`min_pct`% move rate and the new-high rate. Valid: `ret_H`, `excess_H`, `hit_H` (return > 0), `beat_H` (excess > 0), `runup_H`, `drawdown_H` for each horizon H, `bo_high`, `bo_pct`, and `edge_H` with `edge_ratio` on |
| `alpha` | The level (0.001–0.2) |
| `trim` | Trimmed from each tail (0–0.25) |
| `test_on` | `"trimmed"` (default) or `"mean"`: which statistic returns are tested on. Momentum profits live in the right tail, so the plain mean is always shown too |
| `block` | `"auto"` or a number of dates per block (1 = no blocks) |
| `mde` | Show the smallest detectable effect |
| `ledger` | `true` (beside the output folder), `false`, or a file name |
| `holdout` | Optional. `{"fraction": 0.3}` or `{"from": "YYYY-MM-DD"}`: the latest dates are held back and reported as their own period. Earlier dates whose outcome windows would reach into the held-back dates are left out of both |
| `placebo_seeds` | Optional. For each scored variant, re-rank its own signals at random this many times and show the Q1 − Q5 range chance alone produces |
| `edge_ratio` | Optional. Average run-up ÷ average drawdown, both in ATRs (14 sessions, as of the date), against the base's |
| `stability` | Optional. The tested effect by year, by market regime (the benchmark above or below its 200-session average on the date), and the share of quarters with a positive effect |
| `rank_ic` | Optional. For scored variants: the rank correlation between Score rank and outcome per date, averaged |

None of these settings changes a scan: changing them re-reads the cache.

## Outputs

| File | What |
|---|---|
| `signals.csv` | Every signal: variant, date, ticker, quintile, `counted` (after the cooldown), the outcomes, the baseline and lift columns, then the scan's own columns |
| `summary.xlsx` | **Scorecard** (above). **Summary**: per variant × {raw, dedup} × {all, Q1–Q5, Q1 − Q5}: counts, mean / trimmed mean / median / 95% interval of every outcome, hit rate (return > 0), beat rate (excess > 0), the breakout rates, baseline and lift. **Baseline by date**, **Limits**, **Variants** (each canonical spec), **Settings**, and a sheet per optional statistic that is on |
| `summary.md` | The limits, the Scorecard, the settings and one table per variant |
| `../backtest_ledger.json` | The test ledger (beside the output folder) |
| `run.json` | Machine-readable: settings, variant keys and specs, scan counts, timings, peak memory, the funnel of every scan |
| `cache/` | One file per (variant, date) |

Intervals resample blocks of whole dates, because signals on one date move
together and outcome windows overlap from date to date.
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
- **What is known at that close (9.3.0):** a report dated the as-of date
  counts only when it was filed **before the open**; one filed after the
  close (or at an unknown time) counts from the next session. Before 9.3.0
  every report dated the as-of date counted, so a daily earnings-event screen
  entered before the reaction it was picked for; results from older runs of
  such a screen are too good. (A live scan, whose End is the newest bar, still
  reads every stored report.)
