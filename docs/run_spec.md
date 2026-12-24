# Run specs and the command line

A **run spec** is a JSON file that says how to run a scan: which filters,
which timeframes, which universe, how to score, and where to write the
results. The same file runs three ways:

- headless, with `Trade_Scanner_CLI.exe` (no window, no clicks);
- from Python, with `run_spec()`;
- in the app, with **Scans → Run From Spec…**.

A spec can express everything a saved preset can that changes a scan's
results. It cannot hold view-only settings (column layout, hidden rows and
columns, colour rules, the view toggles), and it has no "Omit previously
scanned" — that needs an app session.

## How a spec is resolved

Settings are taken in this order, and only keys that are present override:

1. **Built-in defaults** — the app as it opens: every filter at its default,
   no timeframe ticked (so the scan covers *Start → End*), Start 2025-01-01,
   End the latest data date, ETFs excluded, ADRs included.
2. **The base preset**, if `base.preset` names one — restored exactly as the
   app's preset loader restores it, including its migrations. As in the app,
   a preset that is not a Sequenced Run is re-anchored to the latest data
   date, keeping its saved window length.
3. **The spec's own keys.**

Validation is strict: an unknown key, a wrong type, an out-of-range number
or an unknown choice is an error that names the key and lists what is
valid. Nothing is silently ignored or clamped.

## The command line

`Trade_Scanner_CLI.exe` sits beside `Trade_Scanner_FH.exe` and reads the same
`scanner_data/` folder. From source, run `python -m trade_scanner_fh.cli` with
the environment variable `TRADE_SCANNER_FH_DATA_DIR` pointing at a
`scanner_data/` folder.

```text
Trade_Scanner_CLI scan (--spec FILE | --preset NAME) [--out PATH] [--allow-writes] [--quiet]
                       [--styled] [--toast] [--label TEXT]
Trade_Scanner_CLI validate --spec FILE
Trade_Scanner_CLI describe [--out FILE]
Trade_Scanner_CLI schedule add|list|remove|enable|disable|run|runs|progress|sync|daily-refresh ...
Trade_Scanner_CLI refresh TARGET [options] | refresh status | refresh stop        (9.4.0)
```

| Command | What it does |
|---|---|
| `scan` | Runs the spec. Writes the results and a run report, and prints the report (JSON) to stdout. Progress goes to stderr. `--preset NAME` (9.1.0) runs a saved preset as it stands: the same as a spec that is only `{"spec_version": 1, "base": {"preset": NAME}}`, with results defaulting to `<preset>_results.csv` in the current folder. `--toast` shows a Windows notification with the result. `--styled` (9.2.0) also writes `<results>.tsfh.parquet` beside the results: every column, including the hidden ones behind the app's red-on-fail cells, match colours and Chg, so the app's Runs tab opens the run styled. |
| `validate` | Resolves and checks the spec without scanning, and prints the periods it would scan and the resolved settings. |
| `describe` | Prints every filter family, setting, range, default and output column as JSON. This is how a program (or an LLM) finds out what it can set. |
| `schedule` | (9.1.0) Runs any of these commands (or `backtest`, or `refresh`) at set times through Windows Task Scheduler, with a toast and a record of each run. See the README's *Scheduled jobs and toasts*. 9.4.0: `schedule daily-refresh --at HH:MM [--days DAYS] [--name NAME] [--no-sweeps] [--allow-bulk] [--replace]` schedules the daily refresh. 10.0.1: `--within MIN` with `--at` starts any job at a random moment in the MIN minutes after its time (0 to 720; 0 = exactly on time; default 45 for a refresh, 0 for anything else); `schedule list` has `window`, `start_by` and `waiting` for it. 9.5.0: `schedule progress` prints what every running job is doing (JSON on stdout: step, done, total); `--window` opens the progress window. |
| `refresh` | (9.4.0) The app's data refreshes, with no window. **Writes the data folder.** See [Data refreshes](#data-refreshes-940) below. 9.5.0: `schedule add NAME --after JOB ...` runs a job when another has finished, and skips it when that one failed or was stopped |

The same commands can be typed in the app's **Command** tab (9.2.0); there a
`scan` runs in the window itself, so its filters and results show what ran.

**Where results go.** `--out PATH` wins; otherwise `output.path` in the spec;
otherwise `<spec name>_results.csv` next to the spec. A relative path in the
spec is relative to the spec file's folder. The report goes to
`<results name>.report.json` unless `output.report` says otherwise. Results
are never written inside `scanner_data/`.

**Read-only.** A scan never writes the store: no launch migrations, no
`eps_flag` pass, no scan history, and it does not count as a session scan.
The one exception is `refresh.revisions: "passers"`, which fetches estimate
revisions from finviz and merges them into the revisions store; the CLI
refuses it unless you pass `--allow-writes`. Since 9.1.0 such a run also
takes the app's one-copy guard for its whole run: it is refused while the app
is open on the same data folder, and the app cannot open while it runs.

Avoid running a scan while the app is updating data (an OHLCV update or a
fill): on Windows a file being read cannot be replaced, so the app's write of
that one file would fail and be retried on its next update.

### Data refreshes (9.4.0)

```text
Trade_Scanner_CLI refresh daily [--no-sweeps] [--allow-bulk] [--with-finnhub] [--force]
Trade_Scanner_CLI refresh universe|ohlcv|splits|nasdaq|yahoo-dates|earnings|reconcile [--force]
Trade_Scanner_CLI refresh ohlcv --deep N [--no-overwrite] | --missing-only | --tickers T1,T2
Trade_Scanner_CLI refresh zacks|finviz|finnhub [--mode bulk|gap|smart] [--tickers T1,T2]
Trade_Scanner_CLI refresh sector-map [--mode bulk|gap]
Trade_Scanner_CLI refresh attributes [--mode stale|gap]
Trade_Scanner_CLI refresh revisions
Trade_Scanner_CLI refresh status | stop
```

Each target is the Data-menu action of the same name, run with the same code.
`daily` is the app's launch sequence (store passes, universe, OHLCV update,
split artifacts, Nasdaq calendar + Yahoo slice, earnings smart refresh), then
the weekly finviz sweep (attributes, estimate revisions, new quarters) when it
is due (`--no-sweeps` leaves it out). `--force` runs a step that isn't due.

- **Unattended rules:**
  - an earnings smart refresh over 1,000 tickers is skipped unless
    `--allow-bulk`;
  - Zacks runs after Finviz; a symbol it doesn't know isn't a block, and a
    refusal counts as one only when AAPL is refused too (10.0.0);
  - a Zacks block gets new cookies from Firefox, out of sight (9.5.0); if that
    doesn't work, Zacks alone stops, is asked once more at the end (step
    `zacks-again`), and what is left comes first the next night (10.0.0);
  - a missing Zacks cookie or Finnhub key skips that source;
  - Nasdaq not answering for 5 calendar days in a row ends its sweep (9.7.0);
  - a newest session that came back without prices for many tickers is tried
    again at the end of the price update, then once more after the earnings
    (9.7.0; step `empty-prices`). A background job tests again every 15 minutes
    for up to 3 hours; a typed command doesn't wait;
  - a ticker Yahoo now has far less history for than the store keeps its stored
    prices (9.7.1); the update's last line counts them;
  - a weekly sweep that is due takes every ticker last fetched more than 5 days
    ago (9.7.1);
  - Zacks cookies older than 20 minutes are renewed before the first request;
    5 tickers in a row without an answer get one new connection, then Zacks
    stops with a warning; so does a fill where 5+ and 20%+ of the tickers got
    no answer (9.7.2);
  - after the price update, up to 200 trading tickers whose file starts late
    are asked for the days before it; one with 5+ of them is rebuilt, kept only
    if no priced day went missing (9.7.2); the update's last lines count them;
  - a weekly attribute refresh asks again for up to 300 "not found" tickers on
    a listed exchange that still trade and were listed 90+ days ago (9.7.2);
  - the ticker list is due by calendar days, like the sweeps (9.7.2);
  - a request without an answer is a failure, asked again once; a price update
    with more than 25 and more than 1% of them isn't marked done (10.0.0);
  - days Yahoo's daily history has no prices for are filled from its quote
    service or hourly prices until its own arrive (10.0.0);
  - a ticker you put on a skip list by hand is never asked about again (10.0.1);
  - Finviz is asked about ADRs, Zacks and Finnhub aren't; up to 50 companies whose
    next report is overdue while no calendar has a date for it are asked about
    as well (10.0.1);
  - a lost connection is waited for, up to 6 hours; a step silent for an hour is
    left behind with a warning (10.0.0);
  - a schema mismatch is refused.
- **The one-copy guard:** a refresh holds it for its whole run. If the app is
  open, the refresh is **handed to the app**, which runs it and toasts;
  `--no-handoff` refuses with exit 3 instead. If another refresh is running,
  it is refused (exit 3). `refresh stop` asks a running refresh to stop at the
  next ticker; the app's start-up message offers the same.
- **stdout** is the run report: `target`, `ok`, `exit_code`, `stopped`, and
  `steps`, each with `name`, `title`, `status` (`ok` / `skipped` /
  `warning` / `failed` / `stopped`), `summary`, `counts` and `seconds`. Then
  `warnings`, plus `handed_off: true` when the app took the refresh over.
  An earnings source's counts name in `newer` every ticker that got a newer
  quarter (10.0.1; `filled` only says the source had data); the step's own
  `newer` is how many tickers that were, and `quiet` how many were asked about
  without a report date.
  An earnings source's counts name in `not_covered` every ticker it has
  nothing for, each with what it said (10.0.1); `failures` has the first 25 of
  each kind.
  Progress goes to stderr, and every line also goes to
  `scanner_data/logs/refresh_<time>.log`.
- **Exit codes:** 0 done (warnings included); 1 a step failed; 2 an invalid
  option for that target; 3 refused (a refresh is running, or `--no-handoff`
  with the app open); 4 the store's schema doesn't match this build.
- **Scheduled runs (10.0.0) run in the app**, which the job opens minimized when
  it is closed and which stays open afterwards. The job watches, and runs the
  refresh itself if the app doesn't come up or ends on the way (`without_app` in
  the run's record). `--no-handoff` keeps the app out of it. A job starts up to
  45 minutes after its time (`schedule ... --within MIN` changes that, 10.0.1). When the app is closed it first asks "Run it
  minimized", "Open the app" or "Cancel this run" (60 seconds without an answer:
  minimized); `--no-prompt` in the job's command turns that off. A typed
  `refresh` never asks and never opens the app. Refresh jobs may run up to 72
  hours. 9.5.0: a running job shows a
  progress window in the tray (the README's *Watching a job run*).

**Exit codes**

| Code | Meaning |
|---|---|
| 0 | Success (also when nothing passes) |
| 1 | Unexpected error, or the scan crashed (finished periods are still written) |
| 2 | The spec is invalid (stdout lists every problem) |
| 3 | Writes refused — pass `--allow-writes`, or (9.1.0) close the app that is open on the same data folder |
| 4 | The store cannot serve the run: no universe, no cached OHLCV, no tickers left after the universe filters, or none of a lookup's tickers cached |
| 5 | (9.5.0) A background job was stopped from the progress window: a scan wrote nothing, a backtest keeps its finished scans. Not used by a typed command |

A ticker whose data cannot be read is listed in the report's `errors`; it
does not fail the run.

## The schema

```json
{
  "spec_version": 1,
  "description": "free text",
  "base": {"preset": "name as the Preset box shows it"},
  "window": {
    "timeframes": ["1M", "3M"],
    "start": "2025-01-01",
    "end": "latest",
    "custom_range": false,
    "sequenced": null,
    "omit_earlier_period_hits": false,
    "lookback_days": null
  },
  "universe": {
    "include_etf": false,
    "include_adr": true,
    "ipo_max_days": null,
    "tickers": null,
    "lookup_display_only": false
  },
  "earnings": {"dates_only": false, "data_only": false, "match_tolerance_days": 1},
  "indicators": {"hv_pct": {"mode": "display", "max_pct": 25}},
  "score": {"enabled": true, "method": "rank_avg", "keep_top_n": 30,
            "factors": [{"column": "hv_pct", "direction": "lower"}]},
  "refresh": {"revisions": "none", "over_cap": "cap"},
  "output": {"path": "results.csv", "format": "csv", "headers": "keys"},
  "color_rules": null
}
```

Only `spec_version` is required.

### window

| Key | Type | Default | Notes |
|---|---|---|---|
| `timeframes` | list of `1D` `1W` `1M` `3M` `6M` | `[]` | Each ends on End; run smallest first. |
| `start` | date | `2025-01-01` | The Custom range's start, and the single window's start when no timeframe is ticked. |
| `end` | date or `"latest"` | `"latest"` | The latest date in the OHLCV cache. |
| `custom_range` | bool | `false` | Adds a *Start → End* period after the timeframes. |
| `sequenced` | object or `null` | `null` | `{"start", "end", "n", "unit"}` — a Sequenced Run: chunks of `n` `days`/`weeks`/`months` walking back from `end`. Replaces timeframes and the custom range; cannot run with a Consecutive Beats filter on (the app locks it too). |
| `omit_earlier_period_hits` | bool | `false` | A ticker that passes an earlier period is not scanned in later ones. |
| `lookback_days` | int `1`..`1825` or `null` | `null` | **9.3.0.** One more window: the N calendar days ending at End, counted as the timeframes are (`30` = exactly `1M`), labelled `ND` (`45D`) and run after the timeframes. Cannot be combined with `custom_range` or `sequenced`; replaces a base preset's Custom range. Mainly for a backtest variant, whose window then moves with each as-of date. In the app (no N-day box) it becomes the Custom range of the same dates. |

### universe

| Key | Type | Default | Notes |
|---|---|---|---|
| `include_etf` | bool | `false` | |
| `include_adr` | bool | `true` | |
| `ipo_max_days` | 1–252 or `null` | `null` | IPO mode: only tickers with at most this many bars. |
| `tickers` | list, text, or `null` | `null` | Set → a **lookup** over these tickers instead of the universe. The universe filters do not apply. `BRK.B` matches `BRK-B`; finviz tags like `(HB)` are ignored. |
| `lookup_display_only` | bool | `false` | A lookup with every filter turned into Display Only, so every ticker is shown. |

The greylist (`greylist.txt`) applies to scans, as in the app.

### earnings

`dates_only` and `data_only` are the app's **Earnings Dates** and **Earnings
Data** toolbar toggles (require actual data instead of letting missing data
pass). `match_tolerance_days` (0–7) is the colour-match tolerance from
Settings.

### indicators

`{family key: {"mode": ..., setting: value, ...}}`. Run `describe` for every
family's key, settings, ranges and defaults.

- `mode` is `"off"`, `"filter"` or `"display"` (Display Only: computed and
  shown, failing values flagged, nothing removed).
- Some families have no Display Only (`min_price`, `top_pct`, …); finviz
  **Info** fields are display only.
- Two families have a setting that is itself called "mode" — Surge Detection's
  method and Earnings Reaction's method. In a spec they are `surge_mode` and
  `er_reaction_mode`, so `mode` always means off / filter / display.
- A number with more decimals than its control has is rounded the way the
  control rounds it.
- **Sector** and **Industry** (v9.0.0) take a list of names: `sectors` /
  `industries`, `match` (`"include"` keeps only those, `"exclude"` keeps the
  rest) and `keep_unknown` (keep stocks the app has no sector / industry for).
  An empty list keeps every stock, so the row only shows its column. Names
  match without regard to case. A stock's sector is finviz's where the app
  has it, else the sector map's, and your own override (Data → Sector /
  Industry Overrides…) wins over both — so your own group names work here
  too. These hold today's classification: a backtest refuses them unless
  `allow_non_pit` is set.

  ```json
  "indicators": {
    "sector": {"mode": "filter", "sectors": ["Technology", "Healthcare"]},
    "industry": {"mode": "filter", "match": "exclude",
                 "industries": ["Biotechnology"]}
  }
  ```

### score

The composite score (see the app's **Score…** dialog): `enabled`, `method`
(`rank_avg` average of percentile ranks, or `z_sum` average of capped
z-scores), `winsor` (1.5–5.0, for `z_sum`), `min_factors` (`null` = half the
active factors, rounded up), `keep_top_n` (0 = off), and `factors`, each
`{"column", "direction": "higher"|"lower", "weight": 0.1–10, "enabled"}`. A
factor's direction defaults to the family's own. Keys you give override the
base preset's score; `factors` replaces its list.

### refresh

`revisions`: `"none"` or `"passers"` — the app's *Refresh revisions for
passers*: run the funnel without the revision filters, refresh the passers'
estimate revisions that are older than the families' max fetch age, then run
the scan. Needs `--allow-writes`. `over_cap` decides what happens when more
tickers are stale than the refresh cap: `"cap"` refreshes the stalest up to
the cap, `"all"` refreshes all, `"skip"` refreshes none.

### output

| Key | Default | Notes |
|---|---|---|
| `path` | — | `.csv`, `.xlsx`, `.parquet` or `.json` |
| `format` | from the extension | |
| `headers` | `"keys"` | Column keys as `describe` lists them (`pct_gain`, `hv_pct`). `"labels"` uses the app's column names. |
| `report` | `<path name>.report.json` | |

CSV, Parquet and JSON hold one table with a `period` column first; XLSX has
one sheet per period. Values are raw numbers and dates, not formatted text.
Hidden helper columns and **Chg** (which depends on the app's scan history)
are never written. CSV and XLSX cells that a spreadsheet would read as a
formula are prefixed with `'`, as in the app's exports.

The **report** holds the resolved settings (as a spec that reproduces the
run), each period's dates, funnel stages and counts, notes and errors, the
newest OHLCV date, the store's location, the elapsed time, and which live
families are not point-in-time (current values, or since 9.3.0 the hindsight
Days Until ER families).

A scan run from the app's **Command tab** with `--out` writes the same report
(since 9.3.0; built by the same function, with `started` = when the scan
began), plus `name` and `source`.

Since 9.1.0 each period also lists its tickers in result order (`symbols`)
and the ones that are `new`: tickers the previous run that wrote the **same
report file** did not have in the same period. `new` is `null` when there is
nothing to compare with (a first run, a report from before 9.1.0, or no
output path), so a first run never reads as "everything is new". Keep the
output path fixed between runs (a scheduled job does) and `new` is the change
since last time.

### color_rules

**9.3.0.** The colour rules, in exactly the form a preset file stores them
under `"color_rules"`: a list of rules, `{"version": 2, "rules": [...]}`, or
`"default"` (the built-in rules). A spec's rules **replace** the base
preset's; `null` or no key keeps the base preset's (the built-in rules
without a base); `[]` turns colouring off. The easiest way to write rules is
to build them in **Color Rules…**, save a preset, and copy its
`"color_rules"`. `describe` lists the format under `sections.color_rules`
(every rule and condition key, the operators per condition kind, the colour
modes) with the built-in rules as an example.

| Rule key | Values |
|---|---|
| `name`, `id` | text (`id` optional: a rule without one gets `spec_rule_1`, `spec_rule_2`, …) |
| `enabled` | bool (default `true`) |
| `scope` | `row`, or `quarter` (tested per quarter; `{k}` in a column key = the quarter number) |
| `match` | `all` / `any` of the conditions |
| `conditions` | list of `{"kind", "column", "op", "value", "value2", "other", "days"}`; `kind` is `value`, `filter`, `date`, `quarter` or `earnings_match` |
| `target` | `row`, `columns` (with `target_columns`) or `matched` |
| `style` | `{"text": colour, "background": colour, "bold": bool}`; a colour is `{"mode": "none"|"fixed"|"random", "color": "#rrggbb", "palette": [...]}` |
| `skip_blank`, `expand_units` | bool |

Rules are ranked: the first is the strongest, separately for text colour,
background and bold. They colour the window when the spec is applied there,
the cells of an **XLSX** result, and `--styled` files (which keep them, so
the Runs tab reopens the run with them). CSV, parquet and JSON have no
colours. Colour rules never change which tickers pass.

## In the app

**Scans → Run From Spec…** resolves a spec, applies it to the panel, the
timeframes and the score — like loading a preset: the table clears, and the
base preset's columns, colours and hides apply — and then runs it (a lookup
if the spec lists tickers). Problems are listed instead of running. The
spec's `output` section is for the command line; in the app, results go to
the table and you export as usual.

**Scans → Save Run Spec…** writes the window's current settings as a spec:
the window, universe, earnings, score and refresh sections in full, and only
the filter families that differ from their defaults. Since 9.3.0 it also
writes the window's colour rules when they are not the built-in ones.

## From Python

```python
from trade_scanner_fh import run_spec

out = run_spec("my_scan.json")          # or a dict
out.frames["1M"]                        # a DataFrame per period
out.report["periods"][0]["funnel"]
```

`run_spec` raises `SpecError` (`.errors` lists the problems),
`WritesRefused`, or `StoreError`; it writes files only when the spec (or
`out_path=`) gives a path.

## Worked examples

Ready-to-run specs ship in [examples/](examples/): the two v9 presets'
settings (`growth_quiet_ranked.json`, `growth_quiet_strict.json`) and a
backtest config over them (`growth_quiet_study.json`). A test keeps every
one of them valid as the filter families change.

### 1. A saved preset over two timeframes

```json
{
  "spec_version": 1,
  "base": {"preset": "breakout 1d-6m"},
  "window": {"timeframes": ["1M", "3M"]},
  "output": {"path": "breakouts.xlsx"}
}
```

Everything else comes from the preset. The XLSX has a `1M` and a `3M` sheet;
`breakouts.report.json` has each period's funnel.

### 2. A ranked screen from scratch

No base: every family starts at its default, then the spec switches on the
gates as filters and the factors as Display Only, and keeps the 30 best by
score.

```json
{
  "spec_version": 1,
  "description": "Quiet growers, ranked",
  "window": {"timeframes": ["3M"]},
  "universe": {"include_adr": false},
  "indicators": {
    "min_price": {"mode": "filter", "floor": 10},
    "dollar_vol": {"mode": "filter", "lookback": 50, "min_dv": 20000000},
    "consec_eps_growth": {"mode": "filter", "min_count": 3, "backward_only": true},
    "days_since_er": {"mode": "filter", "min_days": 15, "max_days": 365},
    "hv_pct": {"mode": "display", "lookback": 20, "window": 252, "max_pct": 25},
    "atr_ratio": {"mode": "display", "short": 10, "long": 50},
    "rs_market": {"mode": "display", "lookback": 126},
    "ud_vol": {"mode": "display", "lookback": 50}
  },
  "score": {
    "enabled": true,
    "keep_top_n": 30,
    "factors": [
      {"column": "hv_pct", "direction": "lower"},
      {"column": "atr_ratio", "direction": "lower"},
      {"column": "rs_market", "direction": "higher"},
      {"column": "ud_vol", "direction": "higher"}
    ]
  },
  "output": {"path": "ranked.csv"}
}
```

`ranked.csv` has `period, symbol, score_rank, score, …` with the rows in Rank
order. Run `validate` first to see the periods and every resolved setting.

### 3. A lookup of a few tickers

```json
{
  "spec_version": 1,
  "base": {"preset": "breakout 1d-6m"},
  "window": {"timeframes": ["1M"]},
  "universe": {"tickers": ["NVDA", "BRK.B", "AGL(HB)"], "lookup_display_only": true},
  "output": {"path": "lookup.json"}
}
```

Every ticker is shown, with failing values flagged; the report's `lookup`
block says, per period, which tickers passed, which failed and on which
stage, and which were not in the cache. Score and Rank are not computed in a
lookup (they rank a ticker against the scan's survivors).

### What an error looks like

```text
$ Trade_Scanner_CLI validate --spec bad.json
{
  "ok": false,
  "exit_code": 2,
  "error": "invalid spec",
  "errors": [
    "indicators.hv_pct.max: unknown setting (did you mean \"max_pct\"?) — hv_pct takes: mode (off|filter|display); lookback (whole number 2..504, default 20); window (whole number 20..1260, default 252); min_pct (number 0.0..100.0, 2 decimals, default 0.0); max_pct (number 0.0..100.0, 2 decimals, default 100.0)"
  ]
}
```
