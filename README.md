# Trading Scanner — Finnhub Fork (`trade_scanner_fh`)

![Trading Scanner — full scan view](new_cover.png)

A PyQt6 desktop application, plus a command-line twin, that screens the
entire US equity universe (~12,800 symbols) against 166 filter families:
technical, momentum, volatility, volume, relative strength, sector and
industry, earnings, analyst estimate revisions and finviz's fundamentals.
Every filter is a three-state control — **off**, **filter**, or
**display-only** (compute and show the value, colour it red where it would
have failed, but don't drop the row) — so a scan can be tightened or explored
without re-running it. A composite score ranks what survives, and a backtest
harness tests a screen against its own base rate at past dates, with p-values
corrected for every test you have run.

Earnings coverage is the part that took the most work. Three independent
per-quarter sources (**Finviz**, **Zacks**, **Finnhub**), all on the adjusted
/ non-GAAP basis, are merged per fiscal-quarter slot under a fixed priority,
with two more sources (**Nasdaq**, **Yahoo**) supplying last/next report
dates. Every fill writes a raw audit capture first, so any merge decision can
be replayed without re-hitting an upstream.

**Not financial advice.** Informational and educational use only — read the
full [Disclaimer](#disclaimer) before relying on any output, and read the
[hotkey safety warning](#disclaimer) before pointing the automated-input
features at a live order-entry platform.

---

## Highlights

- **New in v10.0.2** — see the
  [changelog](#v1002--late-splits-and-dividends-reach-the-older-prices-2026-12):
  - **A split or dividend that Yahoo reports late now reaches the older prices.**
    The update missed it when that day was already stored, which left a false jump
    in the history, such as a 3x one in ETHA. A split that Yahoo takes back is
    noticed too.
  - **Tickers whose prices never took a split are held out of scans** until they
    are right. The check only knew prices converted twice.
- **New in v10.0.1** — see the
  [changelog](#v1001--not-covered-tickers-onto-a-skip-list-in-two-clicks-2026-12):
  - **Earnings of foreign companies (ADRs)** such as ARM, BABA, PDD and SHEL,
    from Finviz, in dollars per ADR. They used to be left out.
  - **Companies no calendar follows** are asked about again once their next
    report is overdue. They used to stop at their last stored quarter.
  - **A refresh says how many tickers got a new quarter**, and which, apart from
    how many a source merely had data for.
  - **Put not-covered tickers on a source's skip list** straight from the
    finished-jobs window, or in the app under **Data → Not-Covered Tickers…**:
    one list per source, with the ones that never report ticked for you.
  - **A random start for scheduled jobs.** Set how many minutes after its time a job
    may start, in the app's form or with `--within MIN`: a different moment each
    night, so no site sees a pattern.
  - **A report date that Nasdaq moved on no longer counts as a report** in the
    scans (Last Report Date, Days Since ER).
  - **Zacks is asked for share classes under its own name** (BRK.B, not BRK-B).
  - **The progress window stays open** until its job is over.
- **New in v10.0.0** — see the
  [changelog](#v1000--refreshes-that-arrive-in-the-app-minimized-2026-12):
  - **A scheduled refresh runs in the app.** The job opens it minimized (or uses
    the open one) and leaves it open, ready in the morning. If the app can't
    do it, the job does it without. Scans and backtests still run without the
    app.
  - **Zacks fills no longer stop at tickers Zacks doesn't know.** Its answer for
    an unknown symbol looks like its bot check, and five of them in a row ended
    the night's fill.
  - **Days without prices are filled** from two other Yahoo services until
    Yahoo's own daily prices arrive.
  - **A step counts as done only when its data arrived.** Failed tickers get a
    second try, a lost connection is waited for, and one that hangs is left
    behind.
  - **One weekly Finviz sweep instead of two**, about 5 hours shorter, which also
    finds quarters the calendar missed.
- **New in v9.7.2** — see the
  [changelog](#v972--nasdaq-answers-again-and-a-silent-zacks-is-reported-2026-12):
  - **The Nasdaq earnings calendar works again.** Since mid-December 2026
    Nasdaq ignored the requests the app sent (they named a 2020 browser), so
    every sweep failed while nasdaq.com opened fine in a browser.
  - **A Zacks fill that gets no answers stops and says so.** It used to wait
    20 seconds on every ticker left and report *ok*.
  - **A price history that starts too late is completed.** A ticker that changed
    its symbol could stay with only its newest days although Yahoo has its years.
  - **Small holes no longer hide** behind the reference ticker's shorter file.
- **New in v9.7.1** — see the
  [changelog](#v971--price-histories-are-kept-and-weekly-sweeps-are-complete-2026-12):
  - **Price history is never thrown away.** When a ticker stops trading or
    changes its symbol, Yahoo serves only its last day or so, and an automatic
    repair could replace years of prices with that. The stored history stays
    now, also through a split or dividend.
  - **The weekly Finviz sweeps are complete every week.** One that started at
    the same hour as the week before skipped nearly every ticker.
- **New in v9.7.0** — see the
  [changelog](#v970--scheduled-refreshes-repair-empty-prices-and-can-be-cancelled-2026-12):
  - **A night with empty prices repairs itself.** When Yahoo serves the newest
    session without prices, the update tries those tickers again at its end,
    and a scheduled refresh goes on testing every 15 minutes for up to 3
    hours. Whatever is still empty is fetched by the next update, so opening
    the app in the morning is enough.
  - **Cancel this run**, in the window a scheduled refresh asks with.
  - **The Nasdaq calendar gives up when Nasdaq doesn't answer**, after about
    5 minutes instead of 2 hours.
  - **A scheduled refresh reports what the app would**: why tickers failed,
    an update that gave up, a weekly sweep that was abandoned.
- **New in v9.6.0** — see the
  [changelog](#v960--a-finished-jobs-window-and-the-empty-price-check-fixed-2026-12):
  - **A finished-jobs window.** When the last background job ends, one window
    lists every job and step since you last closed it: what each did, the
    counts, warnings, failures, stops and the time taken. It stays until you
    close it; the toasts stay too.
  - **The empty-price check can't be fooled after midnight anymore.** A
    nightly update that crossed midnight could judge a stray next-day row and
    say nothing about a session that came back without prices.
  - **An empty bar is repaired by the next update** even when the settled
    volume came back lower.
- **New in v9.5.0** — see the
  [changelog](#v950--watch-chain-and-trust-your-background-jobs-2026-12):
  - **A progress window for background jobs.** Any scheduled scan, backtest
    or refresh that lasts more than a few seconds shows how far it is: the
    step, the count, the time left, a Stop button. It starts as a tray icon,
    so it never covers your screen, and closing it leaves the job running.
  - **"Running now"** in the Background jobs tab, and `schedule progress` on
    the command line.
  - **A stopped scan keeps your last results** instead of writing half a scan.
  - **Jobs can run one after another**: a scan when the daily refresh has
    finished, skipped when the refresh failed or was stopped.
  - **Zacks gets its new cookies by itself.** Firefox works out of sight and
    closes when the cookies have been tried; its window comes up only when the
    page needs you. Scheduled refreshes do it too (they used to stop Zacks).
- **New in v9.4.1** — see the
  [changelog](#v941--a-scheduled-refresh-asks-before-it-starts-2026-12):
  - **A scheduled refresh asks before it starts** when the app is closed:
    *Run in the background* or *Open the app*; after 60 seconds it runs in
    the background. `--no-prompt` (or the Background jobs form's box) turns
    the question off for a job.
  - **Refresh jobs may run up to 72 hours** in Task Scheduler (24 before).
- **New in v9.4.0** — see the
  [changelog](#v940--data-refreshes-from-the-command-line-and-on-a-schedule-report-date-and-split-fixes-2026-12):
  - **Data refreshes without the window:** `Trade_Scanner_CLI refresh daily`
    does what the app does at launch (plus the weekly finviz sweeps when
    due), and every refresh in the Data menu is a target.
  - **Scheduled refreshes with toasts:** `schedule daily-refresh --at HH:MM`,
    also in the Background jobs form. If the app is open, the app runs it.
  - **Fixes:** the daily Nasdaq sweep is marked done again; Days Since ER
    and the current-quarter data describe the same report; EPS revisions
    across a forward split have a value.
- **New in v9.3.0** — see the
  [changelog](#v930--colour-rules-in-specs-custom-backtest-lookbacks-point-in-time-fixes-2026-12):
  - **Colour rules in run specs.** A spec's `color_rules` replaces the base
    preset's rules (the same rules a preset file stores, so you can copy them
    from one made in the Color Rules dialog). The command line's Excel
    results are now coloured as the app's Excel export is.
  - **Saved runs reopen with their own colours**, whatever the window's
    rules are by then.
  - **Custom backtest lookbacks:** `window.lookback_days: N` gives a variant
    an N-day window that moves with each test date (sweepable).
  - **Point-in-time fixes:** a report filed **after the close** on a past End
    is no longer counted at that day's close (backtests and backdated scans;
    a live scan still sees tonight's reporters), and **Days Until ER** is now
    flagged as hindsight on a backdated scan.
  - A scan from the **Command tab** writes the command line's full report
    (the funnel included).
- **New in v9.2.0** — see the
  [changelog](#v920--the-command-tab-saved-runs-and-the-runs-tab-2026-12):
  - **A Command tab** beside the Log: type the command-line commands inside
    the app. A typed `scan` runs in the window itself, so the filter pane and
    results show exactly what ran; backtests and other commands run in the
    background with their progress shown.
  - **Every run made in the app is saved** and reopens exactly as it looked
    (red-on-fail cells, match colours, Chg) from the new **Runs tab** beside
    Results, which also finds command-line and background-job outputs, renders
    backtest reports, and searches by ticker. `scan --styled` (and a box in the
    Background jobs form) gives command-line runs the same in-app file.
  - A background job that finishes while the app is open offers to open its
    results.
  See [The Command and Runs tabs](#the-command-and-runs-tabs-v920).
- **New in v9.1.0** — see the
  [changelog](#v910--scheduled-jobs-and-toasts-from-the-command-line-store-guards-2026-12):
  - **Schedule anything the command line can run** (a preset or spec scan, a
    backtest, validate, describe) through Windows Task Scheduler, so it runs
    **whether or not the app is open**. Manage jobs with
    `Trade_Scanner_CLI schedule …` or the new **Background jobs** tab in
    `Scans → Schedule…`. Every run shows a toast and keeps a record. See
    [Scheduled jobs and toasts](#scheduled-jobs-and-toasts-v910).
  - **Toasts from the command line** (`--toast`), `scan --preset NAME` (no spec
    file needed), and run reports that list each period's tickers and which
    are **new** since the previous run.
  - A command-line run that writes (`--allow-writes`) is refused while the app
    is open on the same data folder.
  - Two store guards: earnings rows whose quarter ends after its report date
    are refused (the ones already stored are removed once, after a backup), and
    price bars with a close at or below zero are not written.
- **New in v9.0.0** — the release is summarised in the
  [changelog](#v900--filter-registry-command-line-backtest-with-a-scorecard-score-estimate-revisions-sector--industry-2026-12):
  - **A command line** (`Trade_Scanner_CLI.exe`) that runs the window's exact
    scan from a JSON run spec, with strict validation, a machine-readable
    schema (`describe`), JSON reports and exit codes, built to be scheduled
    and to be driven by an LLM safely. See
    [Command line, automation and working with an LLM](#command-line-automation-and-working-with-an-llm).
  - **A backtest with a Scorecard**: point-in-time scans at past dates, base
    rates, placebo and quintiles, then trimmed effects, block-bootstrap
    intervals and Holm / Romano–Wolf corrected p-values across every test in a
    ledger. See [Backtesting](#backtesting-v900).
  - **A composite score** (rank average or z-sum, Keep top N) and **22 new
    filter families**: base and range shape, ADX, RS line highs, up / down
    volume, earnings reaction, EPS- and revenue-price divergence, SUE, beats N
    of M, analyst estimate revisions, forward P/E compression, an FCF / net
    income proxy, and **sector and industry** with your own overrides.
  - **A declarative filter registry** under everything, a new filter pane
    (chips, categories, Favorites), and two presets (one ranked by the score).
- **166 filter families** (73 computed families plus finviz's 93 snapshot
  fields) across trend, momentum, volatility, volume / liquidity, relative
  strength, sector / industry, earnings and estimates, each with its own
  thresholds and the three-state mode.
- **Four surge-detection algorithms**, including an *ignition* mode that
  re-anchors a rally's start to the catalyst bar (first day with both a
  gain and a volume expansion).
- **Multi-source earnings** with per-slot priority dedup, gap-fill across
  sources, locally-derived YoY columns, and a report-only cross-source
  disagreement CSV.
- **Match-colour anchoring** — when an indicator date lands on an earnings
  date (±N days, tunable), the whole related cell group is tinted a stable
  per-(ticker, date) colour.
- **Multi-timeframe and sequenced runs**, with optional within-run and
  across-session de-duplication so each ticker surfaces in its earliest
  qualifying window.
- **Watchlist diffing**, an in-app scan scheduler, Quick Export, and a
  TradeStation bridge plus a per-row HOTKEY sender.
- **Lookup mode** (v8.0.1): run the current filters, timeframes and
  Sequenced Run over a typed list of tickers — exactly as set (only passers
  shown) or with every filter display-only (all shown, failures coloured) —
  with a per-ticker report of why anything is missing.
- **Store integrity as a first-class concern** (v6.0.0): responses can only
  supersede the range they cover, reported values merge across sources with
  per-column provenance, interior OHLCV gaps are detected and repaired, and
  every atomic write is `fsync`'d.
- **Reverse splits handled by corporate action, not by threshold** (v6.1.0):
  splits are told apart from spinoffs structurally (is `1/ratio` a whole
  number?), post-split momentum is reported in its own columns beside the
  buy-and-hold ones, price series that are discontinuous at an ex-date are
  quarantined, and an implausible EPS is judged against the close on its **own**
  period rather than today's — so a correctly restated figure is flagged, never
  deleted.
- **A refresh that returns garbage says so** (v6.1.1): a provider can serve a
  session with null prices, and the download still "succeeds". Every refresh
  now reports what fraction of the newest session came back null and warns
  (5% of the session, or 25% of any 400-ticker stretch, since v8.0.0), and
  `Data → Deep OHLCV Refresh…` can re-pull the last N **market** days for the
  whole store — the only action that can replace a bar which is present but
  wrong, since staleness is judged by a file's date alone.
- **A flagged session is followed until it is fixed** (v8.0.1): the session a
  null-bar warning flags is written down with the tickers whose bar was null;
  every later refresh re-reads exactly those bars and says "repaired" or "still
  null" — a partial run can never clear it — and a reminder shows at launch and
  on the status bar until it is. A null re-send can no longer overwrite a
  cached bar that has prices.
- **A quarantine that costs only what it must** (v6.1.2): the split-seam
  exclusion is now scoped to seams a scan can actually *read* — a
  discontinuity older than the window plus the longest indicator lookback is
  left alone, and ages out on its own as the window rolls forward. A step that
  matches the split ratio is no longer sufficient on its own either: the series
  level either side of the event has to have actually changed (a one-bar bad
  print is reported as a bad bar, not a seam), and where the ratio is small
  enough that a -50% day would fake it, the step must be an outlier against the
  ticker's own volatility. **64 tickers excluded → 41 listed, 31 dropped by a
  default scan.**
- **One series engine under all eight quarter-run filters** (v6.3.0): beats,
  consecutive YoY growth and accelerating quarters now share a primitive and
  all carry the same `Series` (Longest / Most Recent) and `Backward Only`
  controls, plus a per-type missing-quarter bridging allowance you can set.
  Backward Only is the "is the streak still *live*?" question — without it a
  growth filter passes a stock whose qualifying run ended eighteen months ago.
  Defaults reproduce each filter's prior behaviour exactly.
- **Diagnostics you can act on, and that remember what you did** (v6.3.0):
  the `missing_quarter` finding gained a re-fetch button and an attempt ledger,
  so a 525-ticker wall becomes a work queue that shrinks; the Zacks failure
  bucket `http_error` split into kinds that mean different things (a 404 is not
  a timeout); the stale-skip re-check became a dialog with a live count instead
  of a hardcoded rule that could not reach the 10,143-entry list it most needed
  to; and the cross-source disagreement report stopped erasing itself when two
  sources finalize in the same refresh.
- **Local-first**: everything lives in `scanner_data/` beside the executable.
  No account, no telemetry, no cloud dependency.

---

## Table of contents

### Using it

- [Getting started](#getting-started)
- [Credentials](#credentials)
- [Filling the data stores](#filling-the-data-stores)
- [Running a scan](#running-a-scan)
  - [The filter pane](#the-filter-pane-v900) ·
    [Filter families added in v9.0.0](#filter-families-added-in-v900) ·
    [Sector and industry](#sector-and-industry-v900) ·
    [Composite score](#composite-score-v900) ·
    [Presets shipped with v9.0.0](#presets-shipped-with-v900)
- [The Command and Runs tabs](#the-command-and-runs-tabs-v920)
- [Command line, automation and working with an LLM](#command-line-automation-and-working-with-an-llm)
  - [Scheduled jobs and toasts](#scheduled-jobs-and-toasts-v910)
- [Backtesting](#backtesting-v900)
- [Known limits and future work](#known-limits-and-future-work)
- [Troubleshooting](#troubleshooting)

### How it works

- [Architecture at a glance](#architecture-at-a-glance)
- [Module-by-module map](#module-by-module-map)
- [End-to-end data flow](#end-to-end-data-flow)
- [Key data structures](#key-data-structures)
- [Filter / indicator semantics — the three-state model](#filter--indicator-semantics--the-three-state-model)
- [Display-only mode & red-on-fail coloring](#display-only-mode--red-on-fail-coloring)
- [Quarter-series filters — beats, consecutive growth & accelerating quarters](#quarter-series-filters--beats-consecutive-growth--accelerating-quarters)
- [Match-color anchoring system](#match-color-anchoring-system)
- [Color rules](#color-rules-v800)

### Extending it

- [Adding a new indicator](#adding-a-new-indicator)
- [Adding or modifying a filter](#adding-or-modifying-a-filter)
- [Adding a new OHLCV data source](#adding-a-new-ohlcv-data-source-eg-polygon)
- [Adding a new earnings data source](#adding-a-new-earnings-data-source)
- [Editing mathematical assumptions of existing filters](#editing-mathematical-assumptions-of-existing-filters)

### Subsystems

- [The Zacks scraper subsystem](#the-zacks-scraper-subsystem)
  - [Failure taxonomy](#failure-taxonomy-v630)
- [The Finviz earnings scraper](#the-finviz-earnings-scraper-top-priority-source)
- [Cookie acquisition flow](#cookie-acquisition-flow-firefox)
- [GUI subsystem](#gui-subsystem)

### Reference

- [Storage layout](#storage-layout)
- [v9 module map](#v9-module-map)
- [Testing](#testing)
- [Build & deploy](#build--deploy)
- [Changelog](#changelog)
- [Critical invariants](#critical-invariants)
- [Disclaimer](#disclaimer)

---

## Getting started

### Install

Download the release archive, unzip it anywhere you can write to, and run
`Trade_Scanner_FH.exe` from inside the extracted folder. The same folder holds
`Trade_Scanner_CLI.exe`, the command-line program (see
[Command line](#command-line-automation-and-working-with-an-llm)); both use the
`scanner_data/` beside them.

> **Keep the folder together.** The build is PyInstaller `--onedir`: the exe
> loads its dependencies from the `_internal/` folder beside it, and it
> creates and reads `scanner_data/` in that same folder. Moving the exe out
> on its own will not work.

Running from source instead:

```bash
git clone https://github.com/troyfol/Qullamaggie-Scanner.git
cd Qullamaggie-Scanner
pip install -r requirements.txt
python launch_scanner.py                       # the app
python -m trade_scanner_fh.cli describe        # the command line
```

### Order of operations

| # | Step | Where | Needed for |
|---|------|-------|-----------|
| 1 | Launch; answer or skip the two credential prompts | First-launch dialogs | Finnhub + Zacks features |
| 2 | Let the **universe** and **OHLCV** downloads finish | Automatic, background | Any scan at all |
| 3 | *(Optional)* Set the **SEC contact email**, then Force Universe Refresh | Settings → Data menu | SEC EDGAR universe source |
| 4 | **Bulk Fill Sector Map** | Data menu | Relative-strength / sector-ETF filters |
| 5 | Fill **earnings dates** and **earnings history** | Data menu | Any earnings filter |
| 6 | *(Optional)* **Refresh Finviz Attributes** (also fills sector, industry and estimate revisions) | Data menu, or accept the launch offer | Finviz rows, Sector / Industry, revision filters |
| 7 | Configure the filter pane and **Run Scan**, or load a preset | Main window | Results |

Steps 3–6 are optional and depend on which filters you use. A price /
technical scan needs only steps 1–2.

### First launch

Two **optional** credential prompts appear before the main window. Both can
be skipped and set later.

Once the window opens, two things start automatically in the background:

- **Universe download** — the full US equity ticker list (NASDAQ FTP +
  GitHub; SEC EDGAR only if a contact email is configured). Written to
  `scanner_data/universe.csv`. Later launches re-run this only if the
  snapshot is older than 7 days.
- **OHLCV download** — up to 5 years of daily bars per ticker from yfinance
  into `scanner_data/ohlcv/`. **This is by far the longest first-run step**
  — thousands of rate-limited downloads. The toolbar's OHLCV status label
  turns green when it completes.

You can scan against whatever has cached so far, but full universe coverage
needs this download to finish.

---

## Credentials

Three independent credentials. None is required to launch; each unlocks one
subsystem.

| Credential | Set via | Stored in | Unlocks |
|-----------|---------|-----------|---------|
| **Finnhub API key** | First-launch prompt, or `Data → Set Finnhub API Key…` | Windows Credential Manager (keyring) | Finnhub earnings history fills, best-quality sector map |
| **Zacks cookies** | First-launch prompt, or `Data → Set Zacks Cookies…` / `Refresh Zacks Cookies (Open Browser)…` | `scanner_data/zacks_cookies.txt`, DPAPI-encrypted | Zacks per-quarter earnings history |
| **SEC contact email** | `Settings → Set SEC Contact Email…` | `scanner_data/sec_contact.txt` or the `SEC_CONTACT_EMAIL` env var | SEC EDGAR ticker-universe source |

**Getting Zacks cookies.** Open <https://zacks.com> in a logged-in browser →
DevTools → Application → Cookies → copy the full `key=value; key=value; …`
header string → paste it into the dialog. When Zacks' Imperva layer later
starts blocking, a fill gets new cookies by itself (9.5.0, also in a scheduled
refresh): Firefox, on a profile of its own, loads a page out of sight, and
closes once the cookies work. Its window comes up only when the page needs you.
Since v9.7.2 cookies older than 20 minutes are renewed that way before a fill's
first request (Zacks's token lasts about that long), and the profile keeps no
page cache on disk.
`Data → Refresh Zacks Cookies (Open Browser)…` does the same on request. See
[Cookie acquisition flow](#cookie-acquisition-flow-firefox).

**SEC contact email.** SEC EDGAR's fair-access policy requires a real contact
email in the request User-Agent. Without one the scanner simply skips the SEC
source and builds the universe from NASDAQ FTP + GitHub, which is already
comprehensive — so this is genuinely optional. To include it: set the email,
then `Data → Force Universe Refresh`. Set `SEC_CONTACT_EMAIL` in the
environment before first launch to have it active from the very first
universe download. The email is read file-first, then env var, then a
non-functional placeholder, and is never committed to source.

---

## Filling the data stores

### Sector map

`Data → Bulk Fill Sector Map` maps each ticker to its sector and the
corresponding SPDR sector ETF (used by the relative-strength filters). It
pulls from Finnhub `/stock/profile2` when a key is set, falling back to
FinanceDatabase and yfinance. Output: `scanner_data/sector_map.parquet`.
`Targeted Fill Sector Map` afterwards fills only what's still missing.

### Earnings dates (last / next report date)

| Action | Source | Notes |
|--------|--------|-------|
| `Data → Bulk Fill Earnings Dates (Nasdaq)` | Nasdaq calendar | Fast; ±90-day window. Best first step. |
| `Data → Targeted Fill Earnings Dates (Yahoo)` | yfinance | Gap-fills tickers Nasdaq missed. |

A once-per-day Nasdaq sweep also auto-fires at launch (toggle: `Data →
Auto-refresh Nasdaq calendar daily`), and the launch sequence chains an
earnings smart refresh after it so newly-reported quarters land in the same
session.

### Earnings history (per-quarter EPS / revenue)

| Action | Source | Notes |
|--------|--------|-------|
| `Data → Bulk Fill Earnings (Finviz)` | Finviz scraper | **Top-priority source** — adjusted EPS + revenue with real report dates. Paced slow; run the full universe overnight. |
| `Data → Gap / Spot Fill Earnings (Finviz)` | Finviz scraper | Gap = only tickers with no Finviz rows yet; Spot = one ticker on demand. |
| `Data → Bulk Fill Earnings (Zacks)` | Zacks scraper | ~6.5 h for the full universe; needs Zacks cookies. |
| `Data → Targeted Fill Earnings (Zacks)` | Zacks scraper | Only tickers with no rows yet — much faster than a bulk run. |
| `Data → Bulk / Gap / Spot Fill Earnings (Finnhub)` | Finnhub | Needs a Finnhub key. Resumable. |

All three history sources report the same adjusted (non-GAAP) figures, and
one ticker can carry rows from several sources covering different quarters.
Dedup is per fiscal-quarter slot: for each `(ticker, period_ending)` the
highest-priority source wins, **Finviz > Zacks > Finnhub**. Each fill
auto-reconciles the tickers it touched.

### Checking coverage

`Data → Diagnostics → Earnings Coverage Report` shows per-source coverage
(overlapping sets, since gap-fill lets one ticker carry rows from several
sources), the tickers with no coverage at all, and the most-recent reported
quarter per source. `Verify earnings_history Integrity` runs 15 schema /
policy checks with one-click auto-fix for the fixable ones, plus a dedicated
**Re-fetch these (N)…** action on `missing_quarter` — the one finding whose
remedy is a fetch rather than a rewrite.

### Finviz attributes, sector and industry

`Data → Refresh Finviz Attributes…` sweeps the universe for finviz's quote-page
snapshot (93 fields: valuation, ownership, margins, performance, Beta,
volatility) and, since v9.0.0, each stock's **finviz sector and industry**
from the same page. It is paced (about 4 s a ticker), runs in the background,
never blocks a scan and can be stopped at any time. It fetches tickers whose
attributes are more than 5 days old or missing, **plus any ticker with no sector /
industry yet**, so the first run after upgrading fills industry for the whole
universe in one pass. Since v10.0.0 the same page also gives the ticker's
**estimate revisions** and any **reported quarter** that isn't stored yet, so one
weekly sweep (about 11 hours) does what two did. The confirmation shows how many tickers are due and how
many of them are there only for their sector / industry.

Since v9.7.2 a refresh also asks again for up to 300 tickers finviz once
reported missing: on a listed exchange, still trading, and on the skip list for
90 days or more. One that has a page now leaves the skip list; one still missing
waits another 90 days.

`Gap Fill Finviz Attributes…` fetches only tickers with no attributes at all or
no sector / industry yet (new listings, tickers a stopped run never reached).
Every finviz earnings fetch and every estimate-revision fetch also refreshes
that ticker's attributes, sector and industry at no extra cost. A fund's page
lists no sector or industry; the app records that it asked, so funds are not
fetched again for it.

Outputs: `scanner_data/finviz_snapshot.parquet` and
`scanner_data/sector_industry.parquet`. See
[Sector and industry](#sector-and-industry-v900) for how they are used.

### Estimate revisions (v9.0.0)

`Data → Refresh Estimate Revisions…` keeps finviz's analyst-consensus history
(the daily EPS and sales estimates per fiscal period) for every
finviz-covered ticker, in `scanner_data/estimate_revisions/<TICKER>.parquet`.
It is paced like the attribute sweep, staleness-ordered and resumable; a full
first run is about 4–5 hours. Every finviz earnings fetch stores the history
too. The session bar's **Refresh revisions for passers** (saved with presets)
refreshes just the tickers that pass a scan before the revision filters run.
`Data → Estimate Revisions Coverage…` shows how current it is.

**Splits (9.4.0).** finviz restates a ticker's estimate history only partly
after a split: from about a year before the ex-date, with stray days left on
the old basis (NFLX's 2025 EPS mean drops ×0.1 on 2024-11-18 and flips back
and forth after it). Up to 9.3.0 an EPS revision near any split was N/A, and
on a backdated scan that looked past End. For a **whole-number forward split**
(2-for-1, 10-for-1…) the revision now undoes those flips, which it finds in
the mean itself: a change of exactly the split ratio, within 3%, inside the
split's window. So the revision has a value, and it is point-in-time. A jump
near the ratio but not on it leaves the revision N/A. On 100 forward-split
tickers this recovered 96% of the blanked revisions, with no more outliers
than those tickers' ordinary revisions. Reverse splits, 3-for-2 splits,
spin-offs and the forward P/E keep the guard.

### What runs automatically, and what you start

The app's launch is a chain. Since 9.4.0 the same chain can also run with the
app closed: `Trade_Scanner_CLI refresh daily`, or a scheduled daily refresh
([Data refreshes without the app](#data-refreshes-without-the-app-940)).

| Job | When it runs | How |
|---|---|---|
| Universe refresh | Launch, if `universe.csv` is 7+ days old | Automatic |
| OHLCV update | Launch, if a market close has passed since the last completed update. Staleness is judged by each file's last **date** | Automatic |
| Price-history hole repair | Inside that update: up to 200 tickers a run, each retried at most every 90 days, actively traded names first | Automatic |
| Split artifacts (seam quarantine, momentum anchors) | Every launch | Automatic |
| Nasdaq earnings calendar | First launch of each calendar day (`Data → Auto-refresh Nasdaq calendar daily`). A sweep that failed is retried at the next launch instead of being marked done | Automatic |
| Yahoo earnings dates | After the Nasdaq sweep: up to 150 out-of-date Yahoo-dated tickers a day | Automatic; a full fill is manual |
| Earnings smart refresh (finviz + Zacks) | After the calendars, for [tickers due a new quarter](#who-gets-an-earnings-update); asks first above 1,000 tickers | Automatic |
| Finviz attributes, sector and industry | **Offered** at launch when the last refresh is 7+ days old | Asks; never starts on its own |
| Estimate revisions | **Offered** weekly at launch | Asks; never starts on its own |
| Background jobs (9.1.0): scans, backtests, and since 9.4.0 data refreshes | At the times you set, through Windows Task Scheduler, app open or closed. Scans and backtests read the store; a refresh job updates it (handed to the app when the app is open) | Automatic once you add them ([Scheduled jobs](#scheduled-jobs-and-toasts-v910)) |
| Deep OHLCV Refresh, Force OHLCV Refresh, Download Missing Tickers Only, Rebuild Tickers… | When you choose them | Manual |
| Every Bulk / Gap / Spot earnings fill (finviz, Zacks, Finnhub) | When you choose them. **Finnhub never runs on its own** | Manual |
| Bulk / Targeted Fill Earnings Dates, Bulk / Targeted Fill Sector Map, Gap Fill Finviz Attributes, Re-check Stale Skips, Reconcile | When you choose them | Manual |

Run `Deep OHLCV Refresh` on a weekday evening, after the close: the newest
bar is provisional during the session, and over a weekend the provider is
still re-consolidating the week (see
[the null-bar incident](#v611--null-bar-detection-and-deep-refresh-2026-08-29)).

Finviz jobs share one request budget, so only one of them runs at a time (the
attribute refresh or gap fill, the revisions refresh, a finviz earnings fill);
starting a second says which one is running. On a first v9 run the attribute
refresh covers every stock and fund with a finviz page (about 12,000 at
about 4 s each, so well over half a day). It can be stopped at any point and
started again: tickers already fetched are no longer due.


---

## Running a scan

1. In the **filter pane** (left; see [The filter pane](#the-filter-pane-v900)),
   switch rows on. Each row is a three-state control:
   - **Off** — not computed, no column.
   - **Filter** — computed; rows below the threshold are dropped.
   - **Display Only** — computed and shown but *not* filtered; cells render
     **red** where the value would have failed.

   The threshold input stays editable in both modes.
2. Pick a **Timeframe** in the toolbar, or set a custom range / sequenced run.
3. Click **Run Scan**.
4. Use the **view-only checkboxes** beside the Timeframe dropdown (Earnings
   Dates / Earnings Data / Color Match Only) to filter what is *displayed*
   without re-scanning.

Once you have results: **Columns ▾** reorders and hides columns (layout saves
into presets); right-click rows or headers to delete, cut, or paste;
**Excel** exports the active or all periods to XLSX/CSV with optional cell
colouring; **Save Preset** stores the full filter + window + column layout to
`scanner_data/presets/{name}.json`.

### Pasting ticker lists (v8.0.2)

Every box that takes a list of tickers reads it the same way: Scans →
Lookup…, Manual Input → Send to Watchlist, Data → Rebuild Tickers…, the OHLCV
Blacklist and Greylist editors, the reference tickers in Settings →
Advanced…, and the Zacks / Finnhub / finviz / finviz attributes skip-list
editors.

- Separators: commas, semicolons, newlines, tabs and spaces — so a
  TradeStation column (one symbol per line) pastes as-is.
- Anything in parentheses is dropped: finviz tags such as `AGL(HB)` (hard to
  borrow) read as `AGL`, with or without a space before the tag.
- Upper-cased, a leading `$` dropped, duplicates removed in order. `$` and
  `^` *inside* a symbol are kept (`ABR$D`, `AIIA^` are real universe
  symbols).

The single-ticker Spot Fill prompts (Finnhub, finviz, Zacks, Yahoo) also drop
a pasted tag, so `AGL(HB)` fills AGL.

### Lookup mode (v8.0.1)

**Scans → Lookup…** runs the current filter panel over tickers you type
instead of the whole cached universe. Everything else is a regular scan: the
same OHLCV / earnings / finviz stores, the same timeframes, custom range or
Sequenced Run, the same earnings toolbar toggles. Results land in the table
exactly like a scan's (period dropdown, colour rules, exports, Send to
Watchlist) and replace what was on screen.

The dialog has the Manual Input STW form factor. Tickers are comma-separated
or one per line — a TradeStation column pastes as-is — and semicolons,
tabs and spaces work too; finviz tags in parentheses such as `(HB)` are
dropped, `$` prefixes and case are ignored, and `BRK.B` / `BRK/B` match the
store's `BRK-B` (see [Pasting ticker lists](#pasting-ticker-lists-v802)).
The last list and mode are remembered for the session. Two modes:

- **Apply filters as set** — a ticker failing any filter is not shown. On
  the same preset a lookup shows exactly the scan's passers from the list,
  with identical values.
- **All filters display-only** — every switched-on filter (finviz rows and
  Period Avg / Max included) becomes display-only, so every ticker with data
  is shown and failing values are coloured by the *Display-only value fails*
  rule. **Min Price** has no display-only form and is not applied in this
  mode (Close is always shown); **Omit intra-run** is ignored, or the first
  period would claim every ticker.

**Refresh earnings first (optional).** Two boxes in the dialog — one or
neither may be ticked:

- **Refresh earnings from finviz first**
- **Refresh earnings from all sources first** — finviz + zacks + finnhub, the
  same set as Data → Run Earnings Smart Refresh Now (the Nasdaq calendar, a
  whole-market date sweep that already runs daily, and Yahoo dates, a gap
  filler, are not part of it).

The refresh runs for the listed tickers that have cached OHLCV (finviz is
paced at about 4 s per ticker; the other two run alongside), with each
source's own skip list applied and the usual earnings progress bars. Each fill
saves and reconciles into the earnings store before it reports done, so the
lookup starts the moment the last source finishes and reads the fresh data.
If an earnings fill is already running, the lookup refuses and says so rather
than queueing behind it. **Stop** during the refresh cancels the whole lookup;
the progress panel's **Stop Earnings Refresh** stops only the refresh, and the
lookup then runs on the data as it stood (the report says so).

In both modes:

- **Top X Percentile is never applied** — it ranks a ticker's gain against
  the whole scan, and a lookup does not run the whole scan. The report says so.
- Universe pre-filters (Include ETF / ADR, IPO mode, greylist, blacklist,
  omit-previously-scanned) do not apply — the typed list is the universe —
  and benchmark tickers (SPY, sector ETFs) can be looked up.
- Tickers with no cached OHLCV are reported and skipped (Data → Rebuild
  Tickers can fetch one); nothing is downloaded.
- Row hides and the view toggles apply as for any scan.
- **A per-ticker report** goes to the log after every lookup, per period:
  how many are shown, then each other ticker with its reason — `failed —
  TSLA (Min Price ($10))`, `no data in the window`, `split-seam quarantine`,
  `error`, `passed but hidden by you`, `passed but hidden by a view toggle`,
  `already shown in an earlier period (Omit intra-run)`.
- Lookups never write the watchlist-diff baseline (`scan_history.json`),
  never count toward the session counter, and are invisible to the scheduler.

Implementation: `gui/lookup.py` (parsing, cache matching, the dialog, the
report), `scanner.lookup_params` (the parameter changes — display-only is
verified complete by building zero funnel stages with every filter on),
`run_scan(lookup=True)` (per-ticker outcomes), `MainWindow._run_lookup`, which
shares `_scan_timeframes` / `_scan_params_list` with `_run_scan`.

### The filter pane (v9.0.0)

The left side of the window is the **filter pane**, top to bottom:

- **Active filters**: one chip per live row, showing exactly the funnel's own
  stage text ("HV Percentile ≤ 25"). Filter chips are filled blue, Display
  Only chips are outlined in red. Click a chip to jump to its row; its **×**
  switches the row off.
- **Category pills**: Favorites, Trend, Gaps, Range / Volatility, Volume,
  Relative Strength, Sector / Industry, Earnings Dates, Earnings, Quarter
  Series, Revisions, Quality / Finviz and Options, each with its count of live
  rows. One category shows at a time.
- **The rows** of that category. Hover a row to see what it measures (and,
  for a few, that its values are today's, not point-in-time). A row's **☆**
  adds it to Favorites (shared by every preset, never saved in one).

Both top bars fold to one line. The pane keeps its width as the window grows.
The **Spec** button beside the presets opens *Run From Spec…* and *Save Run
Spec…* (see [Command line](#command-line-automation-and-working-with-an-llm)).
The pane is presentation only: every row exists from the start and holds its
value whether or not its category is showing, so scans, presets and specs are
unaffected by what is on screen.

### Filter families added in v9.0.0

All are off by default, three-state (Off / Filter / Display Only), with a
header tooltip and cell tooltips that say what was measured. Unless marked,
each is **point-in-time**: it reads only data known at the scan's End, so a
backdated scan or a backtest sees what you would have seen that day.

| Family | Category | What it measures |
|---|---|---|
| Range % (base width) | Range / Volatility | (High − Low) / Low of the last N bars |
| Range Stair | Range / Volatility | Contracting ranges: short < mid < long, the short one under a maximum |
| Position in Base | Range / Volatility | Where the close sits in the last N bars' range, 0–100 |
| BBW Percentile | Range / Volatility | Bollinger width's percentile over a year (HV Percentile's definition) |
| ADX | Trend | Wilder's ADX over a bounded span, so it doesn't depend on history depth |
| RS Line near High | Relative Strength | The stock / benchmark ratio within X% of its N-day high (S&P, Nasdaq or the sector ETF) |
| Up / Down Volume | Volume | Volume on up days over volume on down days, capped at 10 |
| Earnings Reaction % | Earnings | The move over N sessions after the last report (or the worst / average of the last N); before-the-open reports count the report day |
| EPS- and Revenue-Price Divergence (TTM) | Earnings | TTM growth minus the price change since the matching report |
| SUE (EPS / Revenue) | Earnings | Standardized surprise, analyst or time-series |
| EPS / Revenue Beats, N of last M | Earnings | Beats in the M newest fiscal quarters (a missing quarter is a miss) |
| EPS / Sales Estimate Revision, FY / NQ | Revisions | Change in the analyst consensus over 30 / 60 / 90 days for the current fiscal year or next quarter |
| Forward P/E Compression | Revisions | Forward P/E now over the same a year earlier |
| FCF / Net Income Proxy | Quality / Finviz | Finviz P/E ÷ P/FCF. **Current values, not point-in-time** |
| Sector, Industry | Sector / Industry | Keep only (or drop) the names you pick. **Not point-in-time** |

Analyst estimates also show as display columns (Curr Est EPS / Rev and Q-k
Est EPS / Rev inside the quarter blocks; hidden by default under Hide Q
Columns).

### Sector and industry (v9.0.0)

Each stock's sector comes from three layers, the later winning:

1. **The sector map** (`Bulk Fill Sector Map`): the app's long-standing
   sector, read through its sector ETF onto finviz's 11 sector names.
2. **finviz's own sector and industry** (about 145 industries), read from the
   quote page the attribute sweep and the earnings fills already download.
   Where finviz and the sector map disagree, **finviz wins** (in a 400-stock
   sample they disagreed on 13.6% of the stocks finviz lists).
3. **Your own override**: right-click a result row → *Set sector /
   industry…*, or `Data → Sector / Industry Overrides…` (edit or remove, with
   the scraped values beside yours). Overrides are saved in
   `scanner_data/sector_overrides.csv` (`ticker,sector,industry`; you may edit
   it by hand), apply to every preset, are never saved in one, and are never
   touched by a fill. They apply from the next scan.

An override sector can be one of the 11, a finviz industry name or your own
text (a custom group such as "AI Infrastructure"). **RS vs Sector** compares a
stock against its sector's SPDR ETF: a standard override sector moves that
ETF, a custom one does not (RS keeps the scraped sector's ETF).

The **Sector** and **Industry** rows (category *Sector / Industry*) take a
list of names from a searchable picker: *Only these* or *All but these*, and
*Keep stocks with none*. An empty list keeps every stock, so the row just
shows its column. Your own group names appear in the picker.

These are today's classifications. A backtest refuses them unless
`allow_non_pit` is set, because a stock's sector a year ago may have differed.

### Composite score (v9.0.0)

Hard filters decide which stocks are eligible; the **score** ranks the ones
that survived. Open it with **Score…** on the results bar.

- **Factors**: any numeric result column, each Higher or Lower is better
  (the family's own direction by default) with a weight.
- **Method**: *Rank average* (each factor's percentile rank among the
  survivors, averaged; a missing value scores 50) or *Z-sum* (capped z-scores;
  a missing value scores 0).
- **Min factors**: a row with fewer values gets no score (default: half the
  active factors, rounded up).
- **Keep top N** is a funnel stage: exactly N rows, ties at the cut broken by
  the table's order.

Rank and Score sit right after Ticker; a scored period is sorted by Rank. The
Score cell's tooltip lists every factor's value and points. Each period of a
multi-timeframe or Sequenced Run is scored on its own survivors. A ticker with
no volume over the window is left out of scoring entirely (a flat price would
otherwise read as the quietest stock on every volatility factor). **Apply** in
the dialog re-scores what is on screen without re-scanning. The score is saved
per preset; a preset from before v9.0.0 loads with scoring off.


### Presets shipped with v9.0.0

Two presets are added to `scanner_data/presets/` (a preset of the same name
is never overwritten). Both look for **growing companies whose stock is
quiet**: earnings and revenue growth that is still live, a report that beat
expectations and was not sold, then price action that is contracting rather
than extended. The same settings are in [docs/examples/](docs/examples/) as
run specs for the command line.

**Gates** (hard filters, both presets):

| Row | Setting |
|---|---|
| Minimum Price | ≥ $10 |
| Average Dollar Volume | ≥ $5M over 20 days |
| Consecutive YoY EPS Growth | ≥ 3 quarters, YoY ≥ 0%, Backward Only (the streak must still be live) |
| Consecutive YoY Rev Growth | ≥ 3 quarters, YoY ≥ 0%, Backward Only |
| Days Since Last Earnings | ≥ 15 (the report has been digested) |
| SUE — EPS | ≥ 1.5 (analyst method) |
| Earnings Reaction % | Last report, 3 sessions, ≥ −5% |

The breakout set that is on by default (the two SMAs, Trend Intensity,
Distance from High, % Gain, ADR%) and Average Volume (shares) are switched
off: these presets want what has *not* moved yet, and dollar volume already
covers liquidity.

**`v9 growth-quiet ranked`** (the intended default): eight factors in Display
Only, ranked by the composite score (rank average, equal weights), keeping
the **top 30**:

| Factor | Better |
|---|---|
| HV Percentile (20 / 252) | Lower |
| ATR Ratio (10 / 50) | Lower |
| EPS-Price Divergence (TTM) | Higher |
| EPS Estimate Revision — FY, 60 days | Higher |
| Up / Down Volume (50) | Higher |
| RS vs S&P 500 (126 days) | Higher |
| Range Stair, short leg % (20) | Lower |
| Position in Base (60) | Higher |

**`v9 growth-quiet strict`**: the same gates, with the factors as hard
filters (HV Percentile ≤ 25, ATR Ratio ≤ 0.75, divergence ≥ 25 points, FY EPS
revision ≥ 3%, up / down volume ≥ 1.2, RS vs S&P ≥ 1.0); Range Stair and
Position in Base stay Display Only; no score.

**Why these numbers.** The growth floor is 0%: the company grew in each of
the last three quarters against a year earlier. On a frozen copy of the data
(prices to 2026-11-06) the gates leave 95 of 2,562 liquid stocks, so the ranked
preset's top 30 is a real cut; a 10% floor left 38 and a 20% floor 14, too few
to rank. The price and dollar-volume floors are the app's defaults. The strict
preset is deliberately narrow: on that date it returned no stocks at all (ATR
Ratio ≤ 0.75 alone left 30 of the 2,562), so expect empty days.

**The gate count swings with the earnings calendar.** The **Days Since ER ≥
15** gate removes every stock that reported in the last two weeks, so in the
middle of earnings season it cuts far more: on 2026-11-06 it took the liquid
pool from 2,542 to 913, on 2026-12-04 only from 2,541 to 2,383. The same
spec left 93 stocks after all the gates on the first date and 279 on the
second. Neither number is wrong; compare counts only between dates at the
same point of the season.

**How the ranked preset backtested.** The ranked preset was run weekly from
January 2024 to August 2026 (136 dates, 30 picks each; 1,673 picks counted
after a 20-session cooldown) and compared with every liquid stock on the same
dates (price ≥ $10, dollar volume ≥ $5M; about 2,200 a date). The config is
[docs/examples/growth_quiet_study.json](docs/examples/growth_quiet_study.json);
its strict-preset variant was not run for this release. Frozen data, prices to
2026-11-06:

| Over the next 20 sessions | Picks against the liquid market | After correcting for every test |
|---|---|---|
| Excess return over SPY | +0.89 points (trimmed +0.84) | Not significant (Holm p 0.20) |
| A +20% move | 3.4 points less often (0.64×) | Significant: lower |
| A close above the 60-session high | 28.5 points more often (1.84×) | Significant: higher |
| Top fifth of the 30 minus the bottom fifth, excess return | +0.62 points | Not significant; random re-rankings of the same 30 did as well about half the time (p 0.49) |

What that means:

- The return edge is small, does not survive the correction for the 12 tests
  run on these dates, and shrank every year: +1.4 points in 2024, +0.7 in
  2025, +0.1 in 2026. Over 60 sessions there was none (−0.2 points).
- Fewer +20% moves is what "quiet" selects for.
- Most of the new-high lift comes from the score itself. Position in Base and
  RS favour stocks already near their high: the picks sat a median 2.9% below
  their 60-session high, the market 8.8%. Against market stocks the same
  distance from their high on the same date, the picks made a new high
  4.6 points more often (95% interval +1.7 to +7.3). That comparison was a
  follow-up check, not one of the corrected tests.
- The ranking inside the 30 does not sort returns (rank IC +0.01, interval
  includes zero).

Treat the ranked preset as a well-built watch list of growing, quiet stocks
near their highs, not as a proven return edge.


---

## The Command and Runs tabs (v9.2.0)

Two tabs bring the command line and past runs into the window: **Command**
beside the Log, and **Runs** beside Results.

### The Command tab

Type the same commands as `Trade_Scanner_CLI`, without the exe name (pasting
a line that starts with it also works). Up / Down walk the history, which is
kept between sessions; Tab completes commands, options and preset names;
`help` lists everything.

| You type | What happens |
|---|---|
| `scan --preset "breakout 1d-6m"` or `scan --spec FILE` (a lookup too) | Runs **in the window**, through the same path as `Scans → Run From Spec…`: the filter pane, dates and results show exactly what ran, Chg and the scan history update, and the run is saved for the Runs tab. `--out` writes the same results file and report the command line would (**9.3.0:** the full report: each period's funnel, notes, timings, store counts, the lookup section, with `started` = when the scan began; plus `name` and `source`); `--styled`, `--toast` and `--label` work too. A spec that writes estimate revisions still needs `--allow-writes`. |
| `validate --spec FILE` | Checks the spec and shows the periods it would scan. The window does not change. |
| `backtest …`, `describe …`, `schedule …` | Run as a separate command-line process; their progress streams into the tab, so a two-hour backtest never freezes the window. **Stop** ends it. |
| `presets`, `history`, `clear`, `version`, `help` | The tab's own. |

### Saved runs

Every scan or lookup that **finishes** in the app (typed in the window, from
the Command tab, or fired by the in-app scheduler) is saved as an *in-app run
file* in `app_runs\` beside `scanner_data\`. Stopped or failed runs are not
saved.

- **What it keeps:** every column of every period, including the hidden ones
  behind red-on-fail cells, match colours and Chg, plus the settings it ran
  with, its run report and (**9.3.0**) the colour rules it was painted with.
  It is a `.tsfh.parquet` file (any parquet reader opens it).
- **Retention:** the newest **300 runs or 5 GB**, whichever comes first.
  Runs marked **☆ Keep** in the Runs tab are never removed.
- `Settings → Save Every App Run (Runs Tab)` switches saving off.
- **Command-line and background-job runs** keep their usual outputs. Add
  `--styled` to `scan` (or tick **Also save an in-app file** in the
  Background jobs form) to also write `<results>.tsfh.parquet` beside the
  results, so they open styled too.

Opening a saved run shows it in the normal **Results** tab with a banner:
*Viewing a saved run: … · Load its settings · Back to live results*. The
filter pane is not touched until you click **Load its settings**; **Back to
live results** restores what was on screen. A new scan replaces the view.

**9.3.0:** a saved run is painted with **its own colour rules**, whatever the
window's rules are now; the window's rules are not changed by viewing, and
come back with *Back to live results* or a new scan. *Load its settings*
loads the run's colour rules too. A run saved before 9.3.0 has no rules of
its own and shows with the window's.

### The Runs tab

The Runs tab lists the app's saved runs, every background job's output folder,
and any folder you add (**Add folder…**, for example where your scripts write).
Search by name or folder, or type a **ticker** to find every run it appeared
in. Each kind opens its own way:

| Item | Opens as |
|---|---|
| Saved run (`.tsfh.parquet`) | The Results tab, styled exactly as it was |
| Backtest folder | Its `summary.md` rendered (the Scorecard tables), with buttons for the signals table, `summary.xlsx` and the folder |
| Results file (`.csv`, `.xlsx`, `.parquet`, `.json`) | A sortable table, a tab per Excel sheet; **Report** shows its run report |
| Run report (`.report.json`) | A readable page: each period's funnel, notes and settings |
| Markdown, logs, text | Rendered or as text |

A scan's results file, its report and its in-app file are shown once. **☆
Keep** and **Delete** work on the app's own saved runs only; nothing else is
ever changed from this tab.

### Background jobs that finish while the app is open

A bar above the results says so: *Background job finished: Evening sweep: 42
results, 7 new · Open · Dismiss*. **Open** shows the job's in-app file (with
`--styled`) or its results in the Runs tab. It never replaces what is on
screen by itself; `Settings → Open Finished Background Jobs Automatically`
opens it straight away when no scan is running.

## Command line, automation and working with an LLM

Since v9.0.0 every scan the window can run can also run **without the
window**, from a JSON *run spec*. The command line, the Python API and the
window's Scans menu all read a spec through one resolver and run literally the
same scan code, so a spec that works in one works in the others, with the same
rows and values. This makes the scanner scriptable: scheduled scans, a
regression check after a data refresh, or a model proposing screens that the
tool validates and runs.

The full schema, every setting and three worked examples are in
[docs/run_spec.md](docs/run_spec.md); the backtest config is in
[docs/backtest.md](docs/backtest.md). This section is the practical guide.

### Where the command line lives

| You have | Run | Data it reads |
|---|---|---|
| The release folder | `Trade_Scanner_CLI.exe` (a console program beside `Trade_Scanner_FH.exe`; both share `_internal\`) | `scanner_data\` beside the exes: the same store the app uses |
| The source | `python -m trade_scanner_fh.cli` from the repository root | `trade_scanner_fh/scanner_data/`, or any folder you name in `TRADE_SCANNER_FH_DATA_DIR` |

`TRADE_SCANNER_FH_DATA_DIR` works **only from source**. A packaged exe ignores it
on purpose (a user-writable variable must not be able to redirect a packaged
app's reads and writes), so the exes always use the folder they sit in. To try
something against a **copy** of your data, run from source and point the
variable at the copy.

### The commands

| Command | What it does | Writes |
|---|---|---|
| `describe [--out FILE]` | Every filter family (key, label, section, modes, each setting's type, range and default, its output columns, whether it is point-in-time, its score direction), every output column, the spec's sections and the exit codes, as JSON. | Only `--out` |
| `validate --spec FILE` | Resolves the spec exactly as a scan would (defaults, then a base preset, then the spec's own keys) and checks it against the registry. Prints the resolved settings, the periods it would scan and the newest date in the price cache. Scans nothing. | Nothing |
| `scan (--spec FILE \| --preset NAME) [--out FILE] [--allow-writes] [--quiet] [--styled] [--toast] [--label TEXT]` | Runs the scan. Results go to `--out` (or the spec's `output.path`, else `<spec>_results.csv`) as `.csv`, `.xlsx` (a sheet per period), `.parquet` or `.json`; the run report goes to stdout and beside the results as `<results>.report.json`. **9.1.0:** `--preset` runs a saved preset as it stands, with no spec file (results default to `<preset>_results.csv` in the current folder); `--toast` shows a Windows notification with the result. **9.2.0:** `--styled` also writes `<results>.tsfh.parquet`, the in-app file the Runs tab opens styled. | The results file and its report (and the in-app file with `--styled`) |
| `backtest --config FILE [--out DIR] [--quiet] [--toast] [--label TEXT]` | Runs a backtest: point-in-time scans at past dates, then what followed. See [Backtesting](#backtesting-v900). | Its output folder and the ledger beside it |
| `schedule add\|list\|remove\|enable\|disable\|run\|runs\|sync\|daily-refresh …` | **9.1.0.** Runs any of the commands above at set times through Windows Task Scheduler. See [Scheduled jobs and toasts](#scheduled-jobs-and-toasts-v910). **9.4.0:** `daily-refresh --at HH:MM` schedules the daily refresh. **9.4.1:** `--no-prompt` (no start window). **10.0.1:** `--within MIN` (a random start). **9.5.0:** `progress [--window]` says what is running (or opens the progress window). | Its job list (`scheduled_jobs.json`) and the Task Scheduler tasks; each run's record in `job_runs/` |
| `refresh daily\|universe\|ohlcv\|…\|status\|stop` | **9.4.0.** The app's data refreshes without the window; `daily` is what the app does at launch. See [Data refreshes without the app](#data-refreshes-without-the-app-940). | The data stores (it holds the app's one-copy guard; while the app is open it hands the refresh to the app) |

`--version` prints the version. Progress goes to **stderr**; the JSON result
goes to **stdout**, so a script can parse stdout and still show progress.

**Exit codes** (also listed by `describe`):

| Code | Meaning |
|---|---|
| 0 | Success, including a scan with zero passers |
| 1 | An unexpected error, or the scan itself crashed |
| 2 | The spec (or backtest config) is invalid: the JSON lists every problem |
| 3 | The spec asks for writes (`refresh.revisions = "passers"`) without `--allow-writes`, or (9.1.0) with it while the app, or another writing run, is open on the same data folder |
| 4 | The store cannot serve the run: no universe, nothing cached, none of the typed tickers cached |
| 5 | **9.5.0.** A background scan or backtest was stopped from the progress window. A scan wrote nothing; a backtest keeps the scans it finished |

### What a spec looks like

The smallest useful spec names a saved preset and a window:

```json
{
  "spec_version": 1,
  "base": {"preset": "breakout 1d-6m"},
  "window": {"timeframes": ["1M", "3M"], "end": "latest"},
  "output": {"path": "breakouts.xlsx"}
}
```

Without a `base`, every family starts at its built-in default (the app as it
opens), and the spec switches families on or off by key:

```json
"indicators": {
  "min_price":  {"mode": "filter", "floor": 10},
  "hv_pct":     {"mode": "display", "lookback": 20, "window": 252, "max_pct": 25},
  "sector":     {"mode": "filter", "sectors": ["Technology", "Healthcare"]}
}
```

`mode` is always `off`, `filter` (drop rows that fail) or `display` (compute
and flag, drop nothing). Set `universe.tickers` and the spec becomes a
**lookup** over those tickers. A `score` section turns on the composite score
and `keep_top_n`. The two presets shipped with v9.0.0 are also in
[docs/examples/](docs/examples/) as specs.

**9.3.0 — colour rules.** A top-level `color_rules` **replaces** the base
preset's colour rules (leave it out to keep them; `"default"` = the built-in
rules; `[]` = no colouring). It takes exactly what a preset file stores under
`"color_rules"` — a list of rules, or `{"version": 2, "rules": [...]}` — so
the easy way to write one is to build the rules in the Color Rules dialog,
save a preset, and copy them out of `presets\<name>.json`. Rules are checked
strictly (unknown keys, choices, colours like `"#4a90d9"`); `describe` lists
the format under `sections.color_rules`, with the built-in rules as an
example. They colour the window (when the spec is applied there), the cells
of an **XLSX** result (CSV / parquet / JSON have no colours) and `--styled`
files. A rule without an `id` gets a stable one (`spec_rule_1`, …).

```json
"color_rules": [
  {"name": "Big gainers", "scope": "row",
   "conditions": [{"kind": "value", "column": "pct_gain", "op": ">=", "value": 30}],
   "target": "columns", "target_columns": ["symbol", "pct_gain"],
   "style": {"background": {"mode": "fixed", "color": "#1d3f5c"}, "bold": true}}
]
```

**9.3.0 — custom lookbacks.** `window.lookback_days: N` (1..1825) adds a
window of the **N calendar days ending at End**, counted exactly as the
timeframe buttons are (1M = 30 days) and labelled `ND` (`45D`). It cannot be
combined with `custom_range` or `sequenced`. Its main use is a backtest
variant whose window moves with each test date (see
[Backtesting](#backtesting-v900)); in the window, which has no N-day button,
applying such a spec ticks the Custom range with the same dates.

**Specs are strict.** An unknown key, a value out of range or a setting the
family does not have is an error that names the key, lists what is valid with
its type, range and default, and suggests the nearest spelling:

```text
indicators.hv_pct.max: unknown setting (did you mean "max_pct"?) — hv_pct takes:
mode (off|filter|display); lookback (whole number 2..504, default 20); …
```

### The run report

`scan` prints one JSON object (also saved as `<results>.report.json`):

| Key | What it holds |
|---|---|
| `ok`, `exit_code` | The outcome |
| `store` | `data_dir`, `newest_ohlcv_date`, `cached_symbols`, `scanned_symbols` |
| `resolved` | The settings that ran, as a spec: re-running it reproduces the scan |
| `periods` | Per period: its dates, row count, **the funnel** (each stage with the rows before and after it), notes, errors, elapsed time. **9.1.0:** `symbols` (the tickers, in result order) and `new` (the ones the previous run that wrote the same report file did not have; `null` on a first run) |
| `warnings`, `notes`, `errors` | What the resolver or the scan reported |
| `non_point_in_time` | Live families whose values are not as of the scan's End: today's values (finviz attributes, sector / industry) and, **since 9.3.0**, the hindsight families Days Until ER / Days Until ER (Max), which read the report that actually came next. `describe` says why for each family (`point_in_time_note`) |
| `lookup` | For a lookup: per ticker and period, passed, failed (on which stage), or not cached |

The funnel is the most useful part for iterating: it says exactly which gate
removed how many tickers.

### Read-only by default

A scan never writes the store. It does not download prices or earnings, does
not run the app's start-up passes, and keeps no scan history. (Updating the
data is a separate command, `refresh` (9.4.0, [below](#data-refreshes-without-the-app-940)),
which writes by design.) Results can
never be written inside the data folder. The single exception is
`refresh.revisions = "passers"` (refresh the estimate revisions of the
tickers that pass before scoring them), which fetches from finviz and writes
`estimate_revisions/`. It needs `--allow-writes`; without it the run stops
with exit code 3 before scanning.

Reading the store while the app is open is safe: every write the app makes is
atomic, so a scan sees a file before or after a write, never half of one.

**Writes and the open app (9.1.0).** The app's write locks serialise writers
inside one process only, so a writing run beside the open app could race the
app's own revisions saves. An `--allow-writes` run therefore takes the app's
one-copy guard (the lock that stops a second copy of the app opening the same
data folder) for its whole run: while the app is open it is refused with exit
code 3, and while it runs the app will not open (its message says a
command-line or scheduled run is in progress). Read-only runs never take it.
`validate` reports `writes_blocked_by_open_app` for a spec that writes.

### Scheduled jobs and toasts (v9.1.0)

Any command above can run on its own at a set time on set days, through
Windows Task Scheduler: **whether or not the app is open**, as long as you
are logged on (the toast needs your desktop). A run missed while the PC was
off or asleep starts as soon as it can; a job never overlaps itself; a run
still going after 24 hours is stopped (a refresh job: 72 hours, since 9.4.1).

```text
Trade_Scanner_CLI schedule add "Evening sweep" --at 17:30 --days mon-fri scan --preset "breakout 1d-6m"
Trade_Scanner_CLI schedule add "Weekly study" --at 06:00 --days sat backtest --config C:\Scans\study.json
Trade_Scanner_CLI schedule daily-refresh --at 23:30 --within 90 --days daily   # between 23:30 and 01:00
Trade_Scanner_CLI schedule add "Morning scan" --after "Daily refresh" scan --preset "breakout 1d-6m"
Trade_Scanner_CLI schedule list                    # every job, its next start and last result
Trade_Scanner_CLI schedule run "Evening sweep"     # start it now, exactly as a scheduled start
Trade_Scanner_CLI schedule runs "Evening sweep"    # its recent runs
Trade_Scanner_CLI schedule disable "Evening sweep" # (enable to switch it back on)
Trade_Scanner_CLI schedule remove "Evening sweep"  # or: schedule remove --all
Trade_Scanner_CLI schedule progress                # what is running now (--window: the progress window)
Trade_Scanner_CLI schedule sync                    # re-register every job (after moving the folder)
```

- `--at` is local time (24-hour). `--days` takes `mon-fri` (the default),
  `daily`, `weekdays`, `weekends`, a list (`mon,wed,fri`) or a range that
  wraps (`fri-mon`). `--disabled` adds a job switched off; `--replace` changes
  the job of that name. Everything after the job's name and options is the
  command it runs (put `--` before it if you like).
- **A random start (10.0.1).** `--within 90`, or *Random start within* in the form,
  starts the job at a random moment in the 90 minutes after its time, a
  different one each time, so no web site is asked at the same minute every
  night. 0 to 720 minutes; 0 starts it exactly on time. Without it, a refresh
  has 45 minutes and every other job starts on time. The list shows both ends
  (`23:30-01:00`), and *any moment, by 01:00* while the start is still to come.
  Windows picks the moment; *Run now* starts at once.
- **One after another (9.5.0).** `--after "Daily refresh"` instead of `--at`
  runs the job when that one has finished; in the form, *When: After another
  job has finished*. It starts when **all** of the first job has ended, so on
  the days a daily refresh also runs the weekly Finviz sweep that can be the
  next evening (`--no-sweeps` on the refresh, with the sweep as a job of its
  own, keeps it to the nightly part). It is **skipped** when the first job
  failed or was stopped, and that job's toast says so; a job that only had
  warnings counts as finished. Jobs can follow one another in a row, and
  several can follow the same one (they start together). A loop is refused,
  and so is removing a job that others run after. When the app runs
  the refresh, the app starts what follows.
- The command is checked when you add the job: its spec or config must exist
  and a spec must validate; a saved preset must exist. Every path is made
  absolute, because a task does not start in the folder you typed it in. A
  preset scan without `--out` writes to `job_results\<job name>.csv`, a folder
  **beside** `scanner_data\` (the command line never writes inside it).
- **In the app**: `Scans → Schedule…` has two tabs. *In-app scans* is the
  scheduler as it was (it runs only while the app is open and keeps the
  window's watch-list diff). *Background jobs* adds, edits, removes and runs
  these jobs with a form that previews the exact command, and shows each
  job's next start and last result. The tab and the command line manage the
  same jobs. **9.2.0:** the form's *Also save an in-app file* box adds
  `--styled` to a scan job, so its runs open styled in the Runs tab, and a job
  that finishes while the app is open offers to open its results.

**What a run does.** The task starts `Trade_Scanner_FH.exe --run-job "<name>"`.
For a scan or a backtest that switch never opens the app or loads its
libraries, so there is no console, and it works beside an open app. A refresh
job has the app do the work since 10.0.0, opened minimized when it is closed: see
[Data refreshes without the app](#data-refreshes-without-the-app-940). A job
that lasts more than a few seconds brings up the
[progress window](#watching-a-job-run-950), in the tray. It runs the command,
then:

- shows a toast with the result: `Evening sweep: 42 results, 7 new` (the
  first period's count, the others after it; "new" once there is a previous
  run to compare with), `Weekly study: backtest done - 136 dates, 2 of 12
  tests significant`, or a warning with the reason when it failed;
- keeps a record in `scanner_data\job_runs\<job>\`: `<time>.json` (the
  summary, exit code, how long it took, where the results went, whether the
  toast was shown), `<time>.log` (everything the command printed) and
  `<time>.out.json` (its JSON output). The newest 30 runs are kept per job;
- returns the command's exit code, which Task Scheduler shows as the task's
  last result.

A job that writes (`scan --allow-writes`) is refused while the app is open
and its toast says so (see above).

**In Task Scheduler** the jobs are under `\Trade Scanner FH\store-<id>\`, one
folder per data folder, so a second copy of the app (or a copy of your data
used from source) never touches another's jobs. If you move the app's folder,
the app re-points the jobs at itself the next time it opens (or run
`schedule sync`); it also renews tasks an older version registered. A task you delete by hand in Task Scheduler is not put back
silently: the job shows "task missing" until you run `schedule sync` or press
Refresh in the tab. **Before deleting the app's folder, run
`schedule remove --all`**, which deletes every task and the folder; tasks left
behind would fail at their next start.

#### Watching a job run (9.5.0)

A background job that lasts more than about 4 seconds starts the **progress
window**: one window for every job running on the data folder, with a card
for each.

- **It starts as an icon in the tray**, so a job never covers what you are
  doing. Windows may keep new icons under the **^** arrow beside the clock;
  drag it out to keep it in view. Click it for the window, or point at it for
  one line per job. It opens on screen by itself only when you have just
  clicked *Run it minimized*, and then without taking the keyboard.
- **Each card shows** the step (*Step 3 of 9 - OHLCV update*), the count, about
  how long is left in that step, the steps done and to come, and the latest
  line of the log (**Open log** has all of it). A scan counts tickers in each
  period, a backtest its scans. Validate and describe have no count, and are
  normally over before the window would appear.
- **Closing or minimising it hides it in the tray; the job carries on.** It is
  a separate program that only reads what the jobs write, so nothing that
  happens to it can touch a run.
- **Stop** asks first, then the job stops at the next ticker. A refresh keeps
  what it fetched. A scan writes no results, so the last results file stays
  as it was. A backtest keeps the scans it finished, and the next run picks
  up from there. The weekly Finviz sweep is done only when it went through
  (10.0.0), so after a stop the next refresh goes on with the rest.
- **When a job ends** its card shows the result for 20 seconds. With nothing
  left running, the window closes itself; the toast comes as before, and the
  last job brings up the [finished-jobs window](#when-the-last-job-ends-960).

To open it again: **Show progress…** in the Background jobs tab, **Show its
progress** in the app's "a data refresh is running" message, or
`Trade_Scanner_CLI schedule progress --window`. The Background jobs tab also
shows *Running now* in the Last run column, and `schedule list` says it too.

#### When the last job ends (9.6.0)

When the last background job ends (the end of a chain, a job on its own, or
a refresh the open app ran for a job) the **finished-jobs window** comes up in
the middle of the screen, without taking the keyboard, and stays until you
close it.

- **It lists every job that finished since you last closed it**, oldest
  first: a chain, a whole night, or several nights if you leave it. A job that
  ends while it is open is added to it.
- **Each job** shows when it ran and for how long, its summary, then each step
  with its result. For a daily refresh: the universe, the OHLCV update
  (updated, errors and which tickers failed, and how many tickers of the
  newest session came back without prices), split artifacts, the Nasdaq
  calendar, Yahoo dates, the earnings refresh per source, and the weekly
  sweep (run or not due). A scan shows its periods' counts and the file it
  saved. A job that was skipped, stopped, cancelled or failed says so, and so
  does a warning. 9.7.0: a source's failures come with the reason and the
  tickers. 10.0.1: the earnings refresh and the weekly sweep name the tickers
  that got a new quarter. **Open log** has the whole log; **Copy** puts the list on the
  clipboard.
- **A button per source** (10.0.1), such as *Zacks: 142 not covered…*, opens the
  tickers it had nothing for, to put on that source's own skip list. See
  [Not-covered tickers](#not-covered-tickers-1001).
- **Closing it marks the list read**; the next window starts from there. The
  run records stay (`schedule runs`, the Background jobs tab). Logging off or
  shutting down is not reading: the list comes back next time.
- It is a separate program that reads the run records, like the progress window,
  and writes nothing but the skip lists you add to. The toasts come as before. To open it yourself:
  `Trade_Scanner_FH.exe --job-report --show`.

**Toasts on their own.** `scan --toast` and `backtest --toast` show the same
notification after an ordinary run; `--label` names it (default: the spec,
preset or config name). The command stays open a few seconds while the
notification shows, then exits. Toasts use the same Windows call as the app's
own (no extra component). Focus Assist / Do Not Disturb can hold them back;
the run record's `toast_shown` says whether Windows accepted one.

| | In-app scans | Background jobs |
|---|---|---|
| Runs | Only while the app is open | App open or closed (you logged on) |
| What | A saved preset | Anything the command line runs |
| Results | Quick Export to `scanner_data\exports\`; the window's Chg / watch-list diff | The command's own output; `new` in the report |
| Managed in | `Scans → Schedule…` → In-app scans | `Scans → Schedule…` → Background jobs, or `schedule` |

### Data refreshes without the app (9.4.0)

`Trade_Scanner_CLI refresh` runs the app's data refreshes with no window. A
**scheduled** refresh runs in the app instead, opened minimized for it (10.0.0,
below). The shortcut most people want:

```text
Trade_Scanner_CLI schedule daily-refresh --at 17:05
```

That schedules **the daily refresh** for 17:05 on weekdays (`--days` changes
that). It starts at a different time every day, up to 45 minutes later, so that
no site is asked at the same minute every night (`--within MIN` changes the 45,
10.0.1). It does **what the app does
when you open it**:

1. the store passes;
2. the universe (when 7+ days old);
3. the OHLCV update (skipped when no market close has happened since the
   last one, unless that one left bars without prices);
4. the split artifacts;
5. the Nasdaq calendar (once a day) and the Yahoo slice after it;
6. the earnings smart refresh (finviz, then Zacks), for
   [the tickers that are due](#who-gets-an-earnings-update);
7. if Yahoo had no prices for many tickers, another try at those (9.7.0,
   below);
8. if Zacks had to stop, one more try at what it left (10.0.0).

When it is due, it also runs the long weekly Finviz sweep the app only *offers*
at launch (~11 hours). One page per ticker gives its attributes, estimate
revisions and any quarter that isn't stored yet; up to 9.7.2 these were two
sweeps of the same pages, 5 hours longer. `--no-sweeps` leaves it out; schedule
it on its own if you prefer (`refresh attributes`). The daily refresh is the
same as
`schedule add "Daily refresh" --at 17:05 refresh daily`, and the app's
`Scans → Schedule… → Background jobs` form has it as *Daily refresh (what the
app does at launch)*.

Every refresh the Data menu has is a target:

| Command | Does |
|---|---|
| `refresh daily` | The launch sequence above (`--no-sweeps`, `--allow-bulk`) |
| `refresh universe` | The ticker universe (7-day guard; `--force` downloads now) |
| `refresh ohlcv` | Prices: the launch update; `--force` ignores the "already current" check, `--missing-only`, `--deep N` (the Deep OHLCV Refresh; `--no-overwrite`), `--tickers AAPL,MSFT` |
| `refresh splits` | The split seam list and momentum anchors |
| `refresh nasdaq` / `refresh yahoo-dates` | The earnings calendars |
| `refresh earnings` | The earnings smart refresh (`--allow-bulk`, `--with-finnhub`) |
| `refresh zacks` / `finviz` / `finnhub` | One source: `--mode bulk`, `--mode gap` (the default), `--mode smart`, or `--tickers` (a spot fill) |
| `refresh reconcile` | Rebuild `earnings_dates.parquet` from every source |
| `refresh sector-map` | The sector map (`--mode bulk` or `gap`) |
| `refresh attributes` | The Finviz sweep: attributes, sector and industry, estimate revisions, new quarters (`--mode stale` or `gap`) |
| `refresh revisions` | Estimate revisions alone |
| `refresh status` / `refresh stop` | What a running refresh is doing; ask it to stop at the next ticker |

**Where the app would ask, a refresh decides.**
- An earnings smart refresh of more than 1,000 tickers (usually a first fill
  or a recovery) is skipped and reported; `--allow-bulk` runs it.
- Zacks runs after Finviz, never beside it, and is asked for the companies it
  has quarters of first (10.0.0).
- **A symbol Zacks doesn't know isn't a block** (10.0.0). It sends such a request
  to its search page, whose bot check used to be read as one. A refusal now
  counts as a block only when AAPL, asked right after it, is refused too.
- A Zacks block gets new cookies from Firefox, out of sight, and the fill
  carries on (9.5.0). If that doesn't work, the window comes up for 5 minutes;
  then Zacks alone stops, is asked once more at the end of the refresh, half an
  hour later at the earliest, and what is still missing comes first the next
  night (10.0.0).
- Zacks that stops answering (5 tickers in a row time out) gets one new
  connection; if that doesn't help, it stops in the same way (9.7.2). A fill of
  any source where 5 or more tickers and 20% or more of them got no answer is a
  warning too.
- **One empty answer doesn't skip-list a company** (10.0.0). A ticker with a
  report date near today or a new listing is asked again after 1, 3, 7 and 14
  days, and a company that has reported lately according to any source is
  never put on a skip list. Doubtful entries that are on one already are asked
  again, up to 40 a night at Zacks.
- **A passed report date makes a stock due** (10.0.0), whichever calendar it came
  from, until the quarter is there.
- **A lost connection is waited for**, up to 6 hours, and the refresh goes on
  where it was (10.0.0). Tickers that failed once are asked a second time.
- **A step that gives no sign of life for an hour is left behind** with a warning,
  and the PC doesn't go to sleep while a refresh runs (10.0.0).
- No Zacks cookies or no Finnhub key: that source is skipped and reported.
- Nasdaq that doesn't answer for 5 calendar days in a row ends its sweep
  (9.7.0); it isn't marked done, so the next refresh tries again.
- A price store whose schema doesn't match this build is refused (exit 4);
  open the app, which asks.

The app's *Auto-refresh Nasdaq calendar daily* switch is honoured. Tickers a
source doesn't cover go on its skip list with a reason, as in the app, and
(9.7.0) the other failures go in the report behind *Show Last Zacks / Finviz
Failures…*.

**The app and a refresh share one clock.** When the OHLCV update, the Nasdaq
sweep and the weekly Finviz sweep last ran is kept per data folder in
`scanner_data\refresh_state.json`. The app's launch reads it too, so after a
scheduled refresh the app skips what is already done. (Up to 9.3.0 these
times were in the registry only, shared by every data folder of your user;
the app still writes both.)

**When Yahoo has no prices yet (9.7.0).** On some evenings and nights Yahoo
serves the newest session without prices for a while, then puts it right. An
update that ends with many empty bars (5% of the session, or a quarter of any
400 tickers in a row) tests 8 of them, the most traded. If Yahoo has prices
now, only the empty ones are fetched again, the most-traded first (about an
hour for 7,000). If not, its **quote service** is asked for the same session,
200 tickers a request, and usually has it (10.0.0). A scheduled refresh tests 6
well-known tickers before the two-hour download, too: when most of them have no
price yet, the calendar and the earnings go first. For what is still empty:

- **a background job** carries on with the calendar and the earnings, then
  tests again every 15 minutes for up to 3 hours, before any weekly sweep. The
  progress window shows how many are missing and when the next test is; *Stop*
  ends the waiting, and opening the app meanwhile offers to stop it, as usual.
- **the next update takes over**, in any case: an empty newest bar counts as
  missing, so opening the app, *Force OHLCV Refresh* or the next scheduled
  refresh fetches those tickers, though no new session has closed. A weekend
  run does it too.

The finished-jobs window says how it ended (*Empty prices: 7,061 of 7,093 empty
2026-12-17 bar(s) now have prices*). Nothing after the session is written, and
a bar that has a price is never replaced by an empty one.

**Older days without prices (10.0.0)** are filled from Yahoo's hourly prices, up
to 1,500 requests in an update. Against settled daily prices their closes were
within 0.04% (half of them) to 0.22% (9 of 10), and their volume 4–8% low. Each
filled day is noted in `price_fills.json` and asked for again for 30 days;
Yahoo's own daily bar replaces it as soon as it has a price.

**When an update counts as done (10.0.0).** A request Yahoo didn't answer is a
failure, not an update. Failed tickers are asked again at the end; with more
than 25 and more than 1% of them still failing, the update isn't marked done and
the next one carries on.

**When a scheduled refresh starts.** If the app is closed, a small window asks
**Run it minimized**, **Open the app** or **Cancel this run** (9.7.0), and counts
down 60 seconds before running it minimized (so an unattended night still runs;
closing the window does the same). *Open the app* does the same refresh with the
window on screen. *Cancel this run* updates nothing this time: the jobs that run
after it are skipped too, the run is listed as cancelled, and the next scheduled
one goes ahead. With the app open there is no question, a typed command line
never asks, and `--no-prompt` (or unticking *Ask at the start…* in the Background
jobs form) turns the window off for a job. A refresh job may run up to 72 hours
before Task Scheduler stops it (other jobs: 24).

**A scheduled refresh runs in the app (10.0.0).**

- **The app is closed:** the job opens it, minimized to the taskbar. An app opened
  this way starts nothing of its own and asks nothing; it runs the refresh, shows
  the toast, and **stays open**, so it is ready when you are. Start the app as
  usual (or click it in the taskbar) and that copy comes up.
- **The app is open:** it runs the refresh within a minute or so, once its own
  launch update and fills have finished. You can go on using it.
- **Closing the app while a refresh runs in it** asks first: *Keep it running,
  minimized* or *Stop it and close*. What it has fetched is kept either way.
- **The job watches over it.** If the app doesn't come up within 5 minutes, or
  ends unexpectedly on the way, the job does the refresh itself without the app
  and says so in its summary.
- `--no-handoff` in the job's command keeps the app out of it: the refresh runs
  without a window, and is refused (exit 3) while the app is open.

**One writer at a time.** A refresh writes the store, so whoever runs it holds
the app's one-copy guard for the whole run:

- **You type a refresh while the app is open.** It is **handed to the app**: the
  command line leaves it in `scanner_data\refresh_requests\`, and the app runs it
  as above and logs the result. `--no-handoff` refuses instead (exit 3). In the
  app, the Command tab's `refresh …` runs the same way.
- **You open the app while a refresh runs without it.** The app says what the
  refresh is doing ("Daily refresh - OHLCV update 8,200 of 14,776 (started
  17:05)") and offers **Stop it and open the app**: the refresh stops at the
  next ticker (what it fetched is kept) and the app opens. For a job, **Show its
  progress** opens the [progress window](#watching-a-job-run-950) instead (9.5.0).

**When to schedule it.** The first refresh after a market close updates every
ticker's prices, which takes about 2 hours; the app can be used meanwhile.
`schedule add` / `daily-refresh` and the form warn about two bad times (New York
time; they count how much later a random start may be):

- **Before 17:00 on a weekday:** today's bar isn't settled, so the update
  stops at the previous session.
- **About 20:00–21:20 on a weekday:** Yahoo serves the newest session null
  for many tickers, and an update then can store null prices. It happens on
  some nights after midnight too. The update tries again by itself (9.7.0,
  above).

A time between 17:05 and 19:15, or after 21:30, avoids both.

Each run shows a toast like `Daily refresh done (2h04m): OHLCV 14,776
updated; calendar 4,732 tickers; earnings 52 due, 41 filled`, keeps the usual
job record, and logs every line to `scanner_data\logs\refresh_<time>.log`.

### Keeping the data fresh for unattended runs

Since 9.4.0, schedule the [daily refresh](#data-refreshes-without-the-app-940)
before your scans: a background scan job reads whatever the store holds, and
`daily-refresh` is what fills it. A report's `store.newest_ohlcv_date` says
how fresh the data was.

When a run must **refuse** a stale store, use a script instead of a
background job (a background job runs one command, not a script). A
PowerShell job that refuses to scan a stale store, keeps dated results and
fails loudly:

```powershell
# run_daily_scan.ps1
$app  = "C:\Apps\Trade_Scanner_FH"                 # the unzipped release folder
$spec = "C:\Scans\growth_quiet_ranked.json"
$out  = "C:\Scans\results\{0:yyyy-MM-dd}" -f (Get-Date)
New-Item -ItemType Directory -Force $out | Out-Null

$v = & "$app\Trade_Scanner_CLI.exe" validate --spec $spec | Out-String | ConvertFrom-Json
if (-not $v.ok) { exit $v.exit_code }                         # 2: the spec is wrong
if ([datetime]$v.newest_ohlcv_date -lt (Get-Date).Date.AddDays(-4)) {
    Write-Error "price cache is stale ($($v.newest_ohlcv_date))"; exit 10
}

& "$app\Trade_Scanner_CLI.exe" scan --spec $spec --out "$out\results.csv" --quiet |
    Out-File -Encoding utf8 "$out\report.json"
exit $LASTEXITCODE
```

Register it with Task Scheduler (weekdays, after the app's daily update):

```powershell
schtasks /Create /TN "Scanner daily" /SC WEEKLY /D MON,TUE,WED,THU,FRI /ST 18:30 `
  /TR "powershell -NoProfile -ExecutionPolicy Bypass -File C:\Scans\run_daily_scan.ps1"
```

Pin `"end"` to a date instead of `"latest"` when you want a run that never
changes (an audit, or a regression check).

### Working with an LLM

The command line was designed so a language model can work with the scanner
safely: everything it needs to know is machine-readable, every mistake comes
back as a precise error, and nothing it runs can change your data.

**Give it the contract.** `Trade_Scanner_CLI describe --out describe.json`
produces the complete schema of what can be asked for: 166 families with
every setting's type, range and default, and every output column. Hand the
model that file plus [docs/run_spec.md](docs/run_spec.md) (and
[docs/backtest.md](docs/backtest.md) if it will backtest). It needs nothing
else, and it should not be asked to read the source to find setting names.

**The loop.**

1. The model writes a spec.
2. Run `validate`. Exit 2 means the JSON lists every problem with the valid
   alternatives; the model fixes the spec and validates again. Exit 0 shows
   the resolved settings and the periods, so the model can confirm the scan
   is the one it meant.
3. Run `scan` and give the model the report. The funnel says which gate
   removed how many tickers, so "too few results" becomes "the SUE gate
   removed 1,840 of 1,906; loosen it or drop it", not guesswork.
4. Repeat. Keep each spec the model produces: `resolved` in the report
   reproduces the exact scan later.
5. When a screen looks promising, test it with `backtest` before trusting it
   (below).

**Ask for evidence, not stories.** A backtest runs the spec at past dates,
point-in-time, and compares what its signals did with what the same day's
base pool did. Its **Scorecard** corrects every p-value for the number of
tests (Holm and Romano–Wolf), and a **ledger** (`backtest_ledger.json` beside
the output folder) remembers every test ever run on overlapping dates. That
matters most with a model in the loop: twenty variants tried in an afternoon
is twenty tests, and the correction counts all of them, even across
sessions. Good practice to put in the prompt:

- Declare the primary metrics before the first backtest
  (`statistics.primary`), and do not change them after seeing results.
- Keep a held-back period (`statistics.holdout`) and look at it once, at the
  end.
- Compare against the multi-seed placebo band (`statistics.placebo_seeds`).
- Report every variant tried, not just the best one.
- Treat "significant" as a reason to watch a screen, not to size a position.

**Guardrails.**

- Run an agent from source against a **copy** of the store
  (`TRADE_SCANNER_FH_DATA_DIR`). The command line is read-only anyway, but a
  copy keeps the original out of reach.
- Never pass `--allow-writes` to an agent's runs, and don't let an agent run
  `refresh` (it writes the store, and fetches from the sources at their pace).
- The model never needs the app's credentials (cookies, the SEC contact
  email, the Finnhub key): scanning and backtesting read only the stores.
  Don't paste any of them into a prompt.
- Results files are refused inside the data folder, so an agent cannot
  overwrite the store by naming an output path.

**A starting prompt**:

> You are helping me design stock screens for Trade Scanner FH. The tool is
> `Trade_Scanner_CLI.exe`. Use only families, settings and columns listed in
> `describe.json`; the spec format is in `run_spec.md`. For every change:
> write the spec, run `validate`, fix every error, then run `scan` and read
> the funnel. Keep each spec in its own file. Before any backtest, state the
> primary metrics and keep a held-back period. Report every variant you tried.

### Testing with the command line

- **Regression checks.** Pin `end` to a date and keep the results. Re-run the
  same spec after a code or data change and compare the two files. For the
  same store and code the output is deterministic, row for row.
- **Data checks.** A lookup spec over a handful of tickers with
  `lookup_display_only: true` shows every value for those tickers, failures
  flagged, plus why any ticker is missing.
- **From Python.** `from trade_scanner_fh import run_spec`;
  `run_spec("spec.json")` (or a dict) returns the per-period DataFrames and
  the report. It raises `SpecError` (`.errors` lists every problem),
  `WritesRefused` or `StoreError`, all importable from
  `trade_scanner_fh.runspec`, and writes files only when the spec's
  `output.path` or `out_path=` names one.
- **The developer suite.** `python -m pytest trade_scanner_fh/tests -q` (see
  [Testing](#testing)). `trade_scanner_fh/tests/_golden_master.py` captures every
  preset × window over a frozen store and compares two captures cell by cell;
  it is how every v9 phase proved it changed nothing it shouldn't have.

---

## Backtesting (v9.0.0)

`Trade_Scanner_CLI backtest --config study.json` answers one question: **did a
screen's signals do better than its own base pool would have?** For each
as-of date it runs the normal scan with End set to that date, exactly as the
app would have that day (point-in-time: nothing after the date is read), keeps
the passers with their values and Score, and only then, in a separate step
that is the only code allowed to look past the date, measures what followed.
The full reference is [docs/backtest.md](docs/backtest.md).

**A study** is a list of *variants* (each a run spec, inline or a file) over a
range of dates (weekly by default), compared on:

- forward return, excess return over a benchmark (SPY), run-up and drawdown
  at each horizon (20 and 60 sessions by default);
- two breakout events: a new high above the 60-session base, and a +20% move,
  each within 20 sessions;
- a **base rate** per date: the same spec with only the hard gates on (price,
  volume, dollar volume), or another variant; *lift* is signal minus that
  day's base;
- a **placebo** (random score) and quintiles by Rank for ranked screens.

**Each variant has exactly one window**: one timeframe (`1D` … `6M`) or,
since **9.3.0**, `window.lookback_days: N` with no timeframe — a window of the
N calendar days ending at each as-of date (`30` = exactly `1M`), so you can
test a 45-day or a 10-day screen. A sweep can vary it:
`"sweep": {"window.lookback_days": [20, 30, 45, 60]}`.

A repeat signal within the cooldown (20 sessions) counts once. Scans are
cached per variant and date (keyed by the spec, the store's fingerprint and
the scan code), so a stopped study resumes and a re-run is fast. Colour rules
are not part of the key: they never change a scan.

**What is known on a date (9.3.0).** A scan as of a past date reads only what
was public at that day's **close**: a report filed that day **before the
open** counts, one filed **after the close** (or at an unknown time) counts
from the next session. Before 9.3.0 every report dated on the as-of date
counted, so a daily-cadence earnings screen could "buy" at the close before
the reaction it was picked for. A live scan (End = the newest bar) still reads
every report the store holds.

**The Scorecard** (first sheet of `summary.xlsx`, and in `summary.md`) tests
each variant against its base on your declared **primary metrics** (default:
the first horizon's excess return, the +N% move rate and the new-high rate):

| Column | Meaning |
|---|---|
| Effect [95%] | Mean lift (or the rate difference) with its interval |
| Trimmed [95%] | Lift on 5%-per-tail trimmed means, signals and base trimmed alike |
| Chance beats base / ratio [95%] | Probability of superiority (how often a signal beat a same-day base stock); for a rate, the relative rate |
| Median shift | Hodges–Lehmann, within dates |
| p | From a block bootstrap that resamples whole runs of dates (outcome windows overlap) |
| Holm p, RW p | p corrected for every test in this study **and every earlier ledger test on overlapping dates** (Holm), and Romano–Wolf's step-down within the study |
| Smallest detectable | The minimum detectable effect at the corrected level |
| Result | "significant: higher / lower" only when **both** corrections clear 0.05 |

`backtest_ledger.json`, beside the output folder, remembers every test ever
run (keyed by what was tested, not by the variant's name), so trying twenty
variants is counted as twenty tests, across sessions.

Optional (`statistics` section): a held-back period, a multi-seed placebo
band, edge ratio, stability by year and market regime, rank IC, and
**parameter sweeps** (`sweep` on a variant: every combination of the listed
settings, up to 50 variants, all counted by the correction).

**Limits** (printed at the top of every report): no trades, costs or position
sizing; prices are split-adjusted (a price gate on an old date sees today's
adjusted price); only stocks in today's universe (survivorship); estimate
revisions start in July 2023; families that are not point-in-time (finviz
attributes, sector / industry, and Days Until ER, which reads the report that
actually came next) are refused unless `allow_non_pit` is set.

---

## Known limits and future work

**Data.**

- **A typed data refresh holds the store** (9.4.0). While `refresh` runs without
  the app, the app can't open until you stop it from the app's message; a full
  OHLCV update takes about 2 hours. A scheduled refresh runs in the app since
  10.0.0, which stays usable.
- **Background jobs need you logged on** (9.1.0). They run through Task
  Scheduler as you, so the toast can reach your desktop; a job missed while
  the PC was off runs when it next can.
- **History depth.** Five years of daily bars by default (`Settings →
  Advanced…`); estimate revisions only from July 2023 (finviz's history).
- **Survivorship.** The universe is today's listed stocks; delisted tickers are
  not in it.
- **Split-adjusted prices.** Yahoo's history is adjusted back from today, so
  an old bar of a serial reverse-splitter can read in the billions (BINI's
  nine reverse splits since 2023 put its 2021 closes near $4 quadrillion).
  These are correct adjusted values, but a backdated price gate sees them, not
  the price that traded.
- **Bad source data.** A few OTC tickers are served as garbage by Yahoo
  (PADEF: flat runs of values up to ±10³², negative prices, no volume).
  Rebuilding does not help; add such a ticker to the blacklist. It prints an
  "overflow encountered in cast" warning during scans but can never pass the
  price and volume gates.
- **Finviz attributes and sector / industry are current values.** No history
  is kept, so they are not point-in-time.

**Tabled for a later release** (owner, 2026-12-02):

1. **A portfolio layer for backtests**: a cap on concurrent positions,
   risk-based sizing from the stop distance, signal priority by Score, an
   equity curve, CAGR, maximum drawdown and exposure.
2. **Deeper and truer data for backtests**: more than five years of bars (a
   history-depth change plus a refetch), as-traded prices for the price-level
   gates (approximated: about 2,400 reverse splits in 11% of tickers over five
   years, and Yahoo's split ratio could not be confirmed for about 1 event in
   6), and a survivorship-free universe (needs a data source that keeps
   delisted tickers, usually paid).

**Recorded for a later release** (listed for 9.1 at v9.0.0; 9.1.0 shipped the
scheduling work instead).

- A real fundamentals source for operating cash flow ÷ net income and gross
  margin change year over year (the FCF / Net Income proxy reads finviz's
  ratios), and a review of the proxy.
- Anything the first backtest studies suggest about thresholds or weights.

**In the backlog.**

- Estimate revisions across a **reverse** split still use the split guard,
  which looks past a backdated End (9.4.0 put forward splits on one basis; for
  reverse splits the same method left extra outliers, and Yahoo's
  reverse-split ratios are unreliable).

---

## Troubleshooting

| Symptom | Fix |
|---------|-----|
| Scan returns few or no rows | First check the funnel log for `Min Price` cutting almost everything — that means null cached prices, not a filter problem; run `Data → Deep OHLCV Refresh…`. Otherwise the OHLCV download is unfinished: wait for the toolbar status to go green, or `Data → Download Missing Tickers Only`. |
| `WARNING - SUSPECT OHLCV REFRESH` after a refresh | The provider served the newest session with null prices — ≥ 5% of it overall, or ≥ 25% in some run of 400 consecutive tickers (v8.0.0; it was 50% overall, which missed a refresh that went bad part-way through). Treat every ticker's newest bar as suspect (volumes are understated too), wait for the session to settle, then `Data → Deep OHLCV Refresh…` over the whole store. Since v8.0.1 the session is also **watched**: the first update after the next close usually repairs it through its refetch overlap, and every update reports `OHLCV health: <date> re-checked — … now have prices, … still null` until it is resolved. **9.6.0:** the check judges the session the update aimed for (a run that crossed midnight used to judge a stray next-day row and stay silent), the refresh log carries its `Last-bar health:` line, and the next update repairs an empty bar even when the settled volume came back lower. **9.7.0:** usually nothing to do: the update tries the empty bars again at its end, a scheduled refresh keeps testing for up to 3 hours, and any later update (opening the app is one) fetches what is still empty. A Deep OHLCV Refresh is for settling the volumes at once too. |
| `⚠ 09-24 suspect` on the OHLCV status label, or an `OHLCV health reminder` line at launch | A flagged session has not yet been confirmed repaired (v8.0.1). The tooltip gives the counts. `Data → Deep OHLCV Refresh…` repairs it now; if the provider never supplies the missing prices (a handful of dead OTC names can stay null forever), `Data → Dismiss OHLCV Health Warnings…` clears the reminder — the bars themselves are not changed. A session clears on its own once fewer than 1% of its tickers **and** at most 10% of the bars flagged are still null. |
| Window jumps or gets stuck when dragged to another (narrower or differently scaled) monitor | Fixed in v8.0.1. The window could not be narrower than 2,116 px — every toolbar and filter row was a single line — so it could not fit a 1,080 / 1,440 / 1,536 px-wide monitor, and Windows' resize on a scale change was refused. Rows now wrap (minimum ≈ 880 px with the dark theme), and when a move settles on a different monitor a window bigger than that monitor is shrunk and pulled fully onto it. It never resizes mid-drag (a held mouse button means you are still dragging). The window does not grow back when you return to a bigger monitor — maximize or resize it. |
| `null re-sent bar(s) refused … (cached prices kept)` in the update summary | The provider re-sent a date you already hold with null prices, and the cached bar was kept (v8.0.1). Before v8.0.1 the null replaced it. Nothing to do; a large count means the provider is serving nulls — expect the suspect-refresh warning too. |
| A ticker you expect is missing | It may be hidden — check **Hidden ▾** on the ribbon and the scan's "Hidden rows" log line. Hides persist across scans and presets. |
| Cached bar is present but wrong (null price, stale volume) | `Data → Deep OHLCV Refresh…`. `Force OHLCV Refresh` re-checks staleness, which passes on any file whose last date is current: it fetches a newest bar without a price again (9.7.0), but not one with a wrong price or volume. |
| Universe missing SEC tickers | No SEC contact email — see [Credentials](#credentials). |
| Earnings filters all blank | Earnings parquets not filled — see [Filling the data stores](#filling-the-data-stores). |
| Zacks fill keeps pausing | Imperva is blocking. Since 9.5.0 the fill gets new cookies by itself; a Firefox window that comes up needs you: answer what it asks, or press F5 if it says *Pardon Our Interruption*. Blocked again and again: wait an hour or so, zacks.com may be holding back your connection. |
| A job that runs after another one didn't run | The first one failed, was stopped, or is switched off: the first job's toast and `Trade_Scanner_CLI schedule runs "<job>"` say which (9.5.0). |
| Prices look wrong (e.g. post-split) | `Data → Rebuild Tickers…` for the affected symbols. |
| A saved preset reports as unreadable | Check the file's ACL, not its contents — see the v5.5.0 note in the [Changelog](#changelog). |
| Need to re-pull the universe now | `Data → Force Universe Refresh` (ignores the 7-day staleness guard). |
| `Trade_Scanner_CLI` exits with code 2 | The spec is invalid; the JSON lists every problem with the valid choices. Run `validate --spec` until it exits 0. |
| `Trade_Scanner_CLI` exits with code 4 | The store cannot serve the run: no `universe.csv`, nothing cached, or none of a lookup's tickers cached. Check `store.data_dir` in the output. From source, `TRADE_SCANNER_FH_DATA_DIR` must point at a `scanner_data` folder. |
| `RuntimeWarning: overflow encountered in cast` during a scan | One ticker's prices are garbage at the source (PADEF is the known one). Harmless: its Price Z is N/A and it cannot pass the price / volume gates. Add it to the blacklist to silence it. |
| `Trade_Scanner_CLI` exits with code 3: "… is using this data folder" | A run with `--allow-writes` while the app (or another writing run) is open on the same data folder (9.1.0). Close the app and run it again, or set `refresh.revisions` to `"none"`. A scheduled job that hits this says so in its toast. |
| The finished-jobs window didn't come up | It comes up when the last job ends and no other job is running, and only when something finished since it was last closed (9.6.0). A refresh handed to the open app brings it up when the app has run it. `Trade_Scanner_FH.exe --job-report --show` opens it. |
| A scheduled refresh stays on *Empty prices* | Yahoo has no prices for the newest session yet; the job tests again every 15 minutes for up to 3 hours (9.7.0). *Stop* ends it: the next update, or opening the app, fetches those tickers. |
| `gave up after 5 days in a row that Nasdaq didn't answer` | Nasdaq was unreachable, or is holding back your connection (9.7.0). Report dates already saved stay; the next refresh tries again. If nasdaq.com doesn't open in your browser either, it is not the app. |
| A background job seems to do nothing | It shows a tray icon after about 4 seconds, possibly under the **^** arrow beside the clock (9.5.0). `Trade_Scanner_CLI schedule progress` says what is running. |
| The app says it is already running, but no window is open | A command-line or scheduled run that writes the store (`--allow-writes`) is in progress (9.1.0). Start the app when it finishes; `Trade_Scanner_CLI schedule runs <job>` shows what ran. |
| A scheduled job ran but no toast appeared | Focus Assist / Do Not Disturb holds notifications back. The job's record (`schedule runs <job>`, or `scanner_data\job_runs\<job>\`) has the result and `toast_shown`. A job runs only while you are logged on. |
| A run is missing from the Runs tab | Only finished runs are saved (not stopped or failed ones), and only while `Settings → Save Every App Run` is on. Command-line runs appear when their folder is listed (a background job's folder is listed automatically; **Add folder…** for others); they open styled only with `--styled`. Press **Refresh**. |
| Saved runs take too much space | `app_runs\` keeps the newest 300 runs or 5 GB. Delete runs you don't need in the Runs tab, un-☆ ones you no longer want to keep, or switch saving off in Settings. |
| A background job shows "task missing" | Its task was deleted in Task Scheduler. `Trade_Scanner_CLI schedule sync`, or Refresh in the Background jobs tab, registers it again; remove the job if you meant to stop it. |
| `earnings_history: refused N row(s) whose quarter ends after its report date` in the log | 9.1.0's guard. A source served a quarter dated after its own report (Finnhub does this for a few weeks after a non-calendar-fiscal-year company reports, then corrects it). Nothing to do: the corrected quarter is picked up by a later fill, and another source usually has it already. |
| `… bar(s) with a close <= 0 not written` in the OHLCV update summary | 9.1.0's guard: the provider served zero or negative prices (junk OTC listings, PADEF). Those bars are not saved; nothing to do. |
| RS vs Sector changed for some stocks after upgrading | Expected: finviz's sector now wins over the sector map, and RS follows the sector's ETF. Set an override (right-click → Set sector / industry…) to choose your own. |
| Industry is blank for most stocks | Run `Data → Refresh Finviz Attributes…` once (or accept the launch offer): it fetches every ticker with no sector / industry yet. |

Per-session logs land in `scanner_data/logs/` (`scan_*`, `ohlcv_*`,
`universe_*`, `bridge_*`) — check those first.

---

## Architecture at a glance

```text
┌──────────────────────────────────────────────────────────────────┐
│  GUI layer (PyQt6 main thread)                                   │
│   gui/main_window.py    MainWindow — toolbar, slots, menus       │
│   gui/earnings_coordinator.py  EarningsRefreshCoordinator —      │
│                         smart-refresh chaining, Nasdaq cadence,  │
│                         3-bar earnings progress panel            │
│   gui/widgets.py        IndicatorPanel, ResultsTable, LogPanel   │
│   gui/dialogs.py        Modal dialogs (sequenced run, cookies…)  │
│   gui/columns.py        ColumnManager — column order/hidden state│
│   gui/exports.py        ExportsController — XLSX/CSV + Quick Exp.│
│   gui/blacklists.py     BlacklistManager — per-source skip lists │
│   gui/scheduler.py      ScanScheduler + Schedule… dialog (F3)    │
│   gui/theme.py          Dark stylesheet                          │
└────────────────────┬─────────────────────────────────────────────┘
                     │ start worker
                     ▼
┌──────────────────────────────────────────────────────────────────┐
│  Worker layer (QThread)                                          │
│   gui/workers.py    ScanWorker, ZacksFillWorker,                 │
│                     FinnhubFillWorker, FinvizFillWorker,         │
│                     UpdateWorker, PrefetchWorker,                │
│                     UniverseWorker, UniverseRefreshWorker,       │
│                     SectorFillWorker, EarningsFillWorker,        │
│                     BridgeWorker, FirefoxCookieWaitWorker        │
└────────────────────┬─────────────────────────────────────────────┘
                     │ run_scan()
                     ▼
┌──────────────────────────────────────────────────────────────────┐
│  Pipeline layer                                                  │
│   scanner.py        ScanParams, _compute_ticker, _build_filter_  │
│                     stages, _compute_display_only_fails, run_scan│
│   indicators.py     23 pure indicator functions (SMA, ATR, RVOL…)│
└────────────────────┬─────────────────────────────────────────────┘
                     │ load_ohlcv() / load_earnings_*
                     ▼
┌──────────────────────────────────────────────────────────────────┐
│  Data layer                                                      │
│   data_engine.py        OHLCV cache (yfinance)                   │
│   ticker_universe.py    Universe download (NASDAQ FTP / GH / SEC)│
│   sector_map.py         Sector → ETF map                         │
│   earnings_cache.py     Schema/IO for earnings_dates.parquet     │
│   earnings_history.py   Schema/IO for earnings_history.parquet + │
│                         Zacks bulk/targeted fills                │
│   earnings_series.py    Quarter-run analytics (consecutive       │
│                         growth + accelerating quarters)          │
│   earnings_reconcile.py Multi-source priority chain unifier      │
│   earnings_raw.py       Append-only raw audit/replay layer       │
│   fill_framework.py     Shared checkpoint/flush/finalize/backoff │
│                         loop for the finviz/finnhub fill pair    │
│   scan_history.py       Watchlist-diff persistence (GUI-free)    │
│   nasdaq_fill.py        Nasdaq finance-calendars bulk fill       │
│   yahoo_fill.py         yfinance gap + spot fills                │
│   finnhub_fill.py       Finnhub deep-history bulk/gap/spot       │
│   finviz_fill.py        Finviz earnings bulk/gap/spot (top pri)  │
│   zacks_scraper.py      HTTP scraper (curl_cffi + Imperva bypass)│
│   zacks_browser.py      New Zacks cookies from Firefox, unseen   │
│   finnhub_client.py     Finnhub REST primitives                  │
│   finviz_client.py      Finviz ty=ea earningsData scrape         │
└──────────────────────────────────────────────────────────────────┘
                     │ persistent storage
                     ▼
┌──────────────────────────────────────────────────────────────────┐
│  scanner_data/  (per-user, sacred — survives all rebuilds)       │
│   ohlcv/*.parquet            per-ticker daily OHLCV (def. 5 yr)  │
│   universe.csv               NASDAQ + NYSE universe snapshot     │
│   sector_map.parquet         ticker → sector ETF                 │
│   earnings_dates.parquet     last/next dates (5-col + source)    │
│   earnings_history.parquet   per-quarter EPS+Rev                 │
│                              (Finviz + Zacks + Finnhub, gap-fill)│
│   earnings_raw/{source}/*.parquet   append-only audit per run    │
│   .finnhub_bulk_checkpoint.json  resumable bulk progress         │
│   .finviz_bulk_checkpoint.json   resumable bulk progress         │
│   .gap_fill_dedup_v1.done    one-time migration sentinel         │
│   zacks_cookies.txt          Imperva session tokens              │
│   firefox_zacks_profile/     persistent Firefox profile          │
│   blacklist.txt              universal ticker blacklist          │
│   zacks_blacklist.txt        Zacks-only skip list                │
│   finnhub_blacklist.txt      Finnhub-only skip list (ETFs)       │
│   finviz_blacklist.txt       Finviz-only skip list (uncovered)   │
│   user_config.json           Settings → Advanced… overrides      │
│   scan_history.json          watchlist-diff baselines + summary  │
│   schedules.json             scan-scheduler entries              │
│   earnings_disagreements.csv cross-source EPS disagreement report│
│   ohlcv_anomalies.csv        bad-bar findings (2 sources, merged)│
│   split_seam_skip.txt        quarantined tickers + newest seam   │
│   split_anchors.parquet      post-split momentum anchors         │
│   exports/                   Quick Export XLSX snapshots         │
│   ui_assets/                 generated spin-box arrow PNGs       │
│   presets/, logs/, ftp_raw/                                      │
└──────────────────────────────────────────────────────────────────┘
```

### Earnings data architecture

Five independent upstream sources, each with its own dedicated fill
module and per-source blacklist where applicable:

| Source      | Module                  | Writes to                                    | Blacklist                 | Cap                         |
| ----------- | ----------------------- | -------------------------------------------- | ------------------------- | --------------------------- |
| **Finviz**  | `finviz_fill.py`        | `earnings_history.parquet` (source=finviz)   | `finviz_blacklist.txt`    | 10 yr*                      |
| **Zacks**   | `earnings_history.py`   | `earnings_history.parquet` (source=zacks)    | `zacks_blacklist.txt`     | 10 yr*                      |
| **Finnhub** | `finnhub_fill.py`       | `earnings_history.parquet` (source=finnhub)  | `finnhub_blacklist.txt`   | 10 yr*                      |
| **Nasdaq**  | `nasdaq_fill.py`        | `earnings_dates.parquet` (source=nasdaq)     | (universe blacklist only) | ±90 d window                |
| **Yahoo**   | `yahoo_fill.py`         | `earnings_dates.parquet` (source=yahoo)      | (universe blacklist only) | (whatever yfinance returns) |

\* The history cap is `config.EARNINGS_HISTORY_YEARS` — default 10 (raised
from 5 on 2026-06-07), user-tunable via **Settings → Advanced…**
(`scanner_data/user_config.json`). All three history sources share it; a
save-time re-prune in `save_earnings_history` drops rows older than the cap.

Every fill writes its raw response to `earnings_raw/{source}/<run_id>.parquet`
before collapsing to the consumer schema, so reconciler logic can be
replayed against frozen captures without re-hitting upstreams. Files
older than `config.RAW_RETENTION_DAYS` (30) prune at app startup.

**Period_ending normalization**: every source stamps `period_ending` to
**day-1 of the fiscal-quarter month** at row construction (e.g. Finviz /
Finnhub returns `2026-03-31` → stored as `2026-03-01`). Zacks already uses
day-1 natively. The normalization makes `(ticker, period_ending)` a stable
cross-source dedup key. `report_date` is preserved exactly as supplied
(Finviz / Zacks: real announcement dates; Finnhub: announcement when
`/calendar/earnings` has it, else proxy).

**Gap-fill source policy on `earnings_history.parquet`**: `dedupe_history`
applies per-`(ticker, period_ending)` source priority — `finviz > zacks
> finnhub`. The highest-priority source wins each fiscal-quarter slot.
Rows from lower-priority sources on DIFFERENT periods survive as
gap-fill, so a single ticker can carry Finviz for most quarters + Zacks
for a quarter Finviz hasn't pulled + Finnhub for a quarter neither
covers. Dedup runs at WRITE time inside `save_earnings_history`, AND
read-side per consumer (the on-disk parquet legitimately keeps multiple
source rows per quarter; `get_ticker_history` and the scanner lookup
both re-dedup on read). Because all three sources are the same adjusted
basis (see below), there is no cross-basis mixing — every slot still
carries clear source provenance via the `source` column.

**Source reporting basis.** Every EPS source that writes
`earnings_history.parquet` is on the **adjusted / non-GAAP** (Street)
basis, verified empirically against the live parquet: finviz `epsActual`
matches Zacks ~98% to the penny, and Zacks vs Finnhub agree to the penny
at the median. (Finnhub's non-GAAP basis is also provable structurally —
100% of its rows satisfy `actual − estimate == surprise`, and analyst
estimates are always adjusted.) The GAAP source, SEC EDGAR, was removed
2026-05-31.

| Source  | Writes EPS/Rev into        | Basis                   | Estimates / surprise |
|---------|----------------------------|-------------------------|----------------------|
| Finviz  | `earnings_history.parquet` | adjusted / non-GAAP     | yes                  |
| Zacks   | `earnings_history.parquet` | adjusted / non-GAAP     | yes                  |
| Finnhub | `earnings_history.parquet` | adjusted / non-GAAP     | yes                  |
| Nasdaq  | `earnings_dates.parquet`   | n/a (dates only)        | no                   |
| Yahoo   | `earnings_dates.parquet`   | n/a (dates only)        | no                   |

The scanner's read-side dedup uses `dedupe_history(..., backfill_estimates=True)`:
when a slot's winner is missing estimate/surprise values, it inherits
them from a lower-priority same-slot row. Since all sources share the
adjusted basis, no basis correction is needed; YoY is recomputed from
the displayed reported EPS after dedup.

A one-time launch migration (`migrate_to_gap_fill_dedup`) re-dedups
the on-disk parquet under the new priority on first launch of the
updated build, sentineled at `scanner_data/.gap_fill_dedup_v1.done`.
Originals are preserved in `earnings_raw/` so a replay is always
available.

**Reconciler priority chain** for `earnings_dates.parquet`
(`earnings_reconcile.py`):

- `last_earnings`: nasdaq > yahoo > finviz > zacks > finnhub
- `next_earnings`: same chain. Live calendar feeds (nasdaq, yahoo)
  outrank history-derived sources; among history sources finviz leads
  (real announcement dates+times) and Finnhub stays last.
- `> today` filter applies to every source on `next_earnings` so a
  stale date from any source is cleared.
- Finnhub-history future rows with `report_date_proxy=True` are
  excluded from the next_earnings candidate set (period-end stand-ins
  don't count as real announcement dates).
- Source label collapses to `{src}_derived` (or bare `nasdaq`/`yahoo`
  for date-only sources) when both positions come from the same
  source, else `{last_src}+{next_src}_aug` for mixed.

Every fill auto-triggers a reconcile against its affected tickers so
later runs can't clobber a freshly-derived consolidation.

**Automation**: only the daily Nasdaq calendar sweep auto-fires at launch
(toggle: Data → "Auto-refresh Nasdaq calendar daily"; calendar-day check,
`NASDAQ_REFRESH_DAYS = 1`, so any new day re-sweeps regardless of clock
time). When that sweep + reconcile promotes a freshly-reported quarter,
the earnings smart-refresh is deferred so it runs in the *same* launch
against the just-updated calendar (see the smart-refresh section) — that
smart refresh is the one automatic trigger for the three history sources
(Finviz / Zacks / Finnhub). Their bulk + gap fills, and Yahoo, remain 100%
manual via menu actions. A second optional launch-time automation — the
OHLCV cache prefetch (`Settings → Advanced…`, default off) — touches only
the OHLCV parquet LRU, never earnings.

### Who gets an earnings update

Every refresh works this out again, after the report dates are up to date.

1. **Left out:** the ticker blacklist, funds, and per source its own skip list.
   Zacks and Finnhub also leave out foreign companies' shares (ADRs).
2. **Due**, if one of these is true:
   - there is no reported quarter on file;
   - a source has a report date that is newer than the newest report on file. A
     scheduled date that has passed counts, whichever source it came from. One
     that Nasdaq moved on doesn't (10.0.1): the passed day no longer names the
     company, and a new date follows within 30 days.
3. **Overdue without a date** (10.0.1): no calendar has a coming report, and the
   next one is more than two weeks late by the company's own rhythm (a quarter,
   a half-year). Up to 50 a night, most traded first, and each at most every two
   weeks. A company silent for more than 400 days has stopped reporting.
4. **How often:** a report of the last 21 days is asked for every night until its
   numbers are there, an older one every 5 days. A source that had nothing at
   all for a ticker is asked again after 1, 3, 7 and 14 days.
5. **Finviz first, then Zacks**, which also gets what it still owes from an
   earlier night and up to 40 doubtful entries of its skip list.

The weekly Finviz sweep reads the page of every ticker it covers, and stores any
quarter that isn't on file whatever the calendars say.

The summary tells the two apart (10.0.1): *8 got a new quarter (finviz 5,
zacks 3); data for 70 of 78 at finviz*. Data without a new quarter means that the
source hasn't got the new one yet. The settings are the `EARNINGS_*` values in
`config.py`.

**Universe-derived auto-skip (ETFs + ADRs)**: `universe.csv` from the
NASDAQ FTP source carries clean `etf` and `adr` boolean columns. All
three per-quarter earnings sources (Finviz, Zacks, Finnhub) pre-skip
funds in every bulk and gap fill — ETFs don't have operating EPS or
revenue. Zacks and Finnhub pre-skip ADRs too, because their coverage is
spotty enough that fills mostly burn requests. Finviz is asked about ADRs
since 10.0.1 (`config.EARNINGS_ADR_SOURCES`): it has their quarters in dollars
per ADR, and the weekly sweep reads their pages anyway. The auto-skip set is computed dynamically from `universe.csv`
on every fill (NOT persisted to per-source skip-list files, so a
universe refresh that re-flags a ticker flows through immediately).
Spot fill bypasses the auto-skip — when the user explicitly types a
symbol they mean it, even if `universe.csv` flags it as a fund.

**Skip-set parity**: every earnings fill — Zacks bulk + targeted,
Finnhub bulk + gap, Finviz bulk + gap — honors the same three-layer
skip:

1. Universe blacklist (`scanner_data/blacklist.txt`) — driven by
   OHLCV download failures + manual edits; opt-out from everything.
2. Per-source skip list (`zacks_blacklist.txt` /
   `finnhub_blacklist.txt` / `finviz_blacklist.txt`) — auto-populated
   on definitive-miss classifications + user-editable via the Data
   menu's "Edit … Skip List…" actions.
3. ETF/ADR auto-skip from `universe.csv` flags (above; for Finviz ETFs only).

The combined-skip helpers (`_zacks_skip_set`,
`_combined_finnhub_skip_set`, `_combined_finviz_skip_set` on
`MainWindow`, backed by `gui/blacklists.py:BlacklistManager` for the
load/save/normalize plumbing) layer all three. Tests in
[`tests/test_etf_adr_auto_skip.py`](trade_scanner_fh/tests/test_etf_adr_auto_skip.py)
pin the parity + the no-leak-to-persisted-files guardrail.

**Diagnostics**: `Data → Diagnostics → Earnings Coverage Report` shows
per-source coverage counts (finviz / zacks / finnhub) — sets overlap
under gap-fill — plus the canonical "no coverage at all" gap and the
most-recent reported quarter per source. `Data → Diagnostics → Verify
earnings_history Integrity` runs 14 soft-PK / schema / policy checks
(duplicate keys, orphan rows, null sources, dtype drift, period predates
the `EARNINGS_HISTORY_YEARS` cap, same-slot cross-source overlap,
calendar-vs-fiscal phantom duplicates, etc.) with one-click auto-fix
for repairable findings. The same-slot overlap check re-applies the
per-priority dedup when triggered.

**Derived columns** — beyond what the upstream sources supply, the parquet
also carries two locally-computed YoY % columns (`yoy_eps_pct`,
`yoy_rev_pct`) refreshed at every fill-finalize via
`compute_yoy_columns`. They join `(ticker, period_ending)` against the
same-quarter-prior-year row and apply `(cur - prior) / |prior| * 100`.
NaN when prior year missing or denominator is zero. The scanner exposes
them as both top-level filters (Curr YoY EPS / Rev %) and per-quarter
columns (Q-i YoY EPS / Rev %) inside the consec-beats blocks.

**Cross-source disagreement report (report-only, 2026-06)** — every
canonical save (`save_earnings_history` with dedup on) first runs
`report_cross_source_disagreements`, which compares same-`(ticker,
period_ending)` rows from *different* sources and flags pairs whose
`reported_eps` clears **both** `config.EPS_DISAGREEMENT_ABS_TOL` ($0.10)
**and** `config.EPS_DISAGREEMENT_REL_TOL` (25% of the larger magnitude), or
whose `surprise_eps_pct` differ by more than
`config.SURPRISE_DISAGREEMENT_PP_TOL` (2.0 pp). Findings are atomically
written to `scanner_data/earnings_disagreements.csv`
(`config.EARNINGS_DISAGREEMENTS_CSV_NAME`).

**Why both gates (v6.3.1).** An absolute-only threshold is inverted relative
to where the risk is: it flags a routine 5% vendor difference on a $3.00 EPS
and ignores a 100% error on a $0.05 one. The mechanism turned out to be
mundane — **zacks publishes EPS rounded to 2 decimals** (78% of its values,
never more than 2) while finviz carries 3–5 decimals on 38% of its, so
**51.3% of all overlapping slots differ by ≤$0.005**: arithmetic, not
disagreement. Requiring both gates suppressed 70 of 221 live findings (32%),
every one ≤25% relative with a median |EPS| of $3.37, and removed no real
finding.

**The `structure` column answers "different bases, or just noise?"** It is the
lag-1 autocorrelation of `log(|eps_a| / |eps_b|)` across **every** overlapping
quarter for that ticker (not just the flagged ones — scoring the flagged
subset measures a selected sample). Noise is independent per quarter, so
acf₁ ≈ 0; a basis difference is the same multiplier every quarter, so
acf₁ → 1. No external data, no threshold on magnitude.

Measured on the live store 2026-09-19 over 37 tickers with ≥6 overlapping
quarters: **median acf₁ +0.010, and 27 of 37 below 0.2.** The disagreements
are overwhelmingly noise. Five scored above 0.5 (SKM .78, RDY .72, CLGN .63,
UPXI .61, SID .56) and are worth a human look — though the split explanation
fails even for them: price does not step at the changepoint (SKM's EPS ratio
moves 1.72× against a 0.926 price ratio) and the recorded ex-dates do not
match. Four of the five are ADRs, and an ADR ratio change is not a stock split
and would not appear in `split_anchors.parquet`. Unresolved; settling it needs
a per-filing external source.

> A caution recorded here because it cost a wrong conclusion first time round:
> comparing seam steps against a **global** control is confounded, because
> seams do not fall on a random sample of tickers. Scored against each
> ticker's *own* non-seam steps, the median source-change seam is **smaller**
> than that ticker's typical quarter step (median z −0.28); the excess lives
> in a right tail of ~8%, not in a shifted distribution.

**The file is a standing record merged across saves, not a snapshot of the
last one (v6.3.0).** Each canonical save speaks only for the `(ticker,
period_ending)` slots *its own frame* carried on more than one source; every
other row already on file is carried forward untouched. A slot that was
contested and is now clean still clears, because the save that re-examined it
is entitled to say so — the self-clearing "previously reported, now resolved"
signal survives.

That scoping exists because this report has now destroyed itself twice, both
times for the same underlying reason: the scan runs immediately BEFORE
`dedupe_history` collapses each slot to one source, so the save that finds the
disagreements is also the one that removes the evidence.

- **2026-08-13** — the next save's frame had *zero* comparable slots and
  overwrote the file with a bare header. 701 real findings lived two minutes.
  Fixed in v5.5.1 by refusing to write when nothing was comparable.
- **2026-09-18** — the smart refresh runs finviz + zacks concurrently, so two
  sources finalize independently. Zacks wrote 221 findings at 21:23; finviz
  finalized at 21:26 on the already-deduped store plus its own 64 fresh rows,
  which re-created a *few* comparable slots — enough to clear the v5.5.1 guard
  — found none of them contested, and blanked the file. A count-based guard
  cannot catch this; only scoping the write to the slots actually evaluated
  can.

The loud log line is gated on what **this pass** found, not the standing
total, so a backlog does not re-announce itself on every save.
**Report-only**: it never changes which row wins dedup, and a failure inside
the report never blocks the save. Tests in
[`tests/test_disagreements.py`](trade_scanner_fh/tests/test_disagreements.py).

---

## Module-by-module map

Line counts and entry points as of 2026-08-16 (v6.0.0). Modules added in
v9.0.0 are in the [v9 module map](#v9-module-map).
The package is **110 Python files** including tests (23 top-level
modules, 12 `gui/` modules, 1 `tools/` helper, 74 files under `tests/`).

### Top-level package
| File | Lines | Role | Key entry points |
|------|------:|------|------------------|
| `__main__.py` | 4 | `python -m trade_scanner_fh` shim | calls `gui.main()` |
| `launch_scanner.py` | 4 | PyInstaller entry — sole script in the spec | calls `gui.main()` |
| `__init__.py` | 13 | Package init + version | `__version__` |
| `config.py` | 1238 | All paths, constants, tunables + the user-config override layer | `DATA_DIR`, `EARNINGS_HISTORY_PARQUET`, `REFERENCE_TICKERS`, `SECTOR_ETF_MAP`, `atomic_write_parquet` / `atomic_write_text` / `atomic_write_csv`, `most_recent_trading_day`, `get_sec_user_agent` / `get_sec_contact_email` / `set_sec_contact_email` / `sec_contact_is_configured`, `load_user_config` / `save_user_config` / `user_config_path` |
| `data_engine.py` | 943 | OHLCV download & cache | `download_one`, `download_many`, `load_ohlcv`, `validate_ticker`, `rebuild_ticker`, `prefetch_ohlcv` |
| `ticker_universe.py` | 658 | Universe download (3 sources) | `refresh_universe`, `load_universe` |
| `indicators.py` | 724 | 23 pure indicator functions | One function per indicator (see §[Adding a new indicator](#adding-a-new-indicator)) |
| `scanner.py` | 1886 | The funnel pipeline | `ScanParams`, `_compute_ticker`, `_compute_display_only_fails`, `_build_filter_stages`, `run_scan`, `ScanResult`, `ATR_STOP_MULTIPLIER`, `ADR_STOP_MULTIPLIER` |
| `scan_history.py` | 304 | GUI-free watchlist-diff persistence (`scan_history.json`) | `diff_and_record`, `record_scan_results`, `load_history`, `save_history`, `prune_latest`, `ScanDiff` |
| `sector_map.py` | 463 | Sector mapping persistence | `bulk_fill_sectors`, `targeted_fill_sectors`, `load_sector_map` |
| `earnings_cache.py` | 234 | Schema/IO for earnings_dates.parquet (bulk + targeted fills now live in nasdaq_fill / yahoo_fill) | `load_earnings_cache`, `save_earnings_cache`, `get_earnings_dates`, `_merge_and_save`, `COLUMNS` |
| `earnings_history.py` | 2720 | Schema/IO for earnings_history.parquet + Zacks bulk/targeted fills + write-side per-slot priority dedup (finviz > zacks > finnhub) + one-time migration + YoY columns + integrity diagnostics + disagreement report | `bulk_fill_zacks`, `targeted_fill_zacks`, `find_gap_tickers`, `find_smart_refresh_candidates`, `compute_consecutive_beats`, `compute_yoy_columns`, `dedupe_history`, `get_ticker_history`, `load_earnings_history`, `save_earnings_history`, `migrate_to_gap_fill_dedup`, `verify_integrity`, `fix_integrity_issues`, `coverage_report`, `find_cross_source_disagreements`, `report_cross_source_disagreements` |
| `fill_framework.py` | 772 | Shared checkpoint/flush/finalize/backoff-rewind orchestrator for the finviz/finnhub fill pair (hooks resolved through the calling module at call time so test monkeypatching of private names keeps working) | `run_fill_loop`, `FillSpec`, `Checkpoint`, `save_checkpoint` / `load_checkpoint` / `clear_checkpoint`, `flush_pending_to_disk`, `find_gap_tickers`, `finalize_fill` |
| `finviz_client.py` | 263 | Finviz earnings scrape — fetch `quote.ashx?t=SYM&ty=ea`, extract the `earningsData` JSON array (curl_cffi Chrome impersonation, slow jittered rate limiter, failure-kind sentinels, two-marker block-vs-empty classification) | `fetch_earnings`, `_extract_earnings_data`, `is_configured`, `last_failure_kind` |
| `finviz_fill.py` | 581 | Bulk / gap / spot finviz fills (top-priority adjusted source) — adjusted-field mapping, forward-row skip, history-years cap, checkpoint resume, block backoff (loop delegated to `fill_framework.run_fill_loop`) | `bulk_fill_finviz`, `gap_fill_finviz`, `spot_fill_finviz`, `find_finviz_gap_tickers` |
| `earnings_series.py` | 393 | Quarter-run analytics shared by the six consecutive-growth / accelerating-quarters filters: pool construction from a ticker's history (quarter cap, missing-slot detection), the shared gap + sign step rules, longest-run counting, and two-pass series construction with Longest / Most Recent / Backward Only selection | `build_quarter_points`, `consecutive_growth_run`, `accelerating_series`, `QuarterPoint`, `AcceleratingSeries`, `METRIC_COLUMNS` |
| `earnings_reconcile.py` | 462 | Multi-source priority chain unifier (`nasdaq > yahoo > finviz > zacks > finnhub`) | `reconcile_earnings_dates` |
| `earnings_raw.py` | 316 | Append-only raw audit/replay layer (one parquet per fill run per source) | `new_run_id`, `append_zacks_rows`, `append_finnhub_rows`, `append_finviz_rows`, `append_nasdaq_rows`, `append_yahoo_rows`, `read_raw`, `prune_old_raw` |
| `nasdaq_fill.py` | 141 | Nasdaq earnings-calendar bulk fill (writes earnings_dates only); 9.7.2: the request goes out with the shared browser profile | `bulk_fill_nasdaq`, `describe_failure` |
| `yahoo_fill.py` | 216 | yfinance gap + spot fills (writes earnings_dates only) | `targeted_fill_yahoo`, `spot_fill_yahoo` |
| `finnhub_fill.py` | 644 | Finnhub deep-history bulk/gap/spot with step-back-on-block + resumable checkpoint + period_ending day-1 normalization + fiscal-year multi-record dedup (loop delegated to `fill_framework.run_fill_loop`) | `bulk_fill_finnhub`, `gap_fill_finnhub`, `spot_fill_finnhub`, `find_finnhub_gap_tickers` |
| `zacks_scraper.py` | 1178 | HTTP scraper + Firefox cookie path (strict + drift-tolerant fallback `obj_data` parsers) | `ZacksSession`, `fetch_earnings_history`, `launch_firefox_for_zacks_cookies`, `read_cookies_from_firefox_profile`, `set_zacks_cookies` |
| `zacks_browser.py` | 581 | **9.5.0.** New Zacks cookies by themselves: Firefox out of sight, the trial request, when its window comes up, a background fill's block handler; 9.7.2: cookies renewed before a fill, the "no answer" handler. Qt-free | `renew_cookies`, `try_cookies`, `BlockHandler`, `renew_if_stale`, `SilentHandler`, `park_new_window`, `show_window`, `pinned_monitor` |
| `finnhub_client.py` | 409 | Finnhub REST primitives (rate limiter, key storage, /stock/earnings, /calendar/earnings, /stock/profile2, failure-kind sentinels) | `fetch_earnings_history`, `fetch_calendar_earnings_window`, `fetch_earnings_dates`, `fetch_company_profile`, `fetch_sector`, `verify_api_key`, `get_api_key`, `set_api_key`, `last_failure_kind` |
| `hotkey.py` | 522 | Qt-free per-row HOTKEY ticker sender (testable headless) | `HotkeyConfig`, `send_ticker` |
| `tradestation.py` | 237 | TradeStation watchlist bridge | `TradeStationBridge` |

### GUI package (`gui/`)
| File | Lines | Role | Key entry points |
|------|------:|------|------------------|
| `__init__.py` | 15 | Re-exports `main` | `main()` |
| `main_window.py` | 7797 | `MainWindow` — window, menus, slot wiring (decomposed 2026-06: earnings coordination, blacklists, exports, and column state moved to the four helper modules below; every historical method name survives on `MainWindow` as a thin delegate) | `MainWindow`, `PRESET_SCHEMA_VERSION` |
| `earnings_coordinator.py` | 841 | Earnings-refresh orchestration extracted from MainWindow: launch-time smart-refresh chaining, daily Nasdaq cadence, per-source worker bringup, the 3-bar earnings progress panel | `EarningsRefreshCoordinator` |
| `blacklists.py` | 229 | Per-source skip-list load/save/normalize plumbing | `BlacklistManager`, `normalize_ticker` |
| `exports.py` | 602 | XLSX/CSV export pipeline + Quick Export | `ExportsController` (incl. `quick_export`) |
| `columns.py` | 281 | Manual column order + hidden-set state and the cross-scan reconcile rules | `ColumnManager` |
| `scheduler.py` | 762 | In-app scan scheduler (F3): persistence, due-entry math, manager dialog, tray-icon toasts | `ScanScheduler`, `ScheduleEntry`, `ScheduleDialog`, `ScheduleEntryDialog`, `load_schedules` / `save_schedules`, `entry_is_due` |
| `widgets.py` | 2936 | Reusable widgets | `IndicatorRow`, `IndicatorPanel`, `ResultsTable`, `ReorderableHeader`, `LogPanel`, `RESULT_COLUMNS`, `_ALIGN_PALETTE`, `_safe_streak`, `_anchor_date_value`, `restore_rows_at_positions` |
| `workers.py` | 1052 | All QThread workers | `ScanWorker`, `ZacksFillWorker`, `FinnhubFillWorker`, `FinvizFillWorker`, `FirefoxCookieWaitWorker`, `UpdateWorker`, `PrefetchWorker`, `UniverseWorker`, `UniverseRefreshWorker`, `SectorFillWorker`, `EarningsFillWorker`, `BridgeWorker` |
| `dialogs.py` | 770 | Modal dialogs | `WatchlistDialog`, `ExcelExportDialog`, `SequencedRunDialog`, `ColumnsManagerDialog` |
| `hotkey_dialog.py` | 568 | Per-row HOTKEY settings UI | `HotkeySettingsDialog`, `PositionCaptureCountdown` |
| `theme.py` | 52 | Dark stylesheet | `DARK_STYLESHEET` |

The top-level `hotkey.py` module (sibling of `tradestation.py`) holds the
testable, Qt-free `HotkeyConfig` + `send_ticker` for the per-row HOTKEY
sender. See [Per-row HOTKEY ticker sender](#per-row-hotkey-ticker-sender)
below.

---

## End-to-end data flow

A user-initiated scan flows like this:

```text
[1] User clicks Scan in MainWindow toolbar
       │
       ▼
[2] MainWindow._run_scan() builds the timeframe list
    + calls self.indicator_panel.build_scan_params(start, end)
    → list[(label, ScanParams)]
    Ordering invariant — most proximal timeframe always first:
      • Multi-period: standard checkboxes sorted by `days` ascending
        (1D → 1W → 1M → 3M → 6M); custom range appended last.
      • Sequenced run: `chunk_periods()` walks BACKWARDS from end date,
        so the chunk closest to today is index 0.
    Session bar controls layered on top of the timeframe list:
      • `chk_omit_seen`        — across-scan: strips tickers in
                                 `self._session_seen` BEFORE dispatch.
      • `chk_omit_intra_run`   — within-run: passed to ScanWorker as a
                                 flag; the worker strips each period's
                                 hits from the symbol list before the
                                 next period scans.
       │
       ▼
[3] ScanWorker(symbols, params_list, sequenced=…, omit_intra_run=…)
    │   QThread.start(); wraps everything in try/except so a crash
    │   emits `finished` with partial results instead of killing the exe
       │
       ▼ (worker thread)
[4] For each (label, params): scanner.run_scan(working_symbols, params)
    where `working_symbols` is a mutable copy of `symbols`. When
    `omit_intra_run` is True, the set of tickers that passed period i
    is removed from `working_symbols` before period i+1 dispatches,
    so each ticker only ever appears in its earliest qualifying period.
       │
       ▼
[5] run_scan:
    a) Pre-load benchmark OHLCV (SPY/ONEQ/sector ETFs) → benchmark_data
    b) Pre-load sector_map → sector_lookup dict
    c) Pre-load earnings_history → earnings_history_lookup dict
       (gated on `*_enabled OR *_display_only` for any earnings filter
        — see scanner.py _compute_ticker for details)
    d) Pre-load earnings_dates → earnings_lookup dict
       (gated identically — see BUG-7 fix in audit log)
    e) For each ticker:
        row = _compute_ticker(symbol, params, ...lookups)
        - per-ticker exceptions caught, accumulated in result.errors
    f) Concatenate rows → DataFrame
    g) Apply filter stages from _build_filter_stages(params)
        - each stage is (name, mask_fn); display-only filters are SKIPPED
    h) Apply universe-wide top_pct filter if enabled
    i) Append _compute_display_only_fails to each row
        - dict of {column_key: True} for cells that would have failed
        - drives the red-on-fail coloring in the GUI
       │
       ▼
[6] ScanResult{params, results_df, errors, funnel, elapsed_sec}
       │
       ▼ (signal back to main thread)
[7] WorkerScanResult{period_results, period_order, errors, ...}
       │
       ▼
[8] MainWindow._on_scan_done(result) — wrapped in try/except
    → ResultsTable.populate(df) renders the model
    → populate is chunked (200 rows / processEvents) to keep GUI responsive
    → per-row try/except so a single bad row can't crash the table
```

**Critical contracts at each boundary:**

- `_compute_ticker` returns either a `dict` (per-row data) or `None` (skip ticker). It must NEVER raise — exceptions are caught at the `run_scan` ticker loop, but defensive coding inside is preferred.
- `_build_filter_stages` returns `list[(stage_name, mask_fn)]`. Each `mask_fn` takes the in-flight DataFrame and returns a boolean Series. Stages not gated on `_enabled AND NOT _display_only` are deliberately omitted.
- `_compute_display_only_fails` returns a dict keyed by COLUMN NAME (not filter name). Empty dict → no fail flags. Only cells with `True` get red foreground; absent keys / `False` get default color.
- `ResultsTable.populate(df)` MUST tolerate columns with NaN, None, NaT, mixed dtypes, and missing keys. Per-row try/except inside ensures a bad row doesn't crash the whole render.

---

## Key data structures

### `ScanParams` (`scanner.ScanParams`)

A `@dataclass` with EVERY tunable for the funnel. Since v9.0.0 its fields are
generated from the filter registry (390 at v9.0.0); the shape below is unchanged:

```python
@dataclass
class ScanParams:
    start_date: date = date(2025, 1, 1)
    end_date: date = field(default_factory=date.today)   # dynamic, per-instance

    # Per-filter triplet (most filters):
    {filter}_enabled: bool             # Filter mode
    {filter}_display_only: bool        # Display-only mode (mutex with enabled)
    {filter}_min: float (or _max, etc) # Threshold value
    # ... plus any filter-specific params (lookback, period, etc.)
```

**Dynamic `end_date` default (2026-06-06):** `end_date` uses `field(default_factory=date.today)` rather than a frozen literal, so a bare `ScanParams()` (e.g. in a test or script) never anchors the window to a stale hard-coded date. The GUI always sets it explicitly from the End picker; the factory only matters for direct construction.

**Mutex contract:** at the GUI level, `_enabled` and `_display_only` cannot both be True for the same row. Enforced in `IndicatorRow._on_filter_toggled` / `_on_display_only_toggled` (widgets.py) using `blockSignals` to prevent ping-pong. The scanner code does NOT enforce this — it independently checks each. Both being True would compute the value AND apply the filter; both being False would skip the indicator entirely.

**The 6 individual earnings filters** (reported_eps, surprise_eps_dollar, surprise_eps_pct, reported_rev, surprise_rev_dollar, surprise_rev_pct) each follow this triplet pattern. As of 2026-05 they're per-column gated — column appears only when its specific `_enabled OR _display_only` is on.

**Two beats filters** (consec_eps_beats, consec_rev_beats) gate their corresponding Q-i triplet block AND the streak count column. Until v8.0.2 `last_report_date` was suppressed while either was active (redundant with Q-1 Date); it is now always produced with the individual columns and hidden by default instead — see [Earnings date columns and hover tooltips](#earnings-date-columns-and-hover-tooltips-v802).

The `consec_*_beats_min` spinbox accepts **0 as a valid threshold**. Setting min=0 makes the streak filter trivially pass every ticker (streak ≥ 0 is always true) AND the display-only red-on-fail can never fire (streak < 0 is impossible). Intended use: surface the streak count + Q-i blocks for context when the user wants to see the data without any pass/fail signal.

The `consec_*_beats_quarter_cap` spinbox (label "Q Cap" in the panel) is an **optional ceiling on the pool of quarters the filter may look back over** for that side. Default 0 means "no cap". Setting cap=4 restricts that side to the 4 most recently reported quarters, which bounds the streak itself — with cap=4 the reported streak can never exceed 4. EPS and Rev caps are independent for the calculation. Implementation: applied at the scanner level via `past_pref.head(cap)`, and that same capped frame is what `compute_consecutive_beats` walks.

**How many Q-i blocks are shown is shared (v8.0.2).** With several quarter filters on (display-only included, all eight rows that have a Q Cap), the table shows the **highest** Q Cap's worth of quarters, and a cap of 0 (no cap) beats any number — at most 20 blocks. The same count applies to the EPS and the Rev blocks. This is display only: each filter still counts over its own cap, so a preset selects the same tickers. Implementation: `scanner.q_block_count(params)`.

> **Changed 2026-09-07.** The cap was previously display-only: it limited
> which Q-i columns were populated while `compute_consecutive_beats` still
> walked the ticker's full history, so a cap of 4 could report a streak of
> 12. It now bounds both. Measured on the live store, a cap of 4 changes the
> reported EPS streak for **15.3%** of tickers (22.8% at cap=2, 8.7% at
> cap=8, 5.5% at cap=12); a saved preset with a non-zero Q Cap will return
> different results than it did before. Note that "no cap" stays genuinely
> uncapped — the MAX_BEATS_QUARTERS=20 display ceiling is deliberately NOT
> reused as the computation pool, because 95 tickers in the live store carry
> an uncapped streak longer than 20 (max 70) and clipping them would be a
> silent regression.

The number of Q-i columns rendered is **based on populated data**, not capped by the streak count. A ticker with a streak that broke at Q-3 still shows Q-3..Q-N (up to MAX_BEATS_QUARTERS=20 quarters of history, or the user's quarter_cap if smaller). The streak count drives only the in-streak green-text coloring inside `_populate_row`; display gating is decoupled. Rationale: post-streak earnings cells must remain eligible for match-coloring against non-earnings indicator dates — a `max_gap_date` that lands on Q-4's earnings day should color the Q-4 unit even though Q-4 isn't part of an active streak.

### Post-split momentum columns (v6.1.0)

`% Gain` and `RS S&P` measure from the first bar of the window. Across a reverse
split that is the **true buy-and-hold return**, and it is not wrong — a holder of
ACON really did lose 99.9993%. But a breakout scan is asking a different
question: how far has this stock run off the base it trades on *now*?

Measured over the cached universe, **205 tickers moved >+30% since their last
split while the full-window figure read < -50%**, and 111 of those moved >+100%
— BESS ran +5,386% off its post-split base and reported as an 88% loser. The RS
cap clips only the upside, so all of them sort to maximum weakness and are
silently invisible to a momentum scan.

`% Gain P/S`, `P/S Start` and `RS S&P P/S` therefore sit **beside** the originals
rather than replacing them. This is a different measurement, not a correction:
`pct_gain_over_period` and `relative_strength_ratio` are untouched, so every
saved preset keeps its exact current meaning.

**They are N/A unless a split falls inside the window they measure** (the
user's rule, 2026-10-18). `% Gain P/S` / `P/S Start` measure over the scan
window. `RS S&P P/S` measures over the RS row's own window: its last `Days`
bars, or the scan window when the row's **Scan Window** box is ticked. Until
then the P/S columns fell back to the un-anchored figure — so every ticker
showed a number and the ones with a split could not be told apart — and
`RS S&P P/S`, handed the whole price history, anchored on a split of ANY age:
with a 20-day lookback, a split 250 bars back made it a ~249-bar ratio sitting
next to a 20-bar RS S&P. An ex-date on the window's first bar counts as inside
it (the anchor skips exactly that bar); fewer than `MIN_POST_SPLIT_BARS` (3)
bars after the split is N/A.

The anchor **excludes** the ex-date bar. That bar *should* already be on the
post-split basis but empirically is not always: GTIC's 1-for-100 leaves it at
`$1.70` on the old basis and only steps to `$0.21` the following session, so
anchoring on it took the base price from the wrong regime and reported -14.7%
where the true post-split move is +590%. Skipping one bar costs nothing over a
window of a hundred-plus and is robust to the boundary landing on either side.

The benchmark is sliced by **date**, not position — a thin ticker can be missing
bars the benchmark has, and positional slicing would compare two different
periods.

**As of 2026-09-07 the base `relative_strength_ratio` slices by date too.** It
was still taking `bench_df.iloc[-lookback:]`, so the rationale above applied to
it verbatim and went unfixed: 9.0% of cached tickers have a 20-bar window that
starts on a different date than SPY's (median 3 days of drift, max 430). The
bias is one-directional — measured over 2,445 tickers the old form **overstated**
RS in 97% of the cases it changed, i.e. it flattered exactly the illiquid names
least deserving of it. The fix moved 8.7% of RS values (median +0.004, max
+0.074) and produced no new NaNs. Note this changes `rs_market`, `rs_nasdaq` and
`rs_sector` for those tickers, so a saved preset near an RS threshold can select
slightly differently than before.

### Result DataFrame schema (built by `run_scan`)

| Column | Always present? | Source |
|--------|-----------------|--------|
| `symbol`, `close`, `price`, `pct_gain`, `gain_start_date` | Yes (per-ticker baseline) | `_compute_ticker` |
| `pct_gain_post_split`, `post_split_start_date` | Yes (v6.1.0 — joined the always-on bundle, paired with `pct_gain`); NaN / None unless a split falls inside the scan window | `indicators.pct_gain_post_split` |
| `rs_market`, `rs_nasdaq`, `rs_sector` | Iff the matching RS row is enabled-or-display | `indicators.relative_strength_ratio` over the last `*_lookback` bars, or over the scan window when `*_scan_window` is set |
| `rs_market_post_split` | Iff RS-vs-S&P enabled-or-display; NaN unless a split falls inside the RS window (lookback or scan window) | `indicators.relative_strength_post_split` |
| `sma{period}` | Iff sma1/sma2 enabled-or-display | `indicators.price_above_sma` |
| `sti`, `dist_high_pct`, `consec_gaps`, ... | Iff matching filter active | `indicators.*` |
| `rvol` | Iff rvol enabled-or-display | `indicators.relative_volume` (last bar's volume ÷ mean of the prior `rvol_lookback` bars) |
| `adr_dollar` | Iff the $ADR row is enabled-or-display | `indicators.adr_dollar` = `adr_pct/100 × End-date Close` (shares `adr_lookback` with ADR% — same masked ratio mean, so the two always agree) |
| `adr_stop` | Iff the $ADR row is enabled-or-display (derived display column — no own filter, no own panel row) | `close − adr_stop_multiplier (default 1.0) × $ADR` computed inline in `_compute_ticker` |
| `atr_stop` | Iff the ATR row is enabled-or-display (derived display column — no own filter, no own panel row) | `close − atr_stop_multiplier (default 2.0, the old hard-coded ATR_STOP_MULTIPLIER) × ATR` computed inline in `_compute_ticker` |
| `chg` | Stamped post-scan into `_period_results` by the watchlist diff (`NEW` / blank) | `MainWindow._apply_watchlist_diff` via `scan_history.diff_and_record` |
| `max_gap_pct` + `max_gap_date` | Iff max_gap active | `indicators.max_positive_gap` (returns tuple) |
| `surge_pct` + `surge_start_date` + `surge_end_date` + `surge_window` | Iff surge active | `indicators.surge_*` |
| `reported_eps`, `surprise_eps_*`, `reported_rev`, `surprise_rev_*` | Per-column gating (Option B 2026-05) | `mr.get(...)` from earnings_history_lookup |
| `last_report_date` | Iff individual earnings active (v8.0.2: no longer suppressed beside Q-i blocks; hidden by default) | `mr.get("report_date")` |
| `consec_eps_beats`, `q1..qN_*_eps` | Iff `consec_eps_beats_enabled OR _display_only`; N = `min(populated_quarters, scanner.q_block_count(params))` — the highest active Q Cap, no cap = MAX_BEATS_QUARTERS=20 (v8.0.2). NOT capped by streak length. The streak itself is computed over this filter's own capped pool. | `compute_consecutive_beats` + per-quarter projection |
| `{growth/accel prefix}_start_date` / `_end_date` | Iff that series filter active (v8.0.2); report dates of the run's first / last quarter, None when no run; hidden by default | `scanner._write_run_dates` |
| `consec_rev_beats`, `q1..qN_*_rev` | Iff `consec_rev_beats_enabled OR _display_only`; same N-rule with `consec_rev_beats_quarter_cap` (independent from EPS) | Same for revenue side |
| `consec_eps_growth`, `consec_rev_growth` | Iff that row is enabled-or-display | `earnings_series.consecutive_growth_run` |
| `accel_*_len`, `accel_*_span`, `accel_*_vals` | Iff that accelerating row is enabled-or-display | `earnings_series.accelerating_series` |
| `_accel_*_start_date`, `_accel_*_end_date` | Alongside the above | hidden — match-colour anchors for the span cell |
| `_earnings_aligned_dates` | Iff any non-earnings indicator date matches an earnings date | hidden — drives match-color in widget |
| `_display_only_fails` | Iff any display-only filter has fail flags for this row | hidden — drives red-on-fail in widget |

### `RESULT_COLUMNS` (`gui/widgets.py`)

A list of `(header_label, dataframe_key, formatter_fn)` tuples, generated
from the registry's `Column` declarations since v9.0.0. The display-side mapping. The widget's `_build_dynamic_columns` filters this list to only include columns whose `dataframe_key` is in `_ALWAYS_VISIBLE_KEYS` or appears in the result frame's columns. Then dynamic Q-i blocks are appended based on the **maximum populated quarter count** in the frame (the `_max_present(suffix)` helper), NOT the maximum streak length. This decoupling is what lets post-streak earnings cells remain eligible for match-coloring.

### `earnings_history.parquet` schema (`earnings_history/schema.py`)

```text
ticker             string
period_ending      datetime64[ns]   day-1 of fiscal-quarter month (normalized)
report_date        datetime64[ns]   announcement date — EXACT, source-supplied
report_time        string           Open / Close / Market / Unknown
estimated_eps      float64
reported_eps       float64
surprise_eps       float64
surprise_eps_pct   float64
estimated_rev      float64
reported_rev       float64
surprise_rev       float64
surprise_rev_pct   float64
source             string           "finviz" | "zacks" | "finnhub" — the
                                    row's WINNING source (which source's row
                                    survived the per-slot dedup), and still
                                    the (ticker, source) flush key. Since
                                    v6.0.0 this no longer tells you where the
                                    row's numbers came from — see eps_source
                                    / rev_source below.
updated_at         datetime64[ns]
report_date_proxy  bool             True if report_date is a period_ending
                                    stand-in (Finnhub free tier sometimes
                                    omits real announcement dates).
                                    Always False for Finviz and Zacks
                                    (real announcement dates).
yoy_eps_pct        float64          Year-over-year EPS % growth — computed
                                    at fill-finalize time from same-quarter-
                                    prior-year row. NaN when prior year
                                    missing or prior reported_eps == 0.
yoy_rev_pct        float64          Year-over-year revenue % growth — same
                                    derivation rules as yoy_eps_pct.
eps_source         category         v6.0.0. Origin of reported_eps. NA when
                                    the row has no reported EPS.
rev_source         category         v6.0.0. Origin of reported_rev. NA when
                                    the row has no reported revenue.
eps_flag           category         v6.1.0. Why this row's EPS looked
                                    implausible: "" (fine / not judged),
                                    "price" (|eps| >> the close on its own
                                    period_ending), "abs" (beyond
                                    MAX_PLAUSIBLE_EPS and unverifiable).
                                    A FLAG ONLY — no value is ever altered.
```

**Reported actuals mix across sources (v6.0.0).** `reported_eps` and
`reported_rev` are each taken from the highest-priority row in the slot that
actually has one, independently of each other. All three sources quote the same
adjusted / non-GAAP basis, so a quarter may legitimately carry a zacks EPS
alongside a finnhub revenue. `eps_source` / `rev_source` record which, because
`source` alone can no longer answer it.

Before v6.0.0 the losing source's row was simply deleted at save time, so
revenue a lower-priority source held for a quarter the winner lacked was
discarded. The merge happens at the canonical write, which is the only moment
those rows still exist.

**Estimate-derived columns are finviz-only (v6.0.0).** `estimated_eps`,
`surprise_eps`, `surprise_eps_pct`, `estimated_rev`, `surprise_rev` and
`surprise_rev_pct` are nulled on every non-finviz row before write. The estimate
and its surprise are one provider's opinion and are inextricably paired
(`surprise = actual − estimate`, and the percentage divides by that same
estimate), so mixing providers across the pair would state a relationship
nobody computed. The other sources still supply these figures — they remain in
the `earnings_raw/` audit layer and are still compared by the cross-source
disagreement report — they just never reach the consumer parquet.

**Revenue-only quarters are kept (v6.0.0).** A row needs at least one *actual*
(EPS **or** revenue) to be written, not an EPS specifically. Zacks' sales table
runs deeper than its EPS table, and that revenue was previously fetched and
discarded. The property that keeps this safe is that
`find_smart_refresh_candidates` still keys coverage on `reported_eps`, so a
revenue-only row is not counted as a captured quarter and cannot suppress the
gap fill that would complete it.

Sort on save: `(ticker ASC, period_ending DESC)`. Cadence-gap detection in `compute_consecutive_beats` uses `period_ending` (NOT `report_date`) — see §[Editing mathematical assumptions](#editing-mathematical-assumptions-of-existing-filters) for the rationale.

`period_ending` is always day-1 of the fiscal-quarter month (e.g. Q1 2026 → `2026-03-01`) regardless of source. Cross-source `(ticker, period_ending)` joins are reliable. `report_date_proxy=True` rows are excluded from the reconciler's next_earnings candidate set — only real announcement dates can be promoted.

**Scanner display pick skips proxies too (Fix B, 2026-06-06).** When
`_compute_ticker` selects the most-recent reported quarter for the display
columns (`reported_eps` / `last_report_date`) AND when it builds the
multi-quarter beats block (`compute_consecutive_beats` + the `q{i}_*`
columns), it now prefers real rows over `report_date_proxy=True` rows. A
Finnhub calendar proxy carries a *period-end* stamp (e.g. `03/31`) that can
out-sort the real announcement row (e.g. finviz `03/02`), which would
otherwise show a later "Last Report Date" with the proxy's (often
placeholder) EPS. The pick uses a `past_pref` filter that drops proxies —
but **keep-if-orphan**: a ticker whose *only* coverage of a quarter is a
proxy still shows it (don't blank a quarter with no real alternative).
Covered by `test_most_recent_proxy.py` (real-wins, orphan-kept, and the
beats block agreeing with the single-quarter pick).

**YoY columns** are derived locally — NOT pulled from any source — by `earnings_history.compute_yoy_columns(df)`. The helper runs at the end of every fill (`_finalize_fill` in the Zacks path; `fill_framework.finalize_fill` for Finviz/Finnhub), refreshing the entire parquet so newly-arrived prior-year rows back-fill their current-year counterparts' YoY values. Formula: `(cur - prior) / |prior| * 100`, applied to `reported_eps` and `reported_rev` independently. The `|prior|` denominator handles negative-prior cases correctly (negative-to-positive transition produces a positive YoY%, matching the "improvement" intent).

**External readers**: this is an additive schema change. Existing readers that select specific columns (`pd.read_parquet(path, columns=[...])`) are unaffected. Readers that read the whole file (`pd.read_parquet(path)`) will see two new float64 columns at the end. The pre-YoY column order is unchanged.

**External readers, v6.0.0**: `eps_source` / `rev_source` are likewise appended
at the END of the column list, so every pre-existing column keeps its position.
The change that *does* affect readers is a value one, not a schema one — a
surprise or estimate read from a zacks- or finnhub-sourced row is now NaN.
Anything that needs every source's estimate figures should read the
`earnings_raw/` layer, which still preserves them verbatim.

**Reverse-split EPS is no longer deleted (v6.1.0).** A heavily reverse-split
nano-cap stores an enormous per-share EPS, and that value is *arithmetically
correct*: it is the as-reported figure restated onto the current share basis.
ABTC's 2019 quarter reads `-7800` because `-$0.26` was restated through a
cumulative 30,000× of later reverse splits — and the cached price for that same
quarter reads `$96,000`, carrying the identical factor.

The old guard compared such a row against **today's** close. EPS at factor F(t)
against a price at factor 1 is not a comparison, and it failed toward destroying
data: ABTC scored `7800 / 7.12 = 1096×` and had its EPS columns nulled. Measured
over the whole store, **2,478 of that rule's 2,503 verdicts were false
positives (99%)**.

Because EPS and price carry the same factor, `|eps| / price` is basis-invariant
when both are taken at the same date. Rows are now judged against the close on
their own `period_ending`, and the verdict is recorded in `eps_flag` rather than
applied destructively. That spares the two populations a magnitude cut-off
cannot tell apart — a restated nano-cap, and a genuinely high-priced stock like
BRK-A earning ~$9,000/share on a ~$700,000 share — while still catching a real
artifact such as a $600 EPS on a $5 stock.

*For readers*: `eps_flag` is appended at the END, so every pre-existing column
keeps its position, and a store written before v6.1.0 loads with `""`
throughout. The value-level change is that EPS fields which would previously
have been NaN on these rows now carry their real figures; filter on
`eps_flag == ""` to restore the old view.

**Do not de-adjust these values.** Converting them back to the as-reported basis
would break YoY, which is only comparable *because* every quarter is restated
onto one common basis: a pre-split quarter earning `$2M / 20M shares = $0.10`
restates to `$2.00` against a post-split `$2M / 1M = $2.00`, i.e. 0% YoY — the
truth. On raw values the same pair reads +1900%.

**The pass is recurring, not a one-shot migration.** `migrate_sanitize_absurd_eps`
runs every launch. When it was sentinel-gated, it and the finviz raw backfill
were two one-shot migrations where one's output is the other's input — an
ordering that only holds *within* a launch. The backfill bails without stamping
when no raw captures exist yet, so it can land on a later launch, after the
cleanup pass has permanently retired; that is exactly how ABTC's artifacts came
back (`.eps_sanitize_v1.done` is stamped 19:23, `.finviz_backfill_v1.done`
19:24 — the reverse of the source order). Making the pass recurring removes the
hazard outright, and is only safe because flagging is idempotent and alters
nothing. The backfill now also stamps its replayed rows like any other ingest
path. The sentinel is still written, as a last-run marker only.

### Per-ticker OHLCV parquet (data_engine.py)

`scanner_data/ohlcv/{TICKER}.parquet` — DatetimeIndex, columns: `Open`, `High`, `Low`, `Close`, `Volume`, `Stock Splits`. Up to `OHLCV_HISTORY_YEARS` (default 5, user-tunable via Settings → Advanced…) years of daily bars. Loaded lazily via `data_engine.load_ohlcv(symbol)` which returns a tz-naive DataFrame. An opt-in launch-time prefetch (`data_engine.prefetch_ohlcv` on a `PrefetchWorker` thread; `config.PREFETCH_OHLCV_AT_LAUNCH`, default off) can warm the parquet LRU after the startup OHLCV update finishes — one-shot per launch, stoppable, and sequenced so it never contends with the updater.

`Stock Splits` is stored but deliberately projected away at scan time (EFF-5:
carrying it measured 10.4 ms → 1.9 ms per file, ~155 s → ~28 s across the
universe). Everything below therefore reads it **once per launch**, never on the
scan path.

### Split artifacts (v6.1.0)

`data_engine.rebuild_split_artifacts()` sweeps every cached parquet **once**
(~68 s over 14.6k files, `Close` + `Stock Splits` only) and writes two files. It
runs on a background daemon thread at launch, kicked off *before* the earnings
smart refresh — never on the GUI thread, and nothing downstream blocks on it.

**`scanner_data/split_seam_skip.txt`** — generated, one
`TICKER<TAB>YYYY-MM-DD` line per ticker (the date is that ticker's *newest*
seam; a bare ticker line still loads and counts as undated). Tickers whose price
series is *discontinuous* at a split ex-date: `close[ex] / close[ex-1]` (or
`close[ex+1] / close[ex]` — the basis does not always change on the stamped
date; GTIC's 1-for-100 steps the session after) equals the split ratio itself,
where a back-adjusted series should be smooth. **This is a defect at the SOURCE
— a fresh yfinance pull reproduces it exactly, so do not rebuild these
tickers.** EDGAR independently confirms the split is real and of the claimed
magnitude on APRE (×19.98 vs ×20 expected), SILO, SIGY, HLTC and AREB; the
direction is simply inverted. Excluded at **scan time only**, recorded as a
funnel stage, so downloads keep refreshing them and the exclusion reverses
itself for free if the upstream ever fixes the series. Deliberately *not* folded
into `blacklist.txt`, which is hand-maintained and suppresses downloads rather
than scan rows.

**10.0.2: the other direction.** The step can also be the *inverse* of the ratio:
prices before the split that were never converted. Those come from a split Yahoo
sent late (the update now repairs that itself, see trap 116) or from
Yahoo's own data. One rebuild fixes the first kind. If the ticker is still listed
after it, the fault is at the source. An empty ex-date bar no longer ends the test (the next priced one is
used), and a step up to `SPLIT_SEAM_EARLY_BARS` (10) sessions *before* the ex-date
is found for ratios outside the weak band: there a re-fetch had converted only the
last days.

#### Three tests, not one (v6.1.2)

A full-store audit of the 64 tickers the step test alone condemned found it
excluding series that are fine, and excluding them *forever* regardless of what
the scan was looking at. Three changes, all measured against the shipped store:

1. **The level test.** A basis change moves the whole series and keeps it
   moved; a bad print moves one bar. HBIA sits flat at $99.01, dips to $49.505
   for a single zero-volume session, and is back at $99.01 on the ex-date — a
   textbook ×2.0000 match to its 2-for-1. So the median close over the 5 bars
   *before* the event is compared with the median over the 5 *after* (the
   ex-date bar itself excluded, since it can sit on either basis), and a ratio
   within `SPLIT_SEAM_TOL` of 1.0 means nothing durable changed. Those findings
   are reclassified **`transient`** and written to `ohlcv_anomalies.csv` — 25
   events over 22 tickers, including APRE, SILO, TECX, KGEI and both of DFSC's.
   They are *reported*, not quarantined: 3,008 tickers already carry a flagged
   >50% price jump and scan freely, so filtering these two dozen because they
   happen to sit beside a split ex-date would be arbitrary.
2. **The isolation test.** Where `|log(ratio)|` is inside
   `SPLIT_SEAM_WEAK_LOG_RATIO` the "stepped by the ratio" hypothesis is only a
   -50% / -67% day, which a nano-cap produces unaided — so there the step must
   also exceed `SPLIT_SEAM_MIN_ISOLATION` × the ticker's own 90th-percentile
   absolute log return over the surrounding 60 bars. PPCB oscillates
   $0.010 ↔ $0.015 daily and was condemned on a ×0.36 smaller than its ordinary
   range; MUD's ×0.101 is 30× its own noise and is not in doubt. Ratios outside
   the band (a 1-for-20, a 1-for-140) are not gated — a four-decimal match there
   is not something noise produces.
3. **Window-scoping at scan time.** `_compute_ticker` only ever sees
   `[start_date, end_date]` plus `ScanParams.max_trailing_bars()` of history
   behind it, so `scanner.seam_relevance_cutoff(params)` computes the earliest
   date the scan can read and a seam before it is left alone. On the shipped
   store 26 of the original 64 sat outside both — GBCS's seam is 1,238 bars
   back, NVDS's 765 — costing candidates while protecting nothing. The scan log
   states both halves: `dropped 12/14747 ticker(s); 29 listed ticker(s) not in
   reach of this window (seams before 2025-11-05)`.

Net on the shipped store: **64 quarantined → 41 listed → 31 dropped by a
default scan**, with DFSC, PPCB and NVDS (all liquid) recovered and MUD, SMCX
and TJGC correctly still excluded.

`ohlcv_anomalies.csv` therefore now has **two** producers — `validate_ticker`
during a download run and the launch-time split sweep — and a `source` column
(`download` / `split_sweep`) so each replaces only its own rows. Without it the
sweep, which runs after the update, would erase the update's findings: the same
trap that destroyed the cross-source disagreement report before v5.5.1. A CSV
written before the column existed is read as `download`, which was the only
producer then.

**`scanner_data/split_anchors.parquet`** — `ticker`, `last_ex_date`,
`cum_factor`, `n_events`. Only tickers that actually have a qualifying split
appear (~1,900 of 14.6k). Feeds the post-split momentum columns.

Both readers degrade cleanly when a file is absent — an empty skip list scans
everything, and absent anchors leave the post-split columns N/A — so the first
launch after an install is never wrong, only unfiltered. Both writes are atomic, so a scan running mid-rebuild cannot
see a torn file.

**`data_engine.is_share_split(ratio)`** is the structural gate in front of both.
yfinance files several kinds of corporate action in the one `Stock Splits`
column; a genuine split exchanges N shares for 1, so either the ratio or its
inverse is a whole number. A spinoff carries the distribution's price factor and
lands nowhere near one — GSK 0.8000 (Haleon), UL 0.8880 (Unilever), HON 0.9535
(Solstice), SLG 0.9700 and OUT 0.9760 (share count flat across the date).
**69 of 2,420 reverse events and 240 of 627 forward events fail this test**, and
a magnitude cut-off cannot substitute: only 11 of the 69 have a ratio ≥ 0.9.
Known limitation — an N-for-M split with M > 1 (a 3-for-2, or the rare 2-for-3
reverse) also fails, which is deliberately conservative: a rejected event is
simply not used as an anchor.

---

## Filter / indicator semantics — the three-state model

Every indicator row (except `top_pct` which is population-level and `min_price` which has no separate value) supports a 3-state mode controlled by two checkboxes plus a threshold input:

| State | Filter checkbox | Display Only checkbox | Behavior |
|-------|----------------|----------------------|----------|
| **Off** | unchecked | unchecked | Indicator NOT computed. Column does NOT appear in output. |
| **Filter** | checked | unchecked | Indicator computed. Funnel filter applied — drops rows below threshold. |
| **Display Only** | unchecked | checked | Indicator computed. Funnel filter SKIPPED. Cells render in default color if value would have passed the threshold, in **red** if it would have failed. |

**Mutex enforced at GUI level only.** The scanner doesn't care if both are True — it would compute AND filter — but the GUI prevents it.

**The threshold input is always editable**, in both Filter mode and Display Only mode. Threshold is needed for filtering in Filter mode and for the red-on-fail comparison in Display Only mode.

**Beats min=0 special case.** The `consec_eps_beats_min` and `consec_rev_beats_min` spinboxes accept 0 as a valid threshold. With min=0:

- In Filter mode, every ticker passes (streak ≥ 0 is always true).
- In Display Only mode, no cell ever flags red (streak < 0 is impossible).

The user can then surface the streak count + Q-i blocks for context without any threshold gating or red coloring at all.

---

## Global earnings filter mode (toolbar toggles)

Two checkboxes at the **leftmost** position of the main toolbar — `Earnings Dates` and `Earnings Data` — control how the corresponding subsets of earnings filters handle tickers without coverage. **Replace the 9 per-row `Include No Data` checkboxes** that previously lived on each earnings indicator row, and split the prior unified "Earnings Only" toggle into two independent flags because dates and data are conceptually distinct coverage signals.

| Toggle | Gates these filters | Coverage signal |
|--------|---------------------|-----------------|
| **Earnings Dates** | `days_since_earnings`, `days_until_earnings`, `days_until_max` | calendar `last_report_date` / `next_earnings_date` derived |
| **Earnings Data** | `reported_eps`, `surprise_eps_dollar/pct`, `reported_rev`, `surprise_rev_dollar/pct`, `yoy_eps_pct`, `yoy_rev_pct` | reported result values from the history sources (finviz/zacks/finnhub) |

| State | Filter behavior on NaN values in that filter's column |
|-------|--------------------------------------------------------|
| **OFF** (default) | NaN passes the filter cleanly. Non-earnings filters (SMA, gap, surge, etc.) can still select tickers no history source covers. The funnel mask is `(value >= threshold) \| value.isna()`. |
| **ON** | NaN fails the filter. Only tickers with actual data make it through. The funnel mask is `value >= threshold` — NaN evaluates False and drops the row. |

**Dates ⊇ Data invariant.** The dates filter is always a SUPERSET of the data filter — anything with earnings data necessarily has an earnings date. To enforce this, when `earnings_dates_only=True` and a row's calendar date column is NaN but the row has any non-NaN value across the 6 most-recent-quarter earnings data columns, the dates filter still passes the row. This means a ticker can have stale or missing calendar coverage but still pass the dates filter as long as a history source gave us actual results.

**Wired into:** [scanner.py:`ScanParams.earnings_dates_only` + `earnings_data_only`](trade_scanner_fh/scanner.py) (two `bool` fields, both default False). Read from `MainWindow.chk_earnings_dates_only` / `chk_earnings_data_only` and passed into every period's `ScanParams` via `IndicatorPanel.build_scan_params(start, end, earnings_dates_only=..., earnings_data_only=...)`.

Same flags drive both the funnel mask (in `_build_filter_stages`) and the display-only red-on-fail (in `_compute_display_only_fails`) so the visual signal is consistent with what the filter would have done. **Fixed 2026-09-07:** `yoy_eps_pct` and `yoy_rev_pct` were gated by `earnings_data_only` in the funnel but missing from the red-on-fail NaN set, so with the toggle on a NaN YoY cell rendered in the default colour while the funnel dropped the row. The two lists are now covered by a drift-guard test.

**The multi-quarter filters deliberately ignore this toggle.** The two consec-beats filters and the six quarter-series filters drop a ticker with no earnings history regardless of the toggle's state — "N consecutive beats" and "N accelerating quarters" have no meaningful include-no-data reading, so there is nothing for the OFF state to pass. (The table above previously listed consec beats as gated by this toggle; it never was.)

**Pandas-NaN safety:** the funnel masks all use `(v >= t) | (v.isna() & nan_passes)` which never raises on NaN — both branches evaluate cleanly regardless of how many NaN cells the column has. Verified by `tests/test_phase7_filters.py::test_earnings_data_only_drops_nan_rows_else_passes_them` and `test_earnings_dates_filter_respects_data_implies_date_invariant`.

---

## Point-in-time correctness of the earnings-date filters

Every date-sensitive path in the scanner is clamped to the **scan end
date** (`end_ts`), not to today: the OHLCV window, `full_to_end`, the
benchmark frames, and the earnings-history slice that feeds the beats and
quarter-series filters. That is what lets a historical replay or a
Sequenced Run reproduce what the scan would have said on that date.

`days_since_er` / `days_until_er` were the one exception, and the failure
was silent. `earnings_dates.parquet` holds the two dates that bracket
*now*; the scanner handled only the case where `next_earnings` had
already passed, and not its mirror — a `last_earnings` that has **not yet
happened** relative to a backdated `end_ts`. That produced a negative
`days_since_er`, which the filter's floor of 0 then rejected.

Measured on the live store before the fix (2026-09-07):

| `end_date` | tickers with a negative `days_since_er` | "Days Since ER 0–90" passed |
|---|---|---|
| 2026-01-01 | 5,969 / 7,241 (82.4%) | — |
| 2025-06-01 | 6,234 / 7,241 (86.1%) | **452** |
| 2024-01-01 | 6,944 / 7,241 (95.9%) | — |

`_resolve_report_dates_as_of` (scanner.py) now classifies rather than
patching one case: of the dates held, anything at or before `end_ts` has
happened and anything after has not; the last report is the newest of the
former and the next report the oldest of the latter. The per-quarter
history then contributes real announcement dates, asymmetrically and for
measured reasons:

- **next report — narrow.** Take the earliest future date across both
  sources, because on a backdated scan the calendar's `next_earnings`
  describes today's calendar and is typically years past `end_ts`. Safe
  unconditionally: the history holds **zero** non-proxy rows dated after
  today, so this cannot change a current-date scan.
- **last report — fill only.** The calendar is the purpose-built,
  five-source-reconciled record of past reports, so history is consulted
  only where the calendar has nothing at or before `end_ts`. On a
  current-date scan that fires for 0 tickers (22 of 7,267 lack such a
  date, and none of those carry history).

finnhub calendar proxies are skipped where real rows exist — a proxy is
stamped to a quarter end ~30 days off the true announcement.

After the fix, negative day counts are gone at every backdate tested, and
"Days Since ER 0–90" at `end_date=2025-06-01` passes **4,950** tickers
instead of 452.

> **Known, deliberately not changed:** 98 tickers have a real
> announcement in `earnings_history.parquet` that is *newer* than their
> `earnings_dates.parquet` `last_earnings` — the calendar has not caught
> up. Preferring the newer of the two would change those 98 on a live
> scan. That is a data-freshness issue in the calendar fill, separate from
> point-in-time correctness, and is left alone here.

**Tests:** [`test_audit_fixes_2026_09_07.py`](trade_scanner_fh/tests/test_audit_fixes_2026_09_07.py).

### Reports filed on the End date (9.3.0)

Clamping on the date alone (`report_date <= end_ts`) counted a report filed
**after the close** on the End date as known at that day's close. On a
backdated scan, and on every backtest date, that read the quarter's actual,
surprise, beat streak, SUE, YoY and Days Since ER = 0 before they were
public, and a backtest then entered at the pre-announcement close (about half
of US reports come after the close, so a daily-cadence earnings screen was
badly affected).

Since 9.3.0, **when the store has a bar after End** (End is in the past), a
report dated End counts only when its `report_time` is **Open** (before the
open). **Close, Market and Unknown** count from the next session; it then
becomes the *next* report (Days Until ER 0). The calendar file has no times,
so a calendar date on End borrows the time of the history rows of that date
and counts as Unknown without one. One helper decides it
(`scanner.known_mask`), used by the earnings block (current quarter, beats,
Q-X blocks, every quarter-series filter and earnings metric), Days Since /
Until ER and the earnings reaction (whose maths already started an
after-close report's reaction the next session).

**A live scan is unchanged:** when End is the newest bar there is no next
session yet, and every stored report counts, so an evening scan (or the next
morning's, before that day's bar exists) still sees tonight's after-close
reporters. That was the owner's choice: the rule exists to stop look-ahead,
not to hide news you already have.

### Days Until ER is hindsight on a backdated scan (9.3.0)

"Days until the next report" takes the report that **actually** came next,
which may not have been announced at a past End. The backtest always refused
it without `allow_non_pit`; since 9.3.0 the registry flags both Days Until
families (`hindsight`), so `describe` calls them not point-in-time (with a
`point_in_time_note`), a backdated scan's report lists them under
`non_point_in_time`, and their rows' tooltips say so.

**Tests:** [`test_v93_after_close.py`](trade_scanner_fh/tests/test_v93_after_close.py),
[`test_v93_pit.py`](trade_scanner_fh/tests/test_v93_pit.py).

### Which report is the last one (9.4.0)

Days Since ER reads the earnings **calendar** (the reconciled last / next
dates); the current-quarter columns and Last Report Date read the **history**
(the quarters with their numbers). Up to 9.3.0 the calendar always won the
last report, so where the two disagreed the gate and the data could describe
different reports. Measured on the 2026-12-06 store (5,496 tickers with both):

- **89** carried the same report 1–3 days apart. Mostly Nasdaq listing the
  day before a release finviz dates "before the open" next morning: CG
  released on 11-05 before the open, and Nasdaq listed it on 11-04.
- **130** had a newer quarter in the history that the calendar never picked
  up, so Days Since counted from the previous quarter's report.

Now the newest **real** history report known at End decides when it is the
same report (a calendar date within `CALENDAR_SAME_REPORT_DAYS` = 3 days of it,
after its quarter ended) or a newer quarter than the calendar's last date. Its
time then feeds the after-close rule above, and such a calendar date can no
longer show as an *upcoming* report. Otherwise the calendar stands: a finviz
date weeks after the calendar's, for the same quarter, looks wrong more often
than not. A finnhub proxy never overrides the calendar.

One case can't be fixed without a time from Nasdaq, which reports none for
past days: on the evening *before* a release Nasdaq lists a day early, a live
scan still shows it as reported that day.

**Tests:** [`test_v94_report_dates.py`](trade_scanner_fh/tests/test_v94_report_dates.py).

---

## View-only filters (post-scan)

Two checkboxes immediately to the right of the **Timeframe** dropdown filter what's **displayed** in the results table without re-running the scan. Both states persist across timeframe switches and across preset save/load.

| Checkbox | Behavior |
|----------|----------|
| **Earnings Dates (view)** | Hides rows that have NEITHER any earnings-date column populated (`last_report_date`, `next_earnings_date`, `days_since_er`, `days_until_er`, plus q-beats `q{i}_report_date_eps/_rev` columns) NOR any earnings-data value. Broader than the data filter — anything with data passes (data ⇒ date). |
| **Earnings Data (view)** | Hides rows where ALL earnings-data columns are NaN. Coverage set = the 6 most-recent-quarter columns (`reported_eps`, `surprise_eps_dollar/pct`, `reported_rev`, `surprise_rev_dollar/pct`) PLUS any populated q-beats data columns (`q{1..20}_reported_eps`, `q{1..20}_surprise_*`, etc.) — so a ticker with multi-quarter beats data passes even when its most-recent-quarter cells are NaN. |
| **Color Match Only** | Hides rows where `_earnings_aligned_dates` is empty / NaN / missing — i.e., tickers without at least one indicator-date-on-an-earnings-date match. |

All three filters are AND-combined when more than one is on. Invariant: a row passing the data view filter also passes the dates view filter (data implies date) — the dates check explicitly OR's in the data coverage mask to enforce this.

**Implementation:** [main_window.py:`_apply_view_filters(df)`](trade_scanner_fh/gui/main_window.py) returns a filtered copy of `df`. Wired into:

- **Initial post-scan render** (`_on_scan_done_impl`): the active period's df runs through the filter before populate.
- **Timeframe switch** (`_on_timeframe_changed`): same — every switch re-applies the current filter state.
- **Toggle change** (`_reapply_view_filters_for_active_period`): re-renders the active period when the user flips either checkbox.
- **Excel/CSV export** (`_write_xlsx_multi_sheet`, `_write_csv_export`): each selected period runs through the filter so what's exported matches what's displayed. Per-period filtering — multi-period exports filter each period independently.
- **Send-to-Watchlist** (`_send_to_watchlist`): reads `results_table.get_symbols()` which is already populated from the filtered df.

**What's NOT affected:** `self._period_results` always holds the unfiltered scan output. Toggling a view filter off restores all rows without re-scanning.

**Preset persistence (v4):** `view_earnings_dates_only`, `view_earnings_data_only`, and `view_color_match_only` save/load via QSettings-backed preset JSON. Loading a preset with view-filter state on a live scan triggers an immediate re-render of the active period. v3 presets with the legacy `view_earnings_only` key load cleanly — that key maps onto `view_earnings_data_only` (matches the v3 semantics, which checked the 6 most-recent-quarter columns).

---

## Display-only mode & red-on-fail coloring

Implemented at:
- **Scanner side**: `scanner._compute_display_only_fails(params, row)` (scanner.py:986 ff.) returns a `{column_key: True}` dict for cells that would have failed the threshold. Stashed on the row as `_display_only_fails`.
- **Widget side** (v8.0.0): the default colour rule *"Display-only value
  fails its filter"* (`gui/coloring.py`) paints every flagged cell `#e74c3c`.
  See [Color rules](#color-rules-v800) — the old hard-coded order (streak
  green, then fail red, then the match palette) is now the default rules'
  ranking, and every piece of it can be edited, reordered or turned off.

**To add red-on-fail support to a new filter**, add a corresponding `_flag_min` / `_flag_max` call (or a custom block) inside `_compute_display_only_fails` matching the filter's comparison logic in `_build_filter_stages`. Use the same column-key the value lives under in the row dict.

---

## Surge Detection modes

Four modes ship in [`indicators.py`](trade_scanner_fh/indicators.py), selected via the **Mode** combobox in the surge row of the indicator panel and dispatched in [`scanner.py:_compute_ticker`](trade_scanner_fh/scanner.py).

| Mode (`surge_mode`) | Detector | What it picks as Surge Start |
|---------------------|----------|------------------------------|
| `trend` (default) | `surge_trend_continuous` | The earliest bar from which the rally to the global peak never gave back more than `Max DD %` from any intermediate running high. Catches the entire run-up, including any leading capitulation low. |
| `ignition` | `surge_ignition` (wraps trend) | Re-anchors the start to the **catalyst bar** — first bar inside the trend rally whose day-over-day close gain ≥ `Day %` AND volume ≥ `Vol ×` × median of the prior 20 days' volumes. If no qualifying bar exists, falls back to the trend start. |
| `close` | `surge_detection(use_high_low=False)` | Legacy fixed-window: maximum close-to-close gain over `Days` rolling windows. |
| `high_low` | `surge_detection(use_high_low=True)` | Legacy fixed-window: maximum low-to-high (intraday-aware) gain over `Days` rolling windows. |

**Per-mode field activation** (others are greyed and visibly muted via `IndicatorRow._GREYED_INPUT_STYLE`):

| Mode | `Min %` | `Max DD %` | `Vol ×` | `Day %` | `Days` |
|------|:-------:|:----------:|:-------:|:-------:|:------:|
| trend | ✓ | ✓ | – | – | – |
| ignition | ✓ | ✓ | ✓ | ✓ | – |
| close | ✓ | – | – | – | ✓ |
| high_low | ✓ | – | – | – | ✓ |

**Ignition reported `surge_pct`** is the gain from the catalyst close to the global peak — NOT the full trend-continuous run-up. This makes the % a useful "what would I have caught if I'd entered on the catalyst" number. The trend's `Min %` filter still applies (so a tiny post-catalyst move below the threshold is filtered out at the funnel layer).

**Non-strict fallback:** ignition mode does NOT filter out rallies that lack a catalyst bar — it just falls back to the trend-continuous start so the row still surfaces. To make ignition strict (require a catalyst), tighten `Vol ×` and `Day %` until the funnel's `Min %` filter knocks out non-catalyst rallies (whose post-trend-start gain remains under the threshold).

**Why ignition is built on top of trend rather than as a standalone detector:** the user wants the SAME definition of "what counts as a rally" (drawdown-gated continuity to global peak) — only the START label changes. Wrapping `surge_trend_continuous` keeps the rally-detection logic in one place; future tweaks (a new drawdown definition, etc.) automatically apply to both modes.

**Tests:** [`test_surge_trend_continuous.py`](trade_scanner_fh/tests/test_surge_trend_continuous.py) (trend mode + UI) and [`test_surge_ignition.py`](trade_scanner_fh/tests/test_surge_ignition.py) (ignition algorithm + greyout + preset round-trip + scanner dispatch + filter-window cap regression).

---

## RVOL filter, ADR%/$ADR, and stop columns (2026-06)

Additions that follow the standard pipeline but are easy to confuse,
so the contracts are spelled out:

**RVOL (Relative Volume)** is a full standard indicator row — 3-state
panel row, funnel stage, output column:

- `indicators.relative_volume(df, lookback=20)` = last bar's volume ÷
  mean volume of the **prior** `lookback` bars (the last bar is excluded
  from its own baseline). 1.0 = average, 2.0 = double. NaN when fewer
  than `lookback + 1` bars, when the prior-window mean is zero /
  non-finite, or when the last bar's volume is NaN.
- Computed against the **full history up to the End date**
  (`full_to_end`), not the scan window — a 1D scan still gets a
  20-bar baseline.
- `ScanParams`: `rvol_enabled` / `rvol_display_only` /
  `rvol_lookback` (default 20) / `rvol_min` (default 1.5). Funnel stage:
  `RVOL >= {min}`; display-only red-on-fail via `_flag_min`.
- Deliberately independent from `surge_ignition`'s internal volume gate
  (that one is a *median*-based multiple evaluated per candidate bar
  inside a rally; RVOL is a *mean*-based snapshot of the latest bar).

**ADR% formula change (2026-06):** `indicators.adr_pct` now uses the
classic ratio form `mean(100 × (High/Low − 1))` over the trailing
`lookback` bars (previously `mean((High − Low)/Close) × 100`), and the
default lookback moved **14 → 20** (`ScanParams.adr_lookback` + the
panel row's "Days" spinbox). Bad bars (Low ≤ 0) are masked out of the
mean, mirroring the old form's zero-Close guard. **Presets that
explicitly stored a lookback keep their stored value** — only the
default changed (`from_dict` only overwrites present keys).

**$ADR (Avg Daily Range $)** is a full standard indicator row — 3-state
panel row, funnel stage, output column:

- `indicators.adr_dollar(df, lookback=20)` =
  `adr_pct/100 × End-date Close` — derived from the SAME masked ratio
  mean as ADR%, so the two always agree. NaN when ADR% is NaN or the
  last Close is NaN / non-positive.
- **Shares the ADR% row's lookback** (`ScanParams.adr_lookback` — there
  is deliberately no separate `adr_dollar_lookback`), so one "Days"
  value drives both.
- `ScanParams`: `adr_dollar_enabled` / `adr_dollar_display_only`
  (both default **off** — old presets load unchanged) /
  `adr_dollar_min` (default 0.50). Funnel stage: `$ADR >= {min}`
  (NaN fails); display-only red-on-fail via `_flag_min`.

**ATR Stop and ADR Stop** are NOT filters and have **no panel rows of
their own**. Each is a derived display column that piggybacks on its
parent row: whenever ATR ($ADR) is enabled-or-display-only,
`_compute_ticker` also emits
`atr_stop = close − atr_stop_multiplier × ATR(atr_period)`
(`adr_stop = close − adr_stop_multiplier × $ADR(adr_lookback)`). NaN
when the parent value is NaN; absent when the parent row is off.
Rendered as `$x.xx` via `RESULT_COLUMNS` keys `atr_stop` / `adr_stop`.
There is deliberately no filter stage — a stop level is trade context,
not a screening criterion.

**Configurable stop multipliers (2026-06):** the multipliers are
per-scan tunable via `ScanParams.atr_stop_multiplier` (**default 2.0**
— the previously hard-coded behavior; `scanner.ATR_STOP_MULTIPLIER` is
now the dataclass default) and `ScanParams.adr_stop_multiplier`
(**default 1.0** = `scanner.ADR_STOP_MULTIPLIER`), edited via the
"Stop col ×" spinboxes on the ATR / $ADR panel rows. The multipliers
feed the stop **columns only** — they never affect the ATR Min/Max $
or $ADR Min $ filters.

Presets saved before these existed load unchanged (missing keys default
off; missing multipliers default to 2.0 / 1.0, so an old preset renders
ATR Stop identical to before). Tests:
[`tests/test_rvol_atr_stop.py`](trade_scanner_fh/tests/test_rvol_atr_stop.py)
and [`tests/test_adr_dollar_stops.py`](trade_scanner_fh/tests/test_adr_dollar_stops.py).

---

## Quarter-series filters — beats, consecutive growth & accelerating quarters

Eight earnings filters that read a **run of quarters** rather than the most
recent one. Since v6.3.0 all eight share one primitive in
[`earnings_series.py`](trade_scanner_fh/earnings_series.py) and read the same
point-in-time-correct slice (`report_date <=` scan end, real announcements
preferred over finnhub calendar proxies).

| Row | Metric | Reports |
|-----|--------|---------|
| Consecutive EPS Beats | `surprise_eps_pct` | qualifying run length |
| Consecutive Rev Beats | `surprise_rev_pct` | qualifying run length |
| Consecutive YoY EPS Growth | `yoy_eps_pct` | qualifying run length |
| Consecutive YoY Rev Growth | `yoy_rev_pct` | qualifying run length |
| Accel Quarters — EPS Surprise | `surprise_eps_pct` | series length + span + values |
| Accel Quarters — Rev Surprise | `surprise_rev_pct` | " |
| Accel Quarters — YoY EPS Growth | `yoy_eps_pct` | " |
| Accel Quarters — YoY Rev Growth | `yoy_rev_pct` | " |

Before v6.3.0 the three types were three implementations that quietly
disagreed about the same questions — which run counts, whether it has to be
live, and what a missing quarter does. Beats was trailing-only and broke on
any hole; growth took the longest run anywhere and bridged one; only the
accelerating rows let you choose. Now every row carries the same two controls
and the bridging allowance is a setting, with **defaults that reproduce each
type's original behaviour exactly** — an existing preset selects identically.

### The quarter pool

Each row has its own **Q Cap**, and it is pool-defining: cap=8 means the
filter may look back over the 8 most recently reported quarters and no
further. 0 = no cap. Same slicing basis as the beats Q Cap. The number of
Q-X blocks the table SHOWS is shared across rows — the highest active cap,
no cap = 20 (v8.0.2, see the beats Q Cap above).

Within the pool, quarters are ordered by `period_ending` (fiscal order),
and a quarter is *missing* when it has no row **or** its row has a NaN
value for that metric — the two are indistinguishable by design.

### Shared step rules

- **Missing quarters may be bridged up to the per-type allowance**; one more
  than that breaks the run. Configurable in Settings → Advanced… (see
  [Missing-quarter bridging](#missing-quarter-bridging)).
- **A missing quarter never counts toward a length**, wherever it sits. Length
  is a count of quarters that actually carry data, so bridging only relaxes
  the *continuity test* between two real quarters — it never adds a unit. A
  run of 3 spanning a bridged hole covers four calendar quarters and reports
  **3**. A hole at the *start* of the pool is additionally invisible: there is
  no earlier quarter to measure the gap against, so a leading hole plus one
  hit is a run of **1**, never 2. That is the right answer — the pool boundary
  is arbitrary (Q Cap, the history window), so "a quarter is missing before
  the oldest one in view" is not something the data can support.
- **Negative → positive breaks the run**, however large the move: `-5 →
  +10` is a swing out of contraction, not acceleration within a trend.
  Zero is neither positive nor negative, so `-5 → 0` and `0 → +5` both
  hold.
- **Growth and acceleration thresholds are inclusive** (`>=`). **Beats is
  strict** (`>`) — that is deliberate and long-standing: at `threshold=0`
  only a positive surprise counts, and a dead-on-estimate quarter breaks the
  streak.

### Series and Backward Only

Every one of the eight rows carries the same two controls.

**Series** decides which run is reported when more than one qualifies:

| Mode | Picks |
|------|-------|
| `Longest` | the greatest quarter count; ties go to the newer run |
| `Most Recent` | the run with the newest terminal quarter, however short |

**Backward Only** requires the run to **terminate on the newest quarter in
the pool** — the "is the streak still live?" question. If that quarter is not
a hit the ticker fails outright; the anchor is never stepped back to hunt for
an earlier run. It greys out `Series`, because anchoring leaves at most one
candidate and there is then nothing to choose between.

This matters more than it sounds. Without it, a growth filter reporting "6
consecutive quarters of YoY EPS growth" will happily pass a stock whose six
qualifying quarters ended eighteen months ago and whose last six are all
declines — because the pass condition is "there *exists* a run of length ≥ N".
The only prior workaround was setting Q Cap equal to Min, which is blunt and
still admits a run that misses the newest quarter.

**N/A quarters at the newest end (v8.0.0).** The growth and accelerating pools
drop a quarter whose metric is N/A — a YoY whose year-ago EPS is under the
$0.05 base, or that has no year-ago quarter at all — so a run used to end on
whichever quarter last *had* a value, however long ago. ELOX passed Backward
Only on a 2023 run: its 2026 report has no YoY and the history between is
empty. The newest end is now held to the same bridging allowance as any other
hole: with the default of 1, one N/A newest quarter may be stepped over (ATRO:
Q-1's YoY is N/A, the run is Q-2..Q-4), two or more fail Backward Only. Beats
never had the hole — an N/A surprise is a miss. Measured on the live store at
the EPS YoY preset's settings (cap 4, min 3): 4 of 1,747 passing tickers drop
(ELOX, INDO, WBX — real multi-year holes — and HEI-A, whose newest quarter
finnhub stamped 2026-09 against a 2026-07 fiscal close, which reads as two
missing quarters); uncapped, 68 of 1,825. Without Backward Only nothing
changes. This amends spec line 94 ("the most recent quarter ... that has
data"), which never considered a valueless newest quarter.

**Defaults, chosen to preserve each type's prior behaviour:**

| Type | Series | Backward Only | Bridging | Threshold |
|------|--------|---------------|----------|-----------|
| Beats | `Longest` | **on** | 0 | strict `>` |
| Growth | `Longest` | off | 1 | inclusive `>=` |
| Accelerating | `Longest` | off | 1 | inclusive `>=` |

The funnel log names the active mode, so `Consec EPS Beats >= 3 (>0%,
backward)` and `… (longest)` are distinguishable after the fact — "4 passed"
means very different things under the two.

### Missing-quarter bridging

How many consecutive **missing** fiscal quarters a run may span before it
breaks, set per filter type in Settings → Advanced… and persisted to
`user_config.json` as `SERIES_MAX_BRIDGED_BEATS` / `_GROWTH` / `_ACCEL`
(range 0–4; defaults 0 / 1 / 1).

0 means any hole ends the run. The ceiling of 4 is deliberate: bridging a
full year of non-reporting is about as far as "consecutive" can be stretched
before the word stops meaning anything.

Note the interaction with the pool: a quarter counts as *missing* when it has
no row **or** its row has a NaN value for that metric — except for beats,
where a present row with a null surprise is treated as a **miss that breaks
the run**, not as a hole. `surprise_*_pct` is null often enough that the other
reading would rewrite history: measured across the live store it moves 2.56%
of EPS streaks, and AFRM would report a live 13-quarter beat streak on a
ticker whose newest quarter has no surprise figure at all.

### Consecutive YoY Growth

A quarter is a hit when its YoY growth clears the Growth % threshold. By
default the filter reports the **longest qualifying run anywhere in the
pool** — tick Backward Only to require a live run instead.

**Every quarter behind the count is on screen (v8.0.0).** A growth row draws
Q-X blocks as the beats rows do. Before, only the beats filters drew blocks,
so a growth count over four quarters beside beats blocks capped at three hid a
quarter it used. Blocks are data, not per filter: since v8.0.2 both sides show
the highest active Q Cap's worth (no cap = 20; until then an uncapped growth
row drew only back to the oldest quarter its run counted, while an uncapped
beats row drew 20). The row also gains a **Span** and **V** cell like the
accelerating filters, and since v8.0.2 a **Start** / **End** report-date pair
(hidden by default). The **"Quarter counted in the YoY … growth run"**
default colour rule shades the YoY cell of each quarter the run counted — not
Q-1..Q-count: a run that stepped over an N/A Q-1 is Q-2..Q-4.

Note the display is capped, not the calculation's reach beyond it: the count
never reads past the Q Cap, and the blocks are at least that wide, so they
always cover every quarter it could have used. Any uncapped quarter row means
20 blocks per side — set Q Caps on every quarter row to keep the table narrow.

### Accelerating Quarters

**Acceleration is measured in percentage points.** `V = 20 → V = 25` is a
move of **+5**, not +25%.

| Parameter | Meaning |
|-----------|---------|
| `Start %` | the first (oldest) quarter of the series must clear this; later quarters are unconstrained in absolute terms |
| `Step pp` | every step must gain at least this many percentage points |
| `Min Count` | quarters in the series, inclusive of the start. Floors at 2 — a one-quarter "series" has no acceleration step |
| `Q Cap` | pool size, as above |
| `Series` | `Longest` (greatest count, ties to the newest end) or `Most Recent` (newest-ending series) |
| `Backward Only` | anchor on the newest quarter that has data and build only that series; since v8.0.0 no more than the bridging allowance of N/A quarters may sit newer than it. Greys out `Series` |

Series construction is two passes. Pass 1 extends backward from each
terminal quarter as far as the step rules allow, giving that terminal its
maximal chain. Pass 2 walks that chain from its oldest end to the **first
quarter clearing `Start %`** — the series begins there. So a chain whose
oldest quarters sit below the starting threshold is not rejected; the
series simply starts later, which is what lets a stock accelerating *up
through* the threshold from below qualify. Each terminal quarter
therefore yields at most one series.

`Backward Only` is strict: if the anchor quarter terminates no qualifying
series, the stock fails. The anchor is never stepped back to hunt for an
earlier one. That is the distinction from `Most Recent`, which ranks by
recency but does not require the series to end on the newest quarter.

### Output columns

Each accelerating row emits three condensed cells, rendered only when
that row is enabled or display-only:

| Column | Example | Notes |
|--------|---------|-------|
| `{prefix}_len` | `4` | quarter count of the resolved series |
| `{prefix}_span` | `2024-06 -> 2025-03` | start and end **fiscal period** |
| `{prefix}_vals` | `+12.50% -> +33.00%` | `V(start)` and `V(end)` |

The span shows `period_ending`, not `report_date`, because only the
fiscal period is monotonic with the series order — a late filing can
announce a Q4 after the following Q1 (JOB, BYSI and LHX all do in the
live store) and one ticker carries a plainly corrupt report_date, which
made report-date spans read backwards. The report dates still travel on
the row as `_{prefix}_start_date` / `_end_date` and still **anchor the
cell's earnings match-colour**: all three cells light up when an
indicator date pairs with *either* end of the series. This is the one
place a cell has two anchor candidates rather than one — see
`_anchor_date_candidates` in widgets.py.

The two growth rows (v8.0.0) emit the same Span / V pair beside their count,
anchored the same way; their count cell still takes no part in date matching.
Every series filter also records the Q-X numbers it counted in a
table-internal `_{prefix}_qs` list — matched on `period_ending`, because a
late filing puts report order and fiscal order out of step — which is what the
colour rules' *is counted in the run of* test reads.

When nothing in the pool reaches `Min Count`, the best sub-threshold
candidate is still reported (with `qualifies=False` internally) so
display-only mode shows how far the ticker actually got and the
red-on-fail colouring has a value to mark. The filter still rejects it.

### Interactions

These six are **independent** — of each other and of the beats filters.
None greys out another, none locks Sequenced Run (they add scalar
columns, not a wide multi-quarter block), and several can be stacked as
an AND. A ticker with no earnings history fails them regardless of the
`Earnings Data` toolbar toggle, matching the beats convention.

**Tests:**
[`test_earnings_series.py`](trade_scanner_fh/tests/test_earnings_series.py)
(the algorithm, including the spec's T1–T8 acceptance cases),
[`test_quarter_series_integration.py`](trade_scanner_fh/tests/test_quarter_series_integration.py)
(ScanParams → columns → filter stages → red-on-fail) and
[`test_quarter_series_gui.py`](trade_scanner_fh/tests/test_quarter_series_gui.py)
(panel wiring, greyout, presets, match-colour anchoring).

---

## Match-color anchoring system

When a non-earnings indicator date (max_gap_date, surge_start_date, up_gap_start_date, down_gap_start_date, min_gap_date, surge_end_date) matches a ticker's earnings report date, the scanner stashes that date in `_earnings_aligned_dates` (scanner.py:963 ff.). The widget then assigns each matched date a deterministic-random palette color (per-ticker seeded so cross-ticker matches get distinct colors) and **paints every cell in the matched "unit" with that color**.

### How the unit definition works

The widget defines an "anchor date" for each column via `_anchor_date_value(key, row_data)` (widgets.py:1319 ff.):

| Column type | Anchor date |
|-------------|-------------|
| Date column (e.g. `max_gap_date`, `q3_report_date_eps`) | self |
| Static indicator value (`max_gap_pct`, `surge_pct`, etc.) | mapped via `_INDICATOR_VALUE_TO_DATE` |
| Q-i value (`q3_reported_eps`, `q3_surprise_rev_dollar`, etc.) | same-quarter date column (`q3_report_date_eps` / `q3_report_date_rev`) |
| Most-recent earnings (`reported_eps`, `surprise_rev_pct`, etc.) | `last_report_date` if present, else `q1_report_date_eps` / `_rev` |
| Anything else (symbol, close, pct_gain, streak counts) | `None` — no match-coloring |

For each cell, the widget looks up its anchor date value, checks if that value is in `aligned_color_map`, and applies the matching palette color. This means an entire unit (e.g. `max_gap_pct` + `max_gap_date`, or a Q-i triplet `q3_report_date_rev` + `q3_reported_rev` + `q3_surprise_rev_dollar` + `q3_surprise_rev_pct`) shares one color.

### The palette (`_ALIGN_PALETTE`, widgets.py:2030 ff.)

10 hand-curated colors restricted to the cool half of the wheel (cyan → teal → blue → indigo → purple → violet). Excludes:
- Reds: hue ∈ [330°, 30°]
- Yellows: hue ∈ [30°, 90°]
- Greens: hue ∈ [90°, 165°]
- Brightness < 150

Test guard: `test_aligned_palette_excludes_red_yellow_green_families` in `tests/test_column_reorder_and_palette.py`.

### Per-match randomization

For each unique aligned date in a row, the picker seeds `random.Random(f"{symbol}|{iso_date}")` and draws a base palette index, then linear-probes forward to avoid in-row collisions. Properties:
- Stable: same `(ticker, date)` re-renders the same color across sorts and timeframe switches.
- Cross-ticker independence: AAPL and MSFT on the same date almost always get DIFFERENT colors.
- Within-row uniqueness: distinct dates in the same row always get distinct colors (up to palette size).

**To add a new column to the match-color system**, just add an entry to `_INDICATOR_VALUE_TO_DATE` (for static columns) or rely on the Q-i regex match in `_anchor_date_value` (for new q-block schemas). Make sure the anchor date column is itself populated in the row dict.

### Fuzzy match tolerance (±N calendar days)

Default tolerance is **±1 day** — covers common timing offsets (after-hours report vs next-day price reaction, half-day weekend offset, calendar-provider rounding). User-tunable via **Settings → Color Match Tolerance…** (range 0–7; 0 = exact-only legacy behavior). Persists across sessions via `QSettings` under `match_color/tolerance_days`. Wired through:

- [`ScanParams.match_color_tolerance_days`](trade_scanner_fh/scanner.py) — defaults to 1.
- `MainWindow._match_color_tolerance` (loaded in `__init__` via `_load_match_color_tolerance_pref`, saved via `_save_match_color_tolerance_pref`).
- Passed into every period's params via `IndicatorPanel.build_scan_params(..., match_color_tolerance_days=...)`.

**Affects ONLY the visual color pairing** — does not change any funnel filter, ticker count, or earnings statistic. Already-rendered results are not re-coloured when the tolerance changes; the new value applies to the NEXT scan.

**Canonical map (paired-color sharing):** when an indicator date X matches a report date Y at offset ≠ 0, both X and Y end up in `_earnings_aligned_dates`. Naively this would assign each its own color (different ISO → different palette seed). To make the pair render in ONE color, the scanner also emits `_earnings_aligned_canon: dict[iso, canonical_iso]` mapping every matched date to its match's canonical (always the report date). The widget keys the color map off canonical isos, so X-cell and Y-cell both look up to Y's color. Tie-break when multiple report dates fall within tolerance: pick the closest (then earliest on ties) — deterministic and stable.

**Backward compat:** exact matches (offset == 0 for all matched indicators in a row) emit no canonical map — the row payload stays lean, and the widget falls back to the legacy one-color-per-iso seeding. Unit-tested by `test_exact_match_does_not_emit_canonical_map` and `test_widget_falls_back_when_no_canonical_map`.

---

## Color rules (v8.0.0)

What colours the results table is a ranked list of **rules**, edited in
**Color Rules…** (ribbon, next to Hide FV Columns) and **saved with the
preset** (`color_rules`). A preset saved before v8.0.0 loads the default
rules, which are exactly the three schemes older versions hard-coded:

| Default rule | Scope | Condition | Paints |
|---|---|---|---|
| Earnings date match | row | the scanner's indicator-date ↔ report-date match (Settings → match tolerance) | each matched date's unit, random palette colour per match |
| Display-only value fails its filter | row | any display-only filter fails | the failing cells, `#e74c3c` |
| Quarter inside the EPS beats streak | quarter | quarter is counted in the EPS beats streak | that quarter's EPS cells, `#4caf50`, N/A cells left alone |
| Quarter inside the Rev beats streak | quarter | quarter is counted in the Rev beats streak | that quarter's Rev cells, `#4caf50`, N/A cells left alone |
| Quarter counted in the YoY EPS growth run | quarter | quarter is counted in the YoY EPS growth run | that quarter's YoY EPS cell, background `#1d3f5c` |
| Quarter counted in the YoY Rev growth run | quarter | quarter is counted in the YoY Rev growth run | that quarter's YoY Rev cell, background `#1d3f5c` |

**Rules version 2 (v8.0.0 round 2).** The streak rules used to test "quarter
number ≤ streak", which is only right while the streak ends on Q-1 in report
order; they now test membership, so they stay right under Most Recent /
Longest and across a late filing. They also leave N/A cells unpainted: a
green N/A YoY cell read as "N/A counted as a beat" when the count was
correct. The growth-run rules are new (background, so they combine with
streak green). A preset saved by an earlier 8.0.0 build is upgraded on load —
a default rule is replaced only if it is still exactly the version-1 default
(its on/off switch is kept); an edited default is left as saved; the two
growth rules are added after the Rev streak rule.

A test (`tests/test_v8_coloring.py`) compares the engine with these defaults
against a verbatim copy of the 7.0.2 renderer, cell by cell, on hand-built
edge cases and a seeded 400-row random corpus — amended in one marked place
for the N/A rule above.

**A rule** has:

- **Test** — *each row*, or *each quarter* (Q-1…Q-N, with `Q-X` columns
  meaning "this quarter").
- **Conditions**, joined by *all* or *any*:
  - **Value** — any column vs a number (`2.5B` works) or another column;
    between; blank; in the top / bottom N % of the period; text contains.
  - **Filter result** — a display-only filter (or any) fails / passes.
  - **Date** — date A within ± N days of, or at least N days before / after,
    date B or *any earnings report date* in the row.
  - **Quarter number** — for per-quarter rules: compared with a number or a
    column, or **is counted in the run of** a beats / growth / accelerating
    filter (the quarters that filter actually counted).
  - **Earnings date match** — the scanner's own matching.
- **Color** — the whole row, chosen columns (a `Q-X` type means that type at
  every matching quarter), or the cells the conditions use (plus, for date
  rules, each matched date's linked value cells).
- **Style** — text colour, background, bold; each colour **none**, **fixed**
  (any colour — the full colour picker, custom colours included) or
  **random** from an editable palette. Random is stable per ticker and
  distinct between matches in one row; a background draw is salted so text
  and background never collide by construction.
- **Leave N/A cells uncolored** — the rule skips a target cell with no value.

**Precedence:** higher in the list wins, **per style channel** — the strongest
rule that sets a cell's text colour wins its text colour, independently of
which rule wins its background or bold.

A rule that reads a column the scan did not produce is **inactive**, not an
error: the editor shows "needs <column>" and the rule stays saved. The editor
shows each rule's live match count for the period on screen; **Apply**
repaints immediately.

**Excel export** colours **every period's sheet** (font, fill, bold) by the
same rules — before v8.0.0 only the period on screen was coloured, because
colours were read back off the table model.

**Export headers are unique (v8.0.0 round 2).** The EPS and Rev blocks both
label their date column "Q-k Date". Every export built its sheet keyed by
header, so with both sides on screen the Rev date overwrote the EPS one and a
column vanished per quarter (7.0.2 and earlier too — unnoticed because one
report usually dates both); from v8.0.0 the colour pass, which places by
position, then painted one cell over. Clashing headers now carry their side —
`Q-1 Date (EPS)` / `Q-1 Date (Rev)` — in Excel and CSV alike; every other
header is unchanged.

### Favorites (v8.0.1)

A **favorite** is one rule saved by name and shared by **every preset** (rules
themselves stay per preset). In **Color Rules…**:

- **Save:** right-click a rule → **Save as favorite…** (or ★ Favorites ▾ →
  *Save selected rule as favorite…*). The name defaults to the rule's; reusing
  a name asks before replacing it. A favorite is a **copy** — editing the rule
  afterwards does not change it; save again under the same name to update it.
- **Use:** ★ Favorites ▾ lists them. Picking one **adds a copy to the rule
  list** above the selected rule, named after the favorite — it paints nothing
  until **Apply** / **OK**, like any other edit. If an identical rule is
  already in the list it is selected instead of duplicated.
- **Greyed out** when the scan on screen cannot feed it, with the reason in
  the entry: a column its conditions read is missing ("needs Beta (calc)"), a
  series-run test whose filter did not run ("needs the YoY EPS growth run
  filter"), a per-quarter rule with no Q-X columns, or a "Chosen columns" rule
  none of whose columns exist. Before any scan every favorite is greyed ("run a
  scan first"). The earnings-date match and "any display-only filter" tests
  read the scan's own per-row data and are never greyed. Checked against the
  **period on screen** — hidden columns count — each time the menu opens, so a
  scan finishing while the editor is open is picked up.
- **Manage favorites…** renames and deletes. Rules already added from a
  favorite are copies and are not touched.

Stored in `scanner_data/color_rule_favorites.json`, so exe rebuilds keep it.

Implementation: `coloring.py` (`gui/coloring.py` before 9.3.0; pure
evaluation — no Qt objects — shared by the table, the exporter and since
9.3.0 the command line's XLSX; `unmet_requirements` is the favorites'
availability check), `gui/color_rules_dialog.py` (editor, favorites menu,
`ManageFavoritesDialog`), `gui/color_favorites.py` (the favorites store),
`ResultsTable.set_color_rules`, `MainWindow._apply_color_rules`.

---

## Adding a new indicator

Since v9.0.0 a filter family is **one declaration** in the filter registry
(`filters/`). Before that, one filter was wired by hand in about eight places
(ScanParams fields, the compute loop, the funnel stage, the Display Only flag,
the panel row, `build_scan_params`, the result column, the header tooltip), and
forgetting one of them was the classic bug. Now those are all generated from
the declaration, along with the run spec's validation, `describe`, the
backtest's point-in-time check and preset loading.

Concrete example: "VWAP distance %".

### Step 1: The pure function (`indicators.py`)

```python
def vwap_distance_pct(df: pd.DataFrame, *, lookback: int = 20) -> float:
    """(close - VWAP) / VWAP * 100 over the last `lookback` bars; NaN when
    there are too few bars or no volume."""
    if len(df) < lookback or "Volume" not in df.columns:
        return np.nan
    tail = df.iloc[-lookback:]
    typical = (tail["High"] + tail["Low"] + tail["Close"]) / 3.0
    vol = tail["Volume"].astype("float64")
    if vol.sum() <= 0:
        return np.nan
    vwap = float((typical * vol).sum() / vol.sum())
    return (float(tail["Close"].iloc[-1]) - vwap) / vwap * 100.0
```

Keep it pure: a DataFrame slice in, a scalar out.

### Step 2: The declaration (`filters/volume.py`, appended to `SPECS`)

```python
VWAP_DIST = FilterSpec(
    key="vwap_dist", prefix="vwap_dist", label="VWAP Distance %",
    section=SECTION, group=GROUP,            # the module's panel category
    params=(
        Param("lookback", "Days", "int", 20, field="vwap_dist_lookback", read=int,
              min=2, max=200),
        Param("min_pct", "Min %", "float", 0.0, field="vwap_dist_min",
              min=-100.0, max=100.0, step=0.5),
    ),
    columns=(Column(
        "vwap_dist_pct", "VWAP Dist %", lambda x: f"{x:+.2f}%",
        tooltip="VWAP Distance: the close's distance above (+) or below (-) the "
                "volume-weighted average price of the last N sessions, in %."),),
    checks=(Check("vwap_dist_pct", "ge",
                  lambda p: f"VWAP Dist ({p.vwap_dist_lookback}d) >= {p.vwap_dist_min:g}%",
                  lo="vwap_dist_min", missing="fail", numeric=True),),
    compute=lambda ctx: ctx.row.__setitem__(
        "vwap_dist_pct", indicators.vwap_distance_pct(
            ctx.full, lookback=ctx.params.vwap_dist_lookback)),
    needs=frozenset({NEEDS_FULL}),
    trailing=lambda p: p.vwap_dist_lookback + 1,
    score=HIGHER,
)
```

What each part does:

| Part | Generates |
|---|---|
| `key`, `prefix` | The panel / preset / spec key, and the ScanParams fields `vwap_dist_enabled`, `vwap_dist_display_only` |
| `params` | One ScanParams field and one panel control each, with type, range, step and default; the spec validator's error text |
| `columns` | The result column, its format and its **header tooltip** (also the row's hover help). New families must have one |
| `checks` | **Both** the funnel stage and the Display Only red flag, from one object, so they cannot disagree. `ge` / `le` / ranges; `missing="fail"` makes N/A fail (the safe default for new families) |
| `compute` | The per-ticker step. `ctx` holds the bars (`window`, `full`), `params`, `end_ts`, `row` (write your columns here) and the lookups your `needs` ask for |
| `needs` | What data the scan must load (`NEEDS_FULL`, `NEEDS_BENCHMARKS`, `NEEDS_HISTORY`, `NEEDS_REVISIONS`…) |
| `trailing` | Bars the family reads before the window, counted **only when it is live** (it sets how far back the split-seam quarantine looks) |
| `score` | The default direction when the column is a score factor |
| `point_in_time` | Leave `True` only if the family reads nothing after the scan's End. Set `False` for current values (snapshots, classifications); the backtest then refuses it unless `allow_non_pit` |

A family whose work only makes sense on survivors (expensive per-ticker
reads) can be computed late, after the cheap stages: see
`registry.LATE_COMPUTE` and the revisions families.

### Step 3: Tests

- Test the function against **hand computations**, not frozen constants.
- Test the family end to end (filter, Display Only, missing data) with the
  `fake_scan_cache` fixture.
- Run the guard tests: `test_filter_registry.py` (drift guard, the
  funnel-equals-flag property test, the point-in-time invariant) and the
  inventories that list every family on purpose (`test_display_only.py`,
  `test_v10_filter_pane.py`, the tooltip set in
  `test_v820_q1_dates_tooltips_reconcile.py`). Update the inventories
  deliberately.
- Mutation-check: break each rule and confirm a test fails.
- A new **module** also goes into `registry._GROUP_MODULES` and the
  `hiddenimports` of `Trade_Scanner_FH.spec` (a guard test checks the build list).

### Step 4: Prove nothing else moved

New families are off by default and absent from older presets, so every saved
preset must select exactly the same tickers. `tests/_golden_master.py` captures
every preset × window on a frozen store copy and compares two captures cell by
cell.

---

## Adding or modifying a filter

Change the family's `Check` (its comparison, bounds or missing-data policy):
the funnel stage and the Display Only flag change together. A handful of
v8.2.0 families do not fit a declarative shape and use explicit hooks
(`stage_hook`, `flag_hook`); for those, update **both** hooks, which is the
old foot-gun that survives only there. Add a regression test with the new
semantics and run the golden master: every changed cell must be one you meant.

---

## Adding a new OHLCV data source (e.g. Polygon)

The current OHLCV pipeline is yfinance-only via `data_engine.py`. To add Polygon (or any other source) cleanly:

### Architectural pattern: provider interface

Currently `data_engine.download_one(symbol)` calls `yf.download(...)` directly. To support multiple providers without forking the cache:

**Step 1: Define a provider interface.** Create `data_providers.py`:

```python
from abc import ABC, abstractmethod
from datetime import date
import pandas as pd
from dataclasses import dataclass
from typing import Optional

@dataclass
class OHLCVResult:
    symbol: str
    df: Optional[pd.DataFrame]   # DatetimeIndex, OHLCV columns
    status: str                  # "ok" | "no_data" | "error"
    error_msg: str = ""

class OHLCVProvider(ABC):
    name: str

    @abstractmethod
    def fetch(
        self, symbol: str, *,
        start: Optional[date] = None, end: Optional[date] = None,
    ) -> OHLCVResult: ...

    @abstractmethod
    def fetch_many(
        self, symbols: list[str], *,
        start: Optional[date] = None, end: Optional[date] = None,
        progress_cb=None,
    ) -> list[OHLCVResult]: ...
```

**Step 2: Wrap the existing yfinance code as `YFinanceProvider`** in `data_providers.py`. Move the yfinance imports + `yf.download()` call out of `data_engine.py` into this provider.

**Step 3: Implement `PolygonProvider`** in the same file:

```python
class PolygonProvider(OHLCVProvider):
    name = "polygon"

    def __init__(self, api_key: str):
        self._api_key = api_key
        self._session = requests.Session()
        self._base = "https://api.polygon.io/v2/aggs/ticker"

    def fetch(self, symbol, *, start=None, end=None) -> OHLCVResult:
        # /v2/aggs/ticker/{ticker}/range/1/day/{from}/{to}
        url = f"{self._base}/{symbol}/range/1/day/{start}/{end}"
        try:
            resp = self._session.get(
                url, params={"apiKey": self._api_key, "limit": 50000}, timeout=20,
            )
            if resp.status_code == 429:
                # Rate-limited — caller should back off
                return OHLCVResult(symbol, None, "error", "rate_limited")
            data = resp.json()
            if data.get("status") != "OK" or not data.get("results"):
                return OHLCVResult(symbol, None, "no_data")
            # Polygon returns: [{"v": vol, "o": open, "h": high, "l": low,
            #                   "c": close, "t": ms_timestamp, ...}]
            df = pd.DataFrame(data["results"])
            df.index = pd.to_datetime(df["t"], unit="ms").dt.normalize()
            df = df.rename(columns={
                "o": "Open", "h": "High", "l": "Low",
                "c": "Close", "v": "Volume",
            })[["Open", "High", "Low", "Close", "Volume"]]
            return OHLCVResult(symbol, df, "ok")
        except Exception as exc:
            return OHLCVResult(symbol, None, "error", str(exc))

    def fetch_many(self, symbols, *, start=None, end=None, progress_cb=None):
        # Polygon free tier = 5 calls/min; paid tiers = much higher.
        # Use a thread pool with rate-limit-aware throttling.
        from concurrent.futures import ThreadPoolExecutor, as_completed
        results = []
        with ThreadPoolExecutor(max_workers=10) as pool:
            futures = {
                pool.submit(self.fetch, s, start=start, end=end): s
                for s in symbols
            }
            for i, fut in enumerate(as_completed(futures), 1):
                results.append(fut.result())
                if progress_cb:
                    progress_cb(i, len(symbols), futures[fut])
        return results
```

**Step 4: Refactor `data_engine.py` to delegate to a provider:**

```python
# In data_engine.py
from . import config

_provider_cache = None

def get_provider() -> OHLCVProvider:
    global _provider_cache
    if _provider_cache is None:
        from .data_providers import YFinanceProvider, PolygonProvider
        if config.OHLCV_PROVIDER == "polygon":
            key = os.environ.get("POLYGON_API_KEY") or config.POLYGON_API_KEY
            _provider_cache = PolygonProvider(key)
        else:
            _provider_cache = YFinanceProvider()
    return _provider_cache

def download_one(symbol: str) -> ScrapeResult:
    provider = get_provider()
    # ... existing incremental-update logic ...
    result = provider.fetch(symbol, start=start_date, end=end_date)
    # ... existing parquet-write logic ...
```

**Step 5: Add config knobs** (`config.py`):

```python
OHLCV_PROVIDER = "yfinance"  # "yfinance" | "polygon"
POLYGON_API_KEY = ""         # also overridable via POLYGON_API_KEY env var
```

**Step 6: Add a Data menu item** (`gui/main_window.py`) for "Set Polygon API Key..." that prompts and persists via QSettings (or `keyring`).

**Step 7: Update PyInstaller spec** (`Trade_Scanner_FH.spec`) — no new hidden imports needed if `requests` is already bundled.

**What's preserved:** the parquet cache schema, `load_ohlcv`, all the indicator math, the entire scanner pipeline. Provider swap is invisible to everything downstream.

**What's NOT preserved:** the `ScrapeReport` summary text mentions yfinance specifically — update or genericize. The validation logic in `data_engine.validate_ticker` may flag Polygon-specific quirks (different missing-bar policy, different volume scale). Run validation on a sample post-cutover.

---

## Adding a new earnings data source

Earnings has five providers today (Finviz + Zacks + Finnhub for history; Nasdaq + Yahoo for dates). To add a sixth (say IEX Cloud as a history source):

1. Implement the fetch function in a new module — return rows in `earnings_history.COLUMNS` schema with `source="iex"`. Stamp `period_ending` to **day-1 of the fiscal-quarter month** at row construction (matching the Finviz/Zacks/Finnhub convention) so cross-source dedup keys match.
2. Add bulk/gap/spot fill functions following the `finviz_fill` / `finnhub_fill` template — both now delegate the loop to `fill_framework.run_fill_loop` with a `FillSpec` (checkpoint resume, periodic flush, block backoff-rewind, parse-spike alarm, finalize all come for free). Raw rows go to `earnings_raw/iex/<run_id>.parquet` before collapsing to the consumer schema; flushes use `fill_framework.flush_pending_to_disk` (per-`(ticker, source)` PK replacement) so re-pulls don't accumulate dups.
3. Update `_SOURCE_PRIORITY` in `dedupe_history` if the new source should slot into the per-`(ticker, period_ending)` priority chain. Current ordering: `finviz > zacks > finnhub`. A new source typically picks a position in the chain (most authoritative → least) and the lower-priority sources only fill slots no higher-priority source has covered.
4. Update `_LAST_PRIORITY` / `_NEXT_PRIORITY` in `earnings_reconcile.py` to insert the new source in the chain. Current order: `nasdaq > yahoo > finviz > zacks > finnhub` (live calendar feeds first, then history sources by authority). For IEX-as-history, pick its slot among the history sources — e.g. `nasdaq > yahoo > iex > finviz > zacks > finnhub`.
5. Add a Data menu action to trigger the IEX fill — follow the pattern at `gui/main_window.py` for the existing per-source actions (Bulk / Gap / Spot, with Stop button + worker thread), and give the worker a bar in the earnings progress panel (`gui/earnings_coordinator.py`).
6. The `cross_source_slot_overlap` integrity check and the cross-source disagreement report are source-agnostic (they key on `(ticker, period_ending)` + `source`), so they pick the new source up automatically once `_SOURCE_PRIORITY` knows it.
7. The scanner's `earnings_history_lookup` is source-agnostic — it just reads the parquet — so no changes there.

---

## Editing mathematical assumptions of existing filters

All math lives in **`indicators.py`** as pure functions. Change a definition there and it propagates through the whole pipeline.

### Common edits and where they live

| Edit | File:location |
|------|---------------|
| Change SMA from simple to exponential | `indicators.price_above_sma` (replace `.rolling().mean()` with `.ewm().mean()`) |
| Change ATR from simple-mean to Wilder's smoothing | `indicators.atr_value` (replace the trailing-N mean with EMA(α=1/period)) |
| Change RS calculation from arithmetic to log returns | `indicators.relative_strength_ratio` |
| Change BBW divisor from middle-band to absolute (Keltner-style) | `indicators.bollinger_band_width` |
| Change consecutive-beats cadence test from period_ending to fiscal-year | `earnings_history.compute_consecutive_beats` (currently uses period_ending — see comments inside for the late-filing rationale) |
| Change "missing quarter" threshold from 135 to 200 days | `earnings_history._MAX_QUARTER_GAP_DAYS` |
| Change surge from close-to-close to high-to-low default | `IndicatorPanel._add("surge", ...)` change `default: "trend"` → `"high_low"` |

### Things that look like math but aren't

- `ScanParams` defaults are starting values, not assumptions. Changing them only affects new presets / first-launch behavior.
- `RESULT_COLUMNS` formatters control display only — `f"{x:.2f}%"` doesn't change the underlying value.
- The funnel filter lambdas in `_build_filter_stages` are comparison logic, not math. The math is upstream in `indicators.py`. If you change a comparison (e.g. swap `>=` for `>`), update the matching `_flag_min`/`_flag_max` in `_compute_display_only_fails` so red-on-fail mirrors filter behavior.

### Cadence-detection precedent (BUG-9 case study)

`compute_consecutive_beats` uses `period_ending` for cadence detection (not `report_date`). Reasoning embedded in the docstring at `earnings_history.py:777 ff.`:

> A ticker that beats every quarter for 5 quarters but delays Q3's announcement by 6 weeks would have report_date gaps of ~88 / ~88 / 132 / 175 / 88 days. The 175-day report_date gap would falsely truncate the streak under the prior implementation. Under period_ending the gaps are all ~91 days, no false break.

If you decide to revert this for any reason (e.g., you actually WANT late filings to break the streak as an audit-suspicious signal), the change is one line at `earnings_history.py:841`:
```python
peds = pd.to_datetime(df["period_ending"], errors="coerce")  # → df["report_date"]
```
And update the docstring. The test `test_beats_late_announcement_does_not_break_streak` would need to flip its assertion.

---

## The Zacks scraper subsystem

Live at `zacks_scraper.py`. Key facts:

- **TLS impersonation via `curl_cffi`** (chrome131 profile). Imperva's bot detection is a JA3/JA4 fingerprint check at the TLS handshake; plain `requests` is rejected before any HTTP-level evasion can apply. `curl_cffi` emits a TLS Hello byte-for-byte identical to real Chrome.
- **HTTP-only — no browser engine**. Playwright was tried and dropped (see comments at scraper.py:7-22). Every browser engine (headless or headful Chromium / Firefox / patchright) gets caught at the TLS layer.
- **Parses the embedded `document.obj_data = {...}` JS object** rather than scraping the rendered DOM. Faster, more robust to layout changes.
- **Cookie jar**: file-backed at `scanner_data/zacks_cookies.txt`. Stored as a `name=value; name=value; ...` header string (matches the format used to inject into `curl_cffi.Session.cookies`).
- **Failure classification** (see the taxonomy below): drives the auto-pause heuristic. Only confirmed Imperva blocks count toward the consecutive-failure threshold. Since 2026-06, `FAIL_PARSE_ERROR` is live and reserved for **genuinely unparseable pages** — the `obj_data` token is present but neither the strict nor the fallback parser can read it. A readable-but-empty `obj_data = {}` (Zacks has no data for the ticker) still classifies as FAIL_NOT_FOUND.

### Failure taxonomy (v6.3.0)

`FAIL_HTTP_ERROR` used to be one bucket collapsing five unrelated outcomes,
every one of them logged at DEBUG so none reached the GUI. The end-of-run line
then reported the lot as "HTTP / network error(s) (transient)" — an assertion
nobody had measured. On 2026-09-18 that line covered 38 failures out of 111
attempts, and they were mostly 404s: permanent, not transient at all.

| Kind | Raised by | Means |
|------|-----------|-------|
| `FAIL_BLOCKED` | Imperva interstitial markers | Cookie refresh needed; the only kind that counts toward auto-pause |
| `FAIL_NOT_FOUND` | no `obj_data`, or empty EPS+Rev tables | Zacks does not cover it. **Auto-blacklisted** after the run |
| `FAIL_REJECTED_SYMBOL` | `config.url_safe_ticker` refused it | Never reached the network. **Permanent** |
| `FAIL_HTTP_4XX` | status 400–499 except 429 | Gone or forbidden. **Permanent** — will fail identically next run |
| `FAIL_HTTP_429` | status 429 | Rate limited. Raise the per-request delay; do not just retry |
| `FAIL_HTTP_5XX` | status ≥ 500 | Zacks server-side. Retryable |
| `FAIL_NETWORK` | `curl_cffi` `RequestsError` subclass | Timeout / DNS / reset. Genuinely transient |
| `FAIL_OVERSIZED` | body past `ZACKS_MAX_RESPONSE_BYTES` | Almost always a block page, not content |
| `FAIL_PARSE_ERROR` | `obj_data` present but unreadable | Page-format break. Never blacklisted |
| `FAIL_HTTP_ERROR` | anything unclassified | Catch-all, so no path goes unrecorded |

`TRANSIENT_FAIL_KINDS` and `PERMANENT_FAIL_KINDS` group these for the GUI, so
the summary can say which failures are worth retrying instead of calling them
all transient. Each failure also records a **detail** string
(`ZacksSession.last_failure_detail` — `"HTTP 404"`, `"ReadTimeout"`,
`"body 41.2 MB"`) that rides through `failed_cb` to
`Data → Show Last Zacks Failures…`, which now lists the per-ticker detail and
leads each section with a tally of the distinct causes.

> **Fixed in passing:** the network handler read `except
> requests.RequestException`, but this module's `requests` is curl_cffi's
> drop-in, which exports that base class as **`RequestsError`**. Evaluating a
> missing attribute in an `except` clause raises `AttributeError` at the moment
> an error actually occurs, so every genuine network failure escaped
> classification and landed in the fill loop's catch-all `"unknown"` bucket.
> It read as correct because the class is *internally* named
> `RequestException`.

`failed_cb` is now `(symbol, kind, detail)`. Two-argument callbacks still work
— `_as_three_arg_failed_cb` resolves the arity once, by signature, before the
loop starts. Deliberately not try/except around the call: a `TypeError` thrown
from *inside* a three-arg callback would otherwise look like an arity mismatch
and get silently retried with two.

### Drift-tolerant parsing + parse-failure spike alarm (2026-06)

Two resilience layers added so a silent Zacks page-format change can't
quietly blacklist half the universe:

- **Fallback `obj_data` parser** (`_extract_obj_data_fallback`,
  zacks_scraper.py): the strict parser pins the exact
  `document.obj_data = {` form; the fallback tolerates assignment-form
  drift (`window.obj_data`, `var obj_data`, `"obj_data": {…}` inside a
  larger literal, …) by trying every `obj_data`-ish assignment in the
  page. A recovery via the fallback logs a WARNING ("Zacks page format
  drifted") so the strict regex can be updated.
- **Parse-failure spike alarm** (`config.PARSE_SPIKE_MIN_SAMPLE = 25`,
  `config.PARSE_SPIKE_FAIL_PCT = 40.0`): every fill loop — the Zacks loop
  in `earnings_history.py` and the shared `fill_framework.run_fill_loop`
  used by Finviz/Finnhub — tracks parse failures as a fraction of fetch
  attempts. Once at least 25 attempts have been made and ≥40% of them
  are `parse_error`, the run **halts loudly** (log + status), the
  resumable checkpoint is **preserved** (a spike halt is treated like a
  user stop, not natural completion), and **no ticker is blacklisted**
  — a format break is upstream's fault, not the tickers'. Tests:
  [`tests/test_parse_spike.py`](trade_scanner_fh/tests/test_parse_spike.py),
  [`tests/test_zacks_scraper.py`](trade_scanner_fh/tests/test_zacks_scraper.py).

The Finviz client got a matching hardening: a **two-marker
block-vs-empty classification** — a 200 page without `earningsData` is
`FAIL_EMPTY` (uncovered ticker, blacklist-eligible) only when it still
looks like a real finviz quote page; otherwise it's `FAIL_BLOCKED`
(bot-block / challenge page, never blacklisted), and an unparseable
`earningsData` array is `FAIL_PARSE` so it feeds the same spike alarm.

### `ZacksSession` lifecycle

```python
with ZacksSession() as session:
    for sym in tickers:
        rows = session.fetch(sym, years=config.EARNINGS_HISTORY_YEARS)
        if rows is None:
            kind = session.last_failure_kind  # FAIL_* sentinel
        ...
```

The session injects file-backed cookies on enter, can `refresh_cookies()` mid-session (called by the auto-pause flow after the user supplies fresh cookies), and is closed on exit.

### Filling earnings_history

Two modes wrap `_fill_via_zacks` (earnings_history.py):

| Mode | Trigger | Tickers |
|------|---------|---------|
| **Bulk fill** | `Data → Bulk Fill Earnings (Zacks)` menu | Universe ∩ ¬blacklist (~15k, ~6.5h at 1.5s pacing) |
| **Targeted fill** | `Data → Targeted Fill Earnings (Zacks)` menu | `find_gap_tickers` → tickers with no rows yet |

Finnhub side has three additional modes (`finnhub_fill.py`):

| Mode | Trigger | Tickers |
|------|---------|---------|
| **Bulk fill** | `Data → Bulk Fill Earnings (Finnhub)` menu | Universe ∩ ¬blacklist; resumable via `FINNHUB_BULK_CHECKPOINT` |
| **Gap fill** | `Data → Gap Fill Earnings (Finnhub)` menu | `find_finnhub_gap_tickers` → tickers absent from history |
| **Spot fill** | `Data → Spot Fill Earnings (Finnhub)...` menu | One ticker by name |

All modes:

- Share the same flush logic — every N successful pulls writes to `earnings_history.parquet` atomically (replace-by-`(ticker, source)`-PK semantics so re-pulls don't duplicate quarters; canonicalization-safe — uses the row's `ticker` field for the mask, not the pending dict key). The Zacks path keeps its `_flush_pending_to_disk` in `earnings_history.py`; the Finviz and Finnhub loops were unified onto `fill_framework.py` (2026-06) — `run_fill_loop(FillSpec, …)` owns checkpoint resume, periodic flush via `flush_pending_to_disk`, block backoff-rewind, the parse-spike alarm, and finalize. Hooks are resolved through the calling module at call time, so tests that monkeypatch the per-source private names keep working.
- Final finalize (`_finalize_fill` / `fill_framework.finalize_fill`) does one canonical sort + YoY recompute + one `reconcile_earnings_dates` call.
- All writes go through `config.atomic_write_parquet` (tmp file + `os.replace`) — crash-safe.
- Manual Zacks menu runs (`Bulk`/`Targeted Fill Earnings (Zacks)`) are still on demand. The automatic trigger is now the **launch-time concurrent smart refresh** (below) plus the daily Nasdaq calendar sweep.

### Launch-time concurrent smart refresh

> Since 2026-06 the implementation lives in
> [`gui/earnings_coordinator.py`](trade_scanner_fh/gui/earnings_coordinator.py)
> (`EarningsRefreshCoordinator`) — smart-refresh chaining, the daily
> Nasdaq cadence, per-source worker bringup, and the progress panel were
> extracted from MainWindow. Every method named below still exists on
> `MainWindow` as a thin delegate, so historical references remain valid.

After an OHLCV update completes (and only on the real-update path — a
fresh-cache skip never reaches it), `_kick_off_smart_refresh` computes one
shared per-ticker candidate set (`find_smart_refresh_candidates` — tickers
due for a new quarter, minus the OHLCV blacklist + ETF auto-skip; see
[Who gets an earnings update](#who-gets-an-earnings-update)) and
launches the history sources against it concurrently, each on its own
`QThread`. Each source then applies its own per-source skip set; whichever
lands a quarter first wins the `finviz > zacks > finnhub` dedup. A bulk-sized
candidate set (> `ZACKS_SMART_REFRESH_BULK_THRESHOLD`) prompts Run / Skip /
Disable first.

**The automatic cycle is finviz + zacks only.** Finnhub is excluded by
`config.FINNHUB_IN_AUTO_REFRESH = False` — least-effective source, manual-only
via its own Bulk/Gap/Spot actions or `Run Earnings Smart Refresh Now` (which
does start all three).

**The all-blocked trim is scoped to the sources that will actually run
(v6.3.0).** `_trim_all_blocked_candidates` drops candidates every running
source has permanently blacklisted, because a name no source can cover is pure
dead weight: it inflates the flagged count, false-fires the bulk-run warning,
and makes the prompt promise far more work than the workers will queue. It
previously intersected all three blacklists unconditionally — *including
finnhub's, on a cycle that never starts finnhub* — so a ticker finviz and zacks
had both given up on survived the trim whenever finnhub happened not to list
it. Measured on the live store 2026-09-18: **1,090 such tickers**, each one
counted into the announced "N due" and then silently dropped by both workers.
The helper now takes the source set as an argument; the auto path passes
`("finviz", "zacks")` and the manual path all three.

**Daily calendar + same-launch capture (2026-06-06).** The candidate
selector keys off the earnings calendar's `last_earnings`
(`earnings_dates.parquet`), so it can only flag a ticker once the calendar
knows it reported. The Nasdaq calendar sweep is now **daily**
(`config.NASDAQ_REFRESH_DAYS = 1`, a *calendar-day* check in
`_is_nasdaq_refresh_due` — not a rolling 24 h gap, so the first launch of a
new day re-sweeps regardless of clock time) instead of weekly. And
`_on_update_done` now **defers** the smart refresh until that launch's Nasdaq
sweep + reconcile finish (fired from `_on_nasdaq_auto_refresh_done` via the
`_pending_smart_refresh` flag) — so the selector reads a freshly-updated
`last_earnings` and captures a just-reported quarter in the *same* launch
rather than the next one. When no sweep is due, the refresh runs immediately.
(Still gated to the real OHLCV-update path — a fresh-cache / weekend launch
does no earnings work; decoupling that gate is a known follow-up.)

All three workers run in `mode="targeted"` — the smart-refresh mode that
iterates *exactly* the supplied candidate list (no checkpoint resume, no
re-computing gaps). For Finviz/Finnhub this is the same primitive as their
`gap` mode; for Zacks it is `targeted_fill_zacks`.

**Manual trigger.** `Data → Run Earnings Smart Refresh Now`
(`_run_earnings_smart_refresh_now`) fires the identical concurrent process
on demand — useful when the OHLCV freshness gate skipped the update
(cache already current) so the auto path never ran. It reuses the same
candidate selection + bulk-threshold guard, then `_launch_smart_refresh_workers`
(the launch block, factored out so both paths share it). If nothing is
due (everything fresh), it offers a **sample test pass** against the first
25 universe tickers so the concurrent fill + progress panel are still
observable. No-ops with an info dialog if a fill is already running.

> **Fixed 2026-05-31:** `FinvizFillWorker`/`FinnhubFillWorker` previously
> only recognised `{"bulk","gap"}` and crashed instantly with
> `ValueError: unknown …Worker mode: 'targeted'`, so two of the three
> sources died on arrival and only Zacks ran. Both workers now accept
> `"targeted"` (routed to their `gap_fill_*` primitive).

**Progress panel.** Three concurrent workers used to clobber the single
shared status bar, leaving no usable progress surface. A dedicated
earnings-fill panel sits just above the status bar (built in
`_build_earnings_progress_panel`): one colour-coded bar per source
(finviz = blue, zacks = purple, finnhub = green) showing live
`%p% (done/total)`, **hover any bar** for a tooltip with status +
`Progress: d/t` + `Filled / Errors`, and a single **Stop Earnings
Refresh** button below that halts every running fill at once. When all
sources finish the button flips to **Hide** and the panel auto-collapses
after 12 s. The panel is reused for manual single-source fills too; a
fresh batch resets stale "done" bars back to idle. (State-based collapse
logic — not `QThread.isRunning()` — because the workers emit their custom
`finished` signal from inside `run()`, so the just-finished thread still
reports running when collapse is evaluated.)

---

## The Finviz earnings scraper (top-priority source)

Added 2026-05-31 as the highest-priority per-quarter source
(`finviz > zacks > finnhub`). Like Zacks it is an HTTP scrape via
`curl_cffi` Chrome TLS impersonation (no API key), but far simpler — the
data is a clean JSON blob, not HTML tables.

**Endpoint.** `https://finviz.com/quote.ashx?t={SYM}&ty=ea` (equivalent
to the `…/stock?t=SYM&ta=1&p=d&ty=ea` URL finviz links to). The page
(~1.16 MB) embeds a JSON array under the `"earningsData"` key — one
object per fiscal quarter. `finviz_client._extract_earnings_data` locates
the key and parses the array with `json.JSONDecoder().raw_decode` (a real
JSON scanner — robust to brackets/escapes inside string values, unlike
naive bracket-counting).

**Fields used (adjusted / non-GAAP).** Each entry carries *both* bases;
we take the adjusted ones and ignore the GAAP `eps*Reported*` fields:

| finviz field   | maps to            | note |
|----------------|--------------------|------|
| `epsActual`    | `reported_eps`     | adjusted — matches Zacks to the penny on ~98% of quarters |
| `epsEstimate`  | `estimated_eps`    | analyst consensus (adjusted) |
| `salesActual`  | `reported_rev`     | $M, finer precision than Zacks |
| `salesEstimate`| `estimated_rev`    | |
| `fiscalEndDate`| `period_ending`    | normalized to day-1 of the fiscal-quarter-end month |
| `earningsDate` | `report_date` + `report_time` | time → `Close` (hr≥16) / `Open` (hr<12) / `Unknown`; `report_date_proxy=False` |

`surprise_eps`/`surprise_rev` (+ pct) are derived (`actual − estimate`).
Rows without an `epsActual` are forward analyst estimates and are skipped
from the per-quarter history; the `EARNINGS_HISTORY_YEARS` cap (10) is
applied like every other source.

**`next_earnings` contribution (2026-06-06).** A skipped forward row still
carries a real scheduled `earningsDate`. `finviz_fill` captures the nearest
*future* one per ticker (`_next_date_from_entries`) and writes a
`source="finviz"` row (last = NaT, next = date) into `earnings_dates.parquet`;
`earnings_reconcile` then builds finviz's lookup as **history → `last` +
dates → `next`** (finviz is already in `_NEXT_PRIORITY`). So finviz augments
the `next_earnings` chain (`nasdaq > yahoo > finviz > zacks > finnhub`)
*without* putting future NaN-actual rows into the per-quarter history. The
durable flush happens inside `_persist_progress` (before the checkpoint
advances) so a crashed overnight bulk doesn't silently drop captured dates.
*Caveat:* finviz's forward horizon is near-term only, and the page's
top-level `"earningsDate"` field (distinct from the `earningsData` array — it
backs the snapshot "May 27 AMC" cell) is **not** yet read, so a thin ticker
whose `earningsData` has no forward row contributes no finviz next date.

**Fill modes** (`finviz_fill.py`): bulk / gap / spot, mirroring the
Finnhub control surface (checkpoint resume at `FINVIZ_BULK_CHECKPOINT`,
block backoff, `finviz_blacklist.txt` for uncovered tickers). The bulk
is **deliberately slow** — one ~1.16 MB request per ticker at
`FINVIZ_MIN_INTERVAL_SEC=4.0` ± `FINVIZ_JITTER_SEC` (~13 req/min, ~11 h
for a ~10k universe) so it runs safely overnight without tripping
finviz's throttle. ETFs/ADRs and the universe OHLCV blacklist are
pre-skipped via the GUI's `_combined_finviz_skip_set`, so funds never
cost a request.

> Because finviz is top priority, running a finviz fill makes it win all
> overlapping `(ticker, period_ending)` slots; write-time dedup then
> drops the superseded zacks/finnhub rows from disk (originals stay in
> `earnings_raw/`).

---

## Cookie acquisition flow (Firefox)

zacks.com answers with its bot check once the saved cookies have gone stale
(within a day, or about 20 minutes into a bulk fill). A browser passes
that check by loading a page, so new cookies come from Firefox on a profile of
its own (`scanner_data/firefox_zacks_profile/`). Since 9.5.0 the app and a
background refresh share one step, `zacks_browser.renew_cookies()`; before, a
background refresh had none and the app's window was left for you to close.

### When it runs

- A Zacks fill meets 5 blocks in a row (`FAIL_BLOCKED`; nothing else counts),
  and AAPL, asked right after them on the same connection, is refused too
  (v10.0.0: a symbol Zacks doesn't know is answered with the same page, and
  used to count as a block); or its list **ends** in a shorter run of them (9.5.0: with fewer than five
  tickers due, or when the cookies ran out within the last few, those tickers
  used to just fail).
- You pick `Data → Refresh Zacks Cookies (Open Browser)…`.

In the app `ZacksFillWorker` pauses and `FirefoxCookieWaitWorker` gets the
cookies; in a background refresh `zacks_browser.BlockHandler` does, on the
fill's own thread. Either way the fill then retries the whole run of blocked
tickers, so none is lost.

### What it does

1. **Firefox starts out of sight**: its window is put beyond the edge of the
   desktop and the keyboard goes straight back. Not *minimised*: Firefox holds
   back a minimised page and the check then never finishes (measured: nothing
   in 25 seconds, 4–6 seconds once the window was up). It ignores a request to
   start hidden and shows its window up to three times while starting, so
   about a quarter of a second of it can be seen.
2. **The cookies are tried with one real request** (the AAPL page). Only
   cookies that get a page are saved, and Firefox is closed. A complete-looking
   set is not proof: zacks.com hands out a token with a CAPTCHA page too.
3. After 25 seconds without success **the page is loaded once more**: "Pardon
   Our Interruption" has nothing to answer, it asks for a reload.
4. If that didn't help either, **the window comes up** on the pinned monitor.
   Answer what the page asks (or press F5); it closes by itself once the
   cookies work. In the app it waits for you; a background refresh waits 5
   minutes, then stops Zacks, says how many tickers were left, and the other
   sources carry on. A refresh also gives up when new cookies got no ticker
   past the check.

Cookies are read from `cookies.sqlite` with stdlib `sqlite3`
(`mode=ro&immutable=1`, so it works while Firefox holds the file). Firefox now
stores expiries in milliseconds; both units are understood. Only Firefox
processes started on the Zacks profile are ever moved or closed, never your
own Firefox.

### Firefox launch

`launch_firefox_for_zacks_cookies` uses the persistent profile and writes
`user.js` at each launch (`_USER_JS_CONTENT`): no first-run dialogs,
`browser.startup.page=0` and no session restore, so the URL on the command line
is the only page, and no holding back of a covered window. The command line is
`firefox -no-remote -profile <path> -new-window <url>`; without the explicit
`-new-window` some Firefox versions restored old tabs instead.

Since v10.0.0 it loads Zacks' own content and the bot check's only; ads, trackers
and everything else on the page are not requested (`_BROWSER_HOSTS`). One page
load opened hundreds of connections before, and on some networks that cut off
the PC's internet for a minute or two.

### The monitor

`Settings → Set Cookie Browser Monitor to Current Window` pins the window, for
when it has to come up, to the monitor the app is on; background refreshes use
it too. Up to 9.4.1 the pin was saved with its position multiplied by the
display scaling and pointed beside every monitor on a scaled display; such a
pin is recognised, so it needn't be set again.

---

## GUI subsystem

### MainWindow decomposition (2026-06)

`gui/main_window.py` was decomposed to keep it tractable: earnings-refresh
orchestration moved to `gui/earnings_coordinator.py`
(`EarningsRefreshCoordinator` — smart-refresh chaining, Nasdaq cadence,
per-source worker bringup, the 3-bar progress panel), per-source skip-list
plumbing to `gui/blacklists.py` (`BlacklistManager`), the XLSX/CSV export
pipeline + Quick Export to `gui/exports.py` (`ExportsController`), and
manual column order / hidden-set state to `gui/columns.py`
(`ColumnManager`). The scan scheduler is `gui/scheduler.py`
(`ScanScheduler`). **Every historical method name was kept on `MainWindow`
as a thin delegate** (e.g. `MainWindow._quick_export` →
`ExportsController.quick_export`), so existing references — in this README,
in tests, and in muscle memory — still resolve. New logic should go in the
helper module, not back into MainWindow.

### Threading model

| Thread | What runs |
|--------|-----------|
| Main (Qt event loop) | All widgets, model updates, slot handlers, `populate()`; also the `ScanScheduler`'s ~30 s `QTimer` (firing only *triggers* the normal worker path) |
| ScanWorker | `run_scan()` — heavy CPU loop |
| ZacksFillWorker | The 6.5h Zacks fill — uses `_on_imperva_block` callback to coordinate with main thread for cookie refresh |
| FinnhubFillWorker | Finnhub deep-history bulk / gap / spot fills |
| FinvizFillWorker | Finviz bulk / gap / spot fills (top-priority source) |
| UpdateWorker / UniverseWorker / UniverseRefreshWorker / SectorFillWorker / EarningsFillWorker | Background data refreshes |
| PrefetchWorker | Opt-in launch-time OHLCV cache warm (`data_engine.prefetch_ohlcv`); starts only after the startup update finishes or is skipped; stoppable |
| FirefoxCookieWaitWorker | Gets new Zacks cookies (`zacks_browser.renew_cookies`) |
| BridgeWorker | TradeStation watchlist push |

Cross-thread coordination uses Qt signals (queued connections) for one-way flow and `threading.Event` for the auto-pause two-way coordination (worker blocks on Event, main thread sets Event after dialog).

### Session controls (the bar under the Scan button)

Two independent omission toggles, each scoping at a different layer.
Default off on first launch; checkbox state round-trips through saved
presets (v6 preset schema — see [Preset format](#preset-format-v8))
so a user can capture their preferred session-filter posture per
preset. The accumulated `_session_seen` set itself is NOT preset-saved
— only the toggle state; the seen set always starts empty on launch.
The `Reset Session` button clears `_session_seen` and the scan counter.

**`chk_omit_seen`** — "Omit previously scanned tickers"

- *Scope:* across every scan in this launch.
- *State store:* `self._session_seen: set[str]` (main_window.py:141) — union of every period's hits from every scan, updated in `_on_scan_done_impl`.
- *Filter point:* `_run_scan` strips matching tickers from `filtered` BEFORE building `params_list`.

**`chk_omit_intra_run`** — "Omit earlier-period hits (this run)"

- *Scope:* within a single multi-period or sequenced run.
- *State store:* `working_symbols: list[str]` inside `ScanWorker.run()` — lives only for the scan; mutated between iterations of `params_list`.
- *Filter point:* the worker strips the previous period's hit symbols from `working_symbols` BEFORE dispatching the next period's `run_scan`.

**Why two layers.** `chk_omit_seen` is for "I've already triaged those
tickers in a previous scan this session — don't show them again."
`chk_omit_intra_run` is for "if a ticker qualifies on 1D, I don't also
want to see it on 1M / 3M / 6M — give it to the most proximal period
and move on." The two can be active simultaneously; the across-scan
filter runs first (drops universe entries before dispatch), then the
intra-run filter applies between periods inside the worker.

**Ordering dependency.** The intra-run filter only behaves correctly
because the worker iterates `params_list` in the order the GUI built
it. `_run_scan` enforces smallest-timeframe-first for multi-period
selection (sort by `days` ascending; custom range last) and relies on
`chunk_periods()` returning newest-chunk-first for sequenced runs. If
that ordering ever changes, the "first claim wins" semantics flip.

**Logging.** When the intra-run filter is on and stripping has
occurred, the worker emits `"Intra-run filter: scanning N of M
tickers (K hit earlier period(s))"` before each non-first period.
When all symbols have been claimed, the period is skipped with an
empty DataFrame still recorded in `period_results` so the timeframe
dropdown shows it as "0 results" rather than vanishing.

### Latest-trading-day anchoring (2026-06-06)

The scanner shows earnings **as-of** the scan End date (`report_date <=
end_ts`), so an End field left behind the freshest data silently hides
quarters that were reported in between. Two changes keep the End anchored
to real data:

- **Quick-range buttons re-anchor End.** Clicking a timeframe button
  (`1D` / `1W` / `1M` / `3M` / `6M`) now calls `_set_quick_range(days)`,
  which sets **End** to the latest available trading day and **Start** to
  `End − days` — so "1D" means the last trading day, not "today minus the
  stale End field." The latest date comes from `_latest_data_date()`: the
  max bar date over a 30-ticker strided sample of the cached OHLCV (all
  actively-traded names share the trading calendar, so a small sample's
  max is the latest available date), cached and invalidated after every
  OHLCV update (`_on_update_done` clears `_latest_data_date_cache` *first*).
  Falls back to `config.last_market_close()` when no OHLCV is cached yet.
  The launch default for the End picker is also `last_market_close()`
  rather than `QDate.currentDate()`, so a weekend/holiday launch doesn't
  point End at a day with no bar.
- **Stale-End warning at scan launch.** When a scan runs with a manual
  End (not via a quick-range button) that is *behind* `_latest_data_date()`,
  `_run_scan` emits a ⚠ log line — "End date {end} is behind the latest
  available data ({latest}) — scanning AS-OF a past date, so
  recently-reported quarters are excluded. Click a timeframe button to
  jump to the latest." The manual date pickers + Custom Range are
  untouched for deliberate historical scans; the warning just surfaces the
  trap. Covered by `test_end_date_anchor.py`.

### Crash hardening (post-2026-05 audit)

- `ScanWorker.run()` wrapped in try/except — emits `finished` with partial results on crash instead of dying silently.
- `_on_scan_done` slot wrapped — shows "Scan crashed — see log" banner instead of taking down the exe.
- `ResultsTable._populate_row` is per-row try/except — a single bad row leaves an empty cell instead of crashing the whole table.
- `_safe_streak` helper handles NaN/None/non-numeric (Python's `bool(nan) is True` would otherwise turn `int(nan or 0)` into a crash).
- `LogPanel._append` flushes after every write so post-mortem diagnostics actually have data.
- `ResultsTable.populate` chunks via `QApplication.processEvents()` every 200 rows so Windows can't flag the process as "not responding" during a 15k-run render.

### Data menu structure

The Data menu is split into groups by separators. The six earnings /
cross-check / diagnostics groups each open with an inline disabled-action
label row (`— Earnings (Zacks — primary) —`, etc.); the Universe/OHLCV and
Sector-map groups are separator-divided only — they have no label row. The
grouping reflects the five-source architecture plus diagnostics:

```text
(Universe & OHLCV — separator-grouped, no label row)
    Force Universe Refresh
    Force OHLCV Refresh
    Deep OHLCV Refresh...
    Dismiss OHLCV Health Warnings...     (v8.0.1)
    Download Missing Tickers Only
    Stop OHLCV Refresh
    Reset yfinance Session
    Rebuild Tickers...
    Set Finnhub API Key...
    Enable Rate-Limit Backoff            (checkable)
    Backoff Settings...
    Ticker Blacklist...
    Not-Covered Tickers...               (v10.0.1)
    Ticker Greylist...

(Sector map — separator-grouped, no label row)
    Bulk Fill Sector Map
    Targeted Fill Sector Map
    Stop Sector Fill

— Earnings (Zacks — primary) —
    Bulk Fill Earnings (Zacks)
    Gap Fill Earnings (Zacks)
    Spot Fill Earnings (Zacks)...
    Stop Zacks Fill
    Set Zacks Cookies...
    Refresh Zacks Cookies (Open Browser)...
    Show Last Zacks Failures...
    Edit Zacks Skip List...

— Earnings (Finviz — top priority) —
    Bulk Fill Earnings (Finviz)
    Gap Fill Earnings (Finviz)
    Spot Fill Earnings (Finviz)...
    Stop Finviz Fill
    Show Last Finviz Failures...
    Edit Finviz Skip List...

— Earnings (Finnhub — deep history) —
    Bulk Fill Earnings (Finnhub)
    Gap Fill Earnings (Finnhub)
    Spot Fill Earnings (Finnhub)...
    Stop Finnhub Fill
    Show Last Finnhub Failures...
    Edit Finnhub Skip List...

— Earnings dates (Nasdaq + Yahoo) —
    Bulk Fill Earnings Dates (Nasdaq)
    Targeted Fill Earnings Dates (Yahoo)
    Spot Fill Earnings Dates (Yahoo)...
    Stop Earnings-Dates Fill
    Auto-refresh Nasdaq calendar daily   (checkable)
    Run Earnings Smart Refresh Now

— Cross-Check & Reconcile —
    Reconcile earnings_dates.parquet

— Diagnostics —
    Earnings Coverage Report...
    Verify earnings_history Integrity...     (+ Re-fetch these (N)... on missing_quarter)
    Re-check Stale Skips...
    Data Coverage Gaps...
```

### Settings menu structure

```text
Set Cookie Browser Monitor to Current Window
Clear Cookie Browser Monitor
—
Hotkey Settings…
Color Match Tolerance…
—
Set SEC Contact Email…
—
Advanced…
```

- **Set / Clear Cookie Browser Monitor** — pin (or forget) the monitor the
  Firefox cookie-refresh browser opens on. Persisted via `QSettings`.
- **Hotkey Settings…** — per-row HOTKEY ticker-sender config (see
  [Per-row HOTKEY ticker sender](#per-row-hotkey-ticker-sender)).
- **Color Match Tolerance…** — fuzzy-day window (0–7, default ±1) for the
  match-color date pairing.
- **Set SEC Contact Email…** — the contact email SEC EDGAR requires in the
  request User-Agent for the ticker-universe download. Stored in
  `scanner_data/sec_contact.txt` (or via the `SEC_CONTACT_EMAIL` env var);
  until set, the SEC universe source is skipped.
- **Advanced…** — user-configurable tunables persisted to the gitignored
  `scanner_data/user_config.json`: `OHLCV_HISTORY_YEARS` (1–25, default 5),
  `EARNINGS_HISTORY_YEARS` (1–25, default 10), the
  `REFERENCE_TICKERS` benchmark list, the launch-time OHLCV prefetch
  toggle (`PREFETCH_OHLCV_AT_LAUNCH`, default off), and the per-type
  series bridging allowances `SERIES_MAX_BRIDGED_BEATS` / `_GROWTH` /
  `_ACCEL` (0–4; defaults 0 / 1 / 1 — see
  [Missing-quarter bridging](#missing-quarter-bridging)). Bridging applies
  to the next scan; no restart. `config.load_user_config()`
  applies valid overrides at module import (the bottom of `config.py`);
  the dialog's OK applies them to the live config module immediately — no
  restart. Values are clamped to their ranges, and a corrupt / non-object
  `user_config.json` degrades to defaults instead of crashing
  (`tests/test_user_config.py`).

### Scans menu structure (F3, 2026-06)

```text
Quick Export
Schedule…
Lookup…            (v8.0.1)
```

- **Quick Export** — one-click timestamped XLSX snapshot to
  `scanner_data/exports/` (see [Quick Export + scan scheduler](#quick-export--scan-scheduler-f3)).
- **Schedule…** — manage scheduled scans (same section).
- **Lookup…** — run the current filters over a typed list of tickers (see
  [Lookup mode](#lookup-mode-v801)).

Each fill writes to its dedicated parquet (`earnings_history` for Finviz/Zacks/Finnhub; `earnings_dates` for Nasdaq/Yahoo) and triggers an auto-reconcile against affected tickers. Internal identifiers, slot method names (e.g. `_on_zacks_fill_done`, `_on_finnhub_fill_done`), and parquet `source` column values use bare source names (`"finviz"`, `"zacks"`, `"finnhub"`, `"nasdaq"`, `"yahoo"`).

### Hide rows (v8.0.0 — replaced delete)

Rows are **hidden**, never deleted. Hide the selected rows with:

- the **`Delete`** key (or Backspace), or
- **right-click → "Hide row(s)"** on the results table.

A hidden row is keyed by **ticker** and leaves every view at once: the table,
**every timeframe period**, Excel / CSV / Quick Export, and Send to
Watchlist. Nothing is removed from `_period_results` — the scan data stays
intact, which is also why a hidden ticker still counts in the watchlist diff
(it is hidden, not absent). Hiding is applied in `MainWindow._apply_view_filters`,
the single path every render and export already takes.

Hidden rows **persist across new scans** and are **saved with the preset**
(`row_hidden`). Because a hide can outlive the scan it was made in, three
things keep it visible:

- the ribbon button **"Hidden: N rows · M cols ▾"** (next to Color Rules…),
  whose menu offers every unhide action;
- the timeframe dropdown labels (`1D — 309 results (2 hidden)`);
- a log line after each scan naming any hidden tickers present in its results.

**Unhide** from the body right-click menu: **Unhide rows ▸** (a submenu of
hidden tickers — ones not in the current period, or removed by a view filter,
are labelled as such) or **Unhide all rows**. The ribbon menu offers the same,
and is the unhide path that still works when the HOTKEY sender's right-click
cue has taken over the table's own menu.

**Undo:** **Ctrl+Z** (table focused) or **Undo hide** unhides the most recent
*batch*. It is multi-level (newest first, 50 deep) and skips a batch you have
already unhidden by hand. Hiding columns (right-click or the Columns dialog)
records batches on the same stack.

**Presets always match the incoming preset** (v8.0.0 rule): loading a preset
REPLACES the hidden rows, hidden columns, Hide Q Columns types and Hide FV
Columns categories with the preset's own — a key the preset lacks means
*nothing hidden*. The undo stack goes with the outgoing preset.

Implementation: `gui/hiding.py` (`HideManager`; state stays on the window as
`_hidden_row_symbols`, `_deleted_column_keys`, `_hide_undo_stack`). Signals:
`ResultsTable.rows_hide_requested` / `rows_unhide_requested` /
`rows_unhide_all_requested` / `hide_undo_requested`.

### Watchlist diffing (Chg column + per-period log lines)

On every scan completion, `MainWindow._apply_watchlist_diff` (backed by the GUI-free `scan_history.py`) compares each period's ticker set with the previous run of the same **(preset name or `adhoc`, period)** key, persisted in `scanner_data/scan_history.json` (atomic writes via `config.atomic_write_text`; corrupt/missing file = "no prior run"). Effects:

- **"Chg" column** in the results table — `NEW` for tickers absent from the prior run of the same key, blank otherwise (blank everywhere on a key's first-ever run).
- **One log-panel line per period** — `vs last <preset>/<period> run: N new, M dropped (DROPPED: ...)`, listing up to 20 dropped symbols (`+k more` beyond that); first run logs `no prior run`.

Only the latest prior set per key is stored (single-level diff), plus a bounded rolling summary list (timestamp, preset, period, count — last 200) for the future scheduler to extend. A diff/persist failure never blocks scan completion (whole step wrapped in try/except).

### Quick Export + scan scheduler (F3)

**Quick Export** (menu **Scans → Quick Export**, also fired automatically after every scheduled scan): writes the current results — ALL periods, current visible columns (the table's active layout in the user's drag order, view filters applied) — straight to `scanner_data/exports/scan_<presetOrAdhoc>_<YYYYMMDD-HHMMSS>.xlsx` via the same multi-sheet XLSX pipeline as the Excel dialog, with defaults (no News columns, no colors) and **no dialog**. The full path lands in the log panel. The exports dir is created lazily; implementation in `ExportsController.quick_export` (gui/exports.py).

**Scan scheduler** (`gui/scheduler.py`, managed via **Scans → Schedule…**): entries `{label, preset_name, time "HH:MM" local, days (weekday list, 0=Mon), enabled}` persist atomically to `scanner_data/schedules.json` (corrupt file degrades to "no schedules"). A ~30s `QTimer` owned by `ScanScheduler` (a QObject on MainWindow) fires due entries — each **at most once per day** (last-fired date recorded per entry; an app launched after the configured time still fires that day's entry). Firing loads the named preset through the existing preset-load path and triggers the existing scan path, so the F2 watchlist diff + `scan_history.json` rolling summary extend automatically. On completion the scheduler auto Quick-Exports the results and shows a Windows toast via a lazily-created `QSystemTrayIcon.showMessage` ("Scheduled scan '<label>': N results, M new" — counts from the primary period). Firing is skipped with a log line when a scan is already running (entry retries on a later tick, NOT consumed) or the preset no longer exists (consumed for the day). The Schedule… dialog is a table of entries with Add/Edit/Remove and an in-place Enabled checkbox; every mutation persists immediately.

### Cut + Paste rows (manual reorder)

Reorder rows manually via right-click:

1. Select one or more rows (multi-select with shift/ctrl-click).
2. Right-click → **"Cut N selected rows"** stashes the symbols on a single-shot clipboard. Display is unchanged — the rows stay where they are until paste.
3. Right-click on a different row → **"Paste N rows after '<target>'"** moves the cut block to immediately after the target row.

The paste signal (`ResultsTable.rows_paste_requested(cut_symbols, target_symbol)`) is handled by `MainWindow._on_rows_paste_requested`, which mutates `_period_results[active_period]` and re-renders. The reorder persists across view-filter toggles, sort changes, and tab switches.

Clipboard is cleared on paste, on a row hide (a cut ticker may now be hidden), and on the next scan. Pasting onto a row that's part of the cut set is rejected (would orphan the target).

### Hide columns (v8.0.0 — replaced delete)

Right-click any column header → **"Hide N columns"**. Multi-column: ctrl/
shift-click several headers first. A hidden column is removed from the table's
column **layout** (`ResultsTable.set_hidden_column_keys` →
`_build_dynamic_columns(hidden_keys=)`), never from the data — the same
mechanism as Hide Q Columns. Before v8.0.0 "Delete column" dropped the column
from the frame instead, and because the per-quarter blocks are laid out by
quarter index, a deleted `Q-2 Date` came straight back as an empty column.

- **Only the Ticker column cannot be hidden** (`_UNHIDEABLE_KEYS`). Close, %
  Gain and Gain Start became hideable in v8.0.0.
- **Hide Q Columns / Hide FV Columns trump the right-click.** A column one of
  those dropdowns suppresses is listed in the header's **Unhide columns ▸**
  submenu disabled, with the dropdown named, and **Unhide all columns** leaves
  it hidden.
- A hidden column the current scan does not produce is listed as
  "(not in this scan)" and can still be cleared.
- The **Columns ▾** dialog shows hidden columns unticked (before v8.0.0 they
  dropped out of its list and only Reset to Default could bring them back).
- Hidden columns keep their slot in the saved order through a header drag, so
  an unhidden column returns where it was.
- Excel export writes exactly what is on screen; hidden columns are re-offered
  **unticked** in the export dialog.
- Hidden columns persist across scans and are saved with the preset
  (`column_hidden`). **Reset to Default** (header or Columns dialog) clears
  order and column hides; it never touches row hides.

Because the data survives, a colour rule can still read a hidden column —
"compute it (Display Only), hide it, colour by it" is a supported workflow.

### Earnings date columns and hover tooltips (v8.0.2)

Every earnings filter now produces a date column. Only the **Consecutive EPS
/ Rev Beats** rows show theirs by default (the Q-X Date columns); every other
one is **hidden by default** and has its own tick in **Hide Q Columns ▾**:

| Filter | Date column(s) | Hide Q Columns tick |
|---|---|---|
| Consecutive EPS / Rev Beats | Q-X Date (EPS / Rev), visible | Q-X Date (EPS / Rev) |
| Consecutive YoY EPS / Rev Growth | Start + End — report dates of the run's first and last quarter | Consec YoY EPS / Rev Growth Dates |
| Accelerating Quarters ×4 | Start + End, as above | Accel … Dates |
| Current EPS / Rev / Surprise / YoY rows | Last Report Date (produced even beside Q-X blocks now) | Last Report Date |

Unticking a Dates entry shows those columns until it is ticked again; the
choice is saved with presets (`shown_default_earnings_col_types`), and a
preset without that key — any saved before v8.0.2 — hides them all. A
filter's **(all cols)** tick also covers its Start / End, so hiding the filter
hides its dates even when its Dates tick is clear. **Show All** shows the dates
too. Hidden date columns are offered unticked in the Excel export dialog, and
Start / End take part in the earnings date-match colouring like Last Report
Date.

**Q-1 Dates Only** (v8.2.0), the button beside Show All, hides every Q-X Date
column except Q-1's, EPS and Rev, in one click; a second click brings them
back. It is a hide type of its own, **Q-X Dates except Q-1**, listed first in
Hide Q Columns ▾ — a rule rather than a list of columns, so it covers however
many quarters a later scan draws. The button and the tick are the same state,
it is saved with presets (`hidden_earnings_col_types`), and Show All clears
it. The type id is `older_q_dates`, deliberately not `q_…`: the colour-rule
editor turns every `q_` type into a `q{k}_…` column template.

**Hovering an earnings cell** names the quarter it belongs to:

- a Q-X cell — `Q-3 · reported 2026-02-10 · fiscal quarter 2025-12`;
- a Current cell or Last Report Date — the most recent quarter, same form;
- any cell of a series filter (count, Span, V, Avg, Max, Start, End) — the run:
  `Run · reported 2025-05-06 → 2026-05-05 · fiscal quarters 2025-03 → 2026-03`;
- Days Since / Until ER — the report date.

A **V** cell (v8.2.0) first says what its two numbers are — e.g. `Revenue
surprise % in the run's first (oldest) → last (newest) quarter` — then the run
line. The six V column **headers** carry a longer explanation: the metric, the
rule the run follows (accelerating: each step at least Step pp, first quarter
at least Start %; growth: every quarter at least Growth %, no acceleration
needed), and that the run is the one the Series setting picked, so it may not
end on the latest quarter. `header_tooltip` / `HEADER_TOOLTIPS` in
`gui/widgets.py`; `ResultsTable._apply_header_tooltips` sets or clears every
header's tip on each layout, because `setHorizontalHeaderLabels` reuses the
header items and a tip left on index i would follow the next column there.

The text is built only when you hover (from the frame on screen), so a large
render pays nothing for it. The fiscal quarter is there because report order
and fiscal order disagree for late filers.

### Quarter view (v8.1.0)

**Double-click a ticker** in the results table to open its Quarter view: the
quarters as **columns** and the per-quarter metrics as **rows** — the Q-X
block values, laid out to read across time.

- **Columns** are every quarter the scan produced for that ticker, whatever is
  hidden in the table. Each header shows the quarter, its report date and its
  fiscal quarter (`Q-3 / 2026-02-10 / FQ 2025-12`), so the Q-X Date columns are
  not repeated as rows.
- **Rows** are Reported / Surp $ / Surp % / YoY for EPS, then Rev, as the scan
  has them. A metric is left out when its Hide Q Columns type is ticked, or
  when every one of its quarters is hidden individually.
- A **✓ row** for each active Consecutive Beats, YoY Growth or Accelerating
  filter marks the quarters its run counted.
- **Colours are the table's own**, cell for cell; a cell hidden in the table
  was never coloured there and shows uncoloured (the view says so). Cells
  carry the same hover tooltip as the table.
- A scan without Q-X blocks shows Q-1 from the Current rows, or explains how to
  get quarters (turn on a Consecutive Beats or YoY Growth filter —
  display-only is enough).
- **Copy** puts the grid on the clipboard as tab-separated text (pastes into
  Excel); **Export to Excel…** writes one sheet in the same layout with real
  numbers and dates in the table's number formats, colours included unless
  *Include colours* is unticked. Default name
  `TICKER_quarters_PERIOD_DATE.xlsx`.

Each double-click opens its own window, so several tickers can sit side by
side. A view is a **snapshot** of that row in the period on screen: a later
scan, hide or colour change does not alter an open view. Only a plain left
double-click opens one — Shift / Ctrl / right / middle double-clicks keep
their usual meaning, so the TradeStation hotkey's mouse cues never also open a
window — and nothing opens while the table is still filling.

### Cut + Paste columns (manual reorder)

Symmetric with row cut/paste — reorder columns via the header right-click menu:

1. Multi-select column headers via shift/ctrl-click (selected headers highlight).
2. Right-click → **"Cut N columns"** stashes the selection on a single-shot clipboard.
3. Right-click on a different column header → **"Paste N columns after this"** moves the cut block immediately after the targeted column.

Implementation lives entirely in `ReorderableHeader` — no MainWindow round-trip needed since column order is owned by the Qt header. The paste handler computes the destination visual index by counting cut columns sitting to the LEFT of the target (so they don't double-shift) and calls `_move_block_to_visual`. Emits `order_changed` so any saved column order persists across timeframe switches.

Clipboard is single-shot — cleared on paste, on column delete, and on every fresh `populate()` (column set may have changed).

### Excel export with bundled per-quarter columns

The export dialog (`ExcelExportDialog`) bundles all per-quarter beats columns into two single toggles — **"Consecutive EPS Beats per-quarter columns"** and **"Consecutive Rev Beats per-quarter columns"** — so the user gets one checkbox per side instead of N×5 individual checkboxes for deep streaks. The bundle covers every q-i suffix:

- `q{k}_report_date_{eps,rev}` — the per-block date column
- `q{k}_reported_{eps,rev}` — the actual reported value
- `q{k}_surprise_{eps,rev}_dollar` — surprise in dollars
- `q{k}_surprise_{eps,rev}_pct` — surprise as percent
- `q{k}_yoy_{eps,rev}_pct` — YoY % growth (added 2026-05)

`MainWindow._build_export_df` iterates the LIVE active column layout (RESULT_COLUMNS plus dynamic q-i blocks), so checking the bundle actually flows the q-i values through to XLSX/CSV — fix for the long-standing limitation where bundle-checked q-i columns were silently dropped at export time.

The dialog opens with **every column pre-checked**; the user uses **Select All** / **Select None** plus individual toggles to refine. The earlier "Auto (data only)" button — which pre-checked only columns with non-null values in the active period — was dropped 2026-05 because dynamic q-i columns kept slipping past it and the Select-All / bundle pair already covers the same intent in one click.

### Interleave Quarters (view-only)

Checkbox `Interleave Q EPS+Rev` next to the Color Match Only toggle. When **both** Consec EPS Beats and Consec Rev Beats produce per-quarter blocks, this toggle alternates the layout so all data for one quarter sits adjacent:

```text
Default:     | EPS Beats | Q-1 EPS | Q-2 EPS | … | Rev Beats | Q-1 Rev | Q-2 Rev | …
Interleaved: | EPS Beats | Rev Beats | Q-1 EPS | Q-1 Rev | Q-2 EPS | Q-2 Rev | …
```

No-op when only one side has beats data — guarantees zero behavior change for users who run EPS-only or Rev-only scans. Asymmetric `n_eps != n_rev` (per-side quarter caps before v8.0.2, which made the block count shared) is handled by emitting whichever side still has data at each quarter index.

Persisted in QSettings + presets under `view_interleave_quarters`. Implementation: `_build_dynamic_columns(df, interleave_quarters=True)` builds the alternating layout; `ResultsTable.set_interleave_quarters(bool)` flips the flag and invalidates the column-width cache; `MainWindow._on_interleave_quarters_toggled` clears any saved column order (a prior manual reorder would otherwise be re-applied AFTER populate and undo the new q-i layout) and re-renders the active period. Regression covered by `test_interleave_toggle_overrides_saved_column_order`.

### Columns dropdown (manual layout + visibility manager)

Toolbar button **`Columns ▾`** (right of IPO Mode Max Days) opens a non-modal popup (`ColumnsManagerDialog`) that lists the currently-active output columns:

- **Top → bottom in the list = leftmost → rightmost in the table.**
- Drag any row (multi-select via Ctrl/Shift) to reorder; the popup pushes changes through to `_results_column_order` in real time so the table re-renders without an Apply step.
- Each row has a checkbox: unchecked = hidden (mirrors `_deleted_column_keys`, the same hidden-set the header right-click → "Delete column" action populates).
- Always-visible core columns (`symbol`, `close`, `pct_gain`, `gain_start_date`) render greyed-out and the checkbox is locked on; the popup also has a runtime guard that snaps them back to checked if a stray Qt event flips them.
- **Reset to Default** button (also available via the table-header right-click "Reset to Default") clears both the manual order AND the hidden set so the next render uses the canonical layout that the current scan settings would produce.

#### Reconcile rules across scans

When a scan completes (`_reconcile_column_order_for_scan`), the column order is updated as follows (v8.0.2):

- **The layout new columns join** is the saved order, or — when nothing is saved (never reordered, after Reset, after an interleave flip) — the layout the table was showing for the previous results. With neither (the first scan, or the first after loading a preset) the canonical order stands. The result is always stored, so the next scan has a layout to add to.
- **New filter/display variable adds an output column** → the new key(s) go to the **right** of everything already shown, in canonical order among themselves — even when the filter's panel row sits further up. (Before v8.0.2 they were prepended to the front of a saved order, and with no saved order they landed at their canonical slot.)
- **More Q-X blocks on a side already shown** (a cap raised from 4 to 8) → they extend that side's run, Q-5 straight after Q-4, rather than going to the right edge. A side shown for the first time counts as new.
- **Filter/display variable removed** → its key is dropped from the order; the rest of the layout survives intact.
- **A scan with no results** leaves the order alone (it used to reduce a saved order to the always-visible columns).
- **Hidden set (`_deleted_column_keys`)** carries across scans without modification — users don't have to re-hide noisy columns each run. Reset clears it.

Toolbar input changes that only affect ticker-input shape (timeframe, sequence range, earnings-dates / earnings-data filter, include ETFs / ADRs, IPO mode, etc.) do **not** trigger column changes — they don't add or remove columns from the output, so the saved order passes through unchanged.

#### Preset persistence

Presets save the manual layout under two new v5 keys:

- `column_order`: list of keys in user-preferred sequence (`_results_column_order`).
- `column_hidden`: list of hidden keys (`_deleted_column_keys`).

**Loading a v5 preset wipes the current results window** so the dropdown reflects only the preset's saved column intent (the prior scan's output isn't relevant once the user switches presets, and leaving stale rows on screen risks confusion when the preset's column set differs from what's displayed). The next scan honors the preset's order. Pre-v5 presets that lack the column metadata leave the existing layout alone (legacy v4 behavior preserved).

#### Excel export now respects manual reorder

`_build_export_df` was previously iterating `active_columns` (canonical filtered order) and only checking key membership in the dialog's selection — meaning the user's drag order lived only on screen, not in the saved workbook. Fixed 2026-05: the function now iterates `keys` directly (which carries the visual order from the dialog, populated via `_ordered_active_columns_for_export()`), looking up `(header, fmt_func)` per key from the live layout. Regression covered by `test_excel_export_honors_manual_column_drag_order`.

### Excel export with cell coloration

The export dialog (`ExcelExportDialog`) carries an **"Include cell colors (.xlsx only)"** checkbox alongside the format combo. Behavior:

- **XLSX selected**: checkbox enabled, default checked. When checked, the writer mirrors the on-screen text colors (match-color palette + streak green + display-only fail red) into per-cell font colors via openpyxl. Colors apply only to the active period's sheet (the live table model only holds one period at a time).
- **CSV selected**: checkbox greyed out (CSV has no cell-color concept). `wants_colors()` returns False unconditionally.

Implementation: `MainWindow._apply_xlsx_cell_colors(ws, keys, wants_news)` walks `ResultsTable.model_src` row-by-row, reads each cell's `foreground().color()`, and applies a matching `openpyxl.styles.Font(color=hex)` to the corresponding workbook cell. A safelist (`_is_export_color`) ensures only the curated palette / streak-green / fail-red RGB tuples actually get exported — implicit-default foregrounds are skipped.

### Per-row HOTKEY ticker sender

Independent of the bulk **Send to Watchlist** flow (which pushes the entire results list at once via `tradestation.py` + `BridgeWorker`). HOTKEY mode lets the user fire ONE ticker at a time — picking a row by mouse cue — into any external app's input field via pyautogui.

**Components:**

- `hotkey.py` — Qt-free, headless-testable: `HotkeyConfig` dataclass + `send_ticker(ticker, cfg)` (click → wait → typewrite → end-key). Mirrors `tradestation.py`'s pattern of saving / restoring `pyautogui.FAILSAFE` and `PAUSE` around each invocation. The ticker is typed **lowercase** — see the safety note below.
- `gui/hotkey_dialog.py` — `HotkeySettingsDialog` (modal editor) with an inline position-capture countdown (live cursor-coordinate readout + a `CAPTURE_SECONDS`-long timer, snapshotting `QCursor.pos()` when it elapses). `PositionCaptureCountdown` is a standalone countdown dialog kept for the same purpose; `PositionCaptureOverlay` survives only as a backwards-compat alias — the earlier transparent-fullscreen click-overlay was dropped as unreliable on multi-monitor setups.
- `gui/main_window.py` — bottom-button-bar `btn_hotkey` (right of the Excel button), Settings menu entry, `_load_hotkey_pref` / `_save_hotkey_pref` (QSettings), `_toggle_hotkey`, `_open_hotkey_settings`, and the `eventFilter` that intercepts the cue on the results-table viewport.

**HOTKEY button styling:**

| State | Background | Text color | Notes |
|------:|:-----------|:-----------|:------|
| Off (default) | `#555` grey | `#ddd` | Same neutral pill as other "secondary" buttons |
| On | `#ff1493` hot pink | `#c000ff` bright purple, **bold** | Unmistakable visual hazard signal |

**Settings menu entry — `Settings → Hotkey Settings…`** opens a modal with:

| Control | Range / options | Default |
|---------|-----------------|---------|
| Click position (Set Click Position…) | Any global screen coord | `(not set)` |
| Send cue | Right-click, Shift+Left, Ctrl+Left, Middle, Enter key (selected row) | Right-click |
| Delay click → type | 0 – 5000 ms | 200 ms |
| End sequence | None, Enter, Tab, Ctrl/Shift/Alt+Enter | Enter |
| Return click position (Set Return Click… / Clear) | Any global screen coord, optional | `(not set)` |
| Delay end-key → return click | 0 – 5000 ms | 200 ms |
| Reset to Defaults | Clears positions + restores defaults | — |

**Click position capture:** the dialog runs an inline countdown — it shows a live readout of the current cursor coordinates plus a 5-second timer (`CAPTURE_SECONDS`), then snapshots `QCursor.pos()` as the target `(x, y)` when the timer elapses. The coords are global screen coords (multi-monitor safe). Cancel / Esc aborts. (The earlier click-intercepting transparent overlay was replaced because it misbehaved across monitors.)

**Cue interception:** `MainWindow.eventFilter` is installed on `results_table.viewport()`. When `_hotkey_enabled` is True AND the QMouseEvent matches `_hotkey_cfg.cue` (button + modifiers), the filter resolves the row under the cursor via `view.indexAt(event.position().toPoint())`, selects it for visual feedback, dispatches `send_ticker` on a daemon `threading.Thread` so the GUI stays responsive, and returns True to swallow the event (suppresses the table's normal context menu / drag-select side effects). When the toggle is off, the filter passes through and the cue (e.g. right-click) does its normal table thing.

**Safety — lowercase typing (v5.2.0):** `send_ticker` (and the bulk `tradestation.py` bridge) type the symbol in **lowercase**. `pyautogui.typewrite` produces capital letters by *holding Shift around each letter*, and `Shift`+letter collides with platform order-entry hotkeys — notably **TradeStation's chart Trade Bar**, where each capital of an UPPERCASE ticker fired a separate order hotkey (staging/submitting orders and splitting the symbol across the order bar and the command line). Lowercase letters carry no modifier, so they can't trigger a modifier+key hotkey; symbol entry is case-insensitive (`sdot` → SDOT) so search/load still works. A module-level `HOTKEY_FOCUS_DIAGNOSTICS` flag (default off) can re-enable per-send foreground/focused-window logging via `GetGUIThreadInfo` for future input-routing triage.

**Return click (optional):** when `return_click_x/y` are set, an extra click fires AFTER the end-sequence keystroke. Use case — pair with the `Enter key (selected row)` cue so the full loop is keyboard-only: arrow keys move through the table, Enter fires the send (primary click → type → end-key → return click brings focus back to the scanner), arrow keys move again. The wait between the end-key and the return click is its **own** `return_delay_ms` knob (the *Delay end-key → return click* spinbox, default 200 ms) — independent of the click → type `delay_ms` — so the target app's submit-processing time can be tuned separately from its focus-acquisition time. (Pre-v5.3.0 configs that predate this field inherit their saved `delay_ms` on load, preserving prior behavior.) Toggle off via the `Clear` button next to the position label.

**Persistence:** the config fields (`click_x`, `click_y`, `delay_ms`, `cue`, `end_sequence`, `return_click_x`, `return_click_y`, `return_delay_ms`) persist via `QSettings("trade_scanner_fh", "Trade_Scanner_FH")` under the `hotkey/` group. A missing `return_delay_ms` key (config saved before v5.3.0) defaults to the saved `delay_ms` so the older "shared delay" behavior is preserved verbatim. The on/off toggle does **NOT** persist — defaults to off on each launch so a stale screen position can't fire surprise input.

**Edge cases:**

- Clicking HOTKEY when no position is set → prompt "Open Hotkey Settings?" → if user saves a position, auto-flip ON.
- Cue fires on empty area (no row at cursor) → log "Hotkey: no row under cursor — click on a results row." and no-op.
- `_open_hotkey_settings` after the user clears the position via Reset → if HOTKEY was on, force it off so the cue doesn't silently no-op.
- Send sequence runs on a daemon thread so a slow target app (or a 5s delay) doesn't freeze the scanner UI.

Tested in `tests/test_hotkey.py` (38 tests): config defaults, normalization clamping (including the independent `return_delay_ms` bounds), option enumeration completeness, send guards (no position / empty ticker), full sequence per `end_sequence` variant, the return click firing with its own post-end-key delay, pyautogui FAILSAFE/PAUSE restoration on success and on exception, no-clobber-at-import (mirrors the `tradestation.py` invariant). The dialog's spinbox round-trip + reset are covered in `tests/test_hotkey_gui.py`.

### "Send All Misses to Zacks Skip List" button

`Data → Show Last Zacks Failures...` opens a per-kind breakdown of the most recent Zacks fill's failures (Imperva blocks, not-found, HTTP errors, parse errors). The dialog has three buttons:

- **Copy All to Clipboard** — copies the full per-kind text dump.
- **Send All Misses to Zacks Skip List** — bulk-adds every ticker in the breakdown (across ALL kinds) to `scanner_data/zacks_blacklist.txt`. Implementation in `MainWindow._send_zacks_misses_to_skip_list`:
  - Normalizes each ticker via `_normalize_ticker` (Unicode dash variants → ASCII hyphen).
  - Dedupes within the batch + against the in-memory `_zacks_blacklist` set.
  - Atomic write via `config.atomic_write_text` — one ticker per line, sorted.
  - Reports counts to the user: `N new added, M already on list, K total unique`.
  - Idempotent — re-clicks after a successful save are no-ops.
  - On write failure, rolls back the in-memory mutations so a retry sees the same state.

Note that `FAIL_NOT_FOUND` tickers are ALREADY auto-added to the skip list by `_on_zacks_failures` after every fill — the manual button is for the OTHER kinds (blocked / http_error / parse_error) when those tickers are consistently noisy and the user wants to drop them from future fills entirely.

Tested in `tests/test_audit_gui_fixes.py`: `test_send_misses_to_skip_list_*` (6 tests covering dedup, normalization, idempotence, empty/blank handling, and rollback on save failure).

### Preset format (v8)

JSON files at `scanner_data/presets/{name}.json`. `PRESET_SCHEMA_VERSION = 8` (in `panel_state.py` since v9.0.0). v8 fields:

```json
{
  "_preset_version": 8,
  "indicators": { "<row_key>": {"enabled": bool, "display_only": bool, ...params}, ... },
  "start_date": "YYYY-MM-DD",
  "end_date": "YYYY-MM-DD",
  "include_etf": bool,
  "include_adr": bool,
  "ipo_mode": bool,
  "ipo_max_days": int,
  "timeframe_days": [int, ...],
  "custom_range": bool,
  "sequenced_run": bool,
  "sequenced_cfg": {"start": "YYYY-MM-DD", "end": "YYYY-MM-DD", "n": int, "unit": str} | null,
  "earnings_dates_only": bool,
  "earnings_data_only": bool,
  "view_earnings_dates_only": bool,
  "view_earnings_data_only": bool,
  "view_color_match_only": bool,
  "view_interleave_quarters": bool,
  "column_order": [str, ...],
  "column_hidden": [str, ...],
  "row_hidden": [str, ...],
  "hidden_earnings_col_types": [str, ...],
  "shown_default_earnings_col_types": [str, ...],
  "hidden_fv_col_types": [str, ...],
  "color_rules": {"version": 1, "rules": [ ... ]},
  "omit_previously_scanned": bool,
  "omit_earlier_period_hits": bool,
  "refresh_revisions_passers": bool,
  "score_config": {"enabled": bool, "method": "rank_avg" | "z_sum", "winsor": float,
                   "min_factors": int | null, "keep_top_n": int,
                   "factors": [{"column": str, "direction": "higher" | "lower",
                                "weight": float, "enabled": bool}, ...]}
}
```

**v8 changes (v9.0.0, replaced v7):**

- **Added** `score_config` (the composite score) and `refresh_revisions_passers`
  (the session bar's *Refresh revisions for passers*). A preset without
  `score_config` loads with scoring off; without `refresh_revisions_passers`,
  that box is off.
- Every v9 filter family is a new key inside `indicators`. An older preset
  does not mention them, so it loads them off.
- The Sector and Industry rows save their names as JSON lists (`sectors`,
  `industries`). Sector / industry overrides are global and never saved in a
  preset.
- v8.2.0 opens a v8 preset with a log note that some fields may be ignored.

**v7 changes (v8.0.0, replaced v6):**

- **Added** `row_hidden`, `hidden_fv_col_types` and `color_rules`.
- **Loading replaces every hide set** with the preset's — a missing key means
  nothing hidden (before, a missing key kept the session's choice).
- **Indicator rows the preset does not mention are reset to their defaults**
  instead of keeping the session's state. Every preset written before v7.0.0
  omits the Beta / volatility / z-score / finviz rows, so a filter switched on
  for one scan used to ride along into the next preset's scan.
- **So are settings a mentioned row predates** (round 2): Series / Backward
  Only (v6.3.0), Period Avg / Max (v6.4.0), Beta's Returns (v8.0.0), and
  `display_only` in the oldest files. The EPS YoY preset has no Period Avg
  settings, so a Period Avg filter switched on beforehand rode into its scan.
- The finviz rows' spinbox ranges changed (per field, data-profiled). A pre-v7
  preset's bound that sat AT an old limit — "no limit on this side" — is
  mapped to the new limit on load (`finviz_snapshot.migrate_v7_bounds`), so an
  open bound stays open instead of becoming a real filter.

**v6 changes (replaced v5):**

- **Added** `omit_previously_scanned` and `omit_earlier_period_hits` — the two session-bar omission toggles (`chk_omit_seen` and `chk_omit_intra_run`; see [Session controls](#session-controls-the-bar-under-the-scan-button)). Previously these defaulted off on every launch regardless of preset; now they round-trip per preset. The accumulated `_session_seen` set itself is NOT saved — only the checkbox state; the seen set always starts empty on launch. Pre-v6 presets missing these keys load as `False` (matches prior default-off behavior).

**v5 changes (replaced v4):**

- **Added** `column_order` and `column_hidden` — the manual column layout + hidden-column set from the Columns dropdown (see [Columns dropdown](#columns-dropdown-manual-layout--visibility-manager)). Loading a v5 preset wipes the current results window so the dropdown reflects the preset's saved column intent. Pre-v5 presets lacking these keys leave the existing layout alone.
- **Added** `view_interleave_quarters` — the Interleave Q EPS+Rev view toggle.

**v4 changes (replaced v3):**

- **Split** `earnings_only_mode` → `earnings_dates_only` + `earnings_data_only` — two independent global toolbar toggles. Dates gates `days_since/until` filters; data gates the 6 Zacks per-quarter filters + consec beats. Invariant: dates ⊇ data.
- **Split** `view_earnings_only` → `view_earnings_dates_only` + `view_earnings_data_only` — parallel split for the post-scan view filters.
- **Backward compat:** v3 `earnings_only_mode=true` loads as both `earnings_dates_only=true` AND `earnings_data_only=true`. v3 `view_earnings_only` loads as `view_earnings_data_only` (matches prior semantics of checking the 6 most-recent-quarter columns only). Missing keys default to `False`.

**v3 changes (replaced v2):**

- **Added** `earnings_only_mode` (later split in v4) — global toolbar toggle that drove NaN-handling for every earnings filter (replaces 9 per-row `*_include_no_data` flags).
- **Added** `view_earnings_only` (later split in v4), `view_color_match_only` — post-scan view filter checkbox states (next to Timeframe dropdown). Display-only — don't change scan results, just which rows render + export.
- **Removed (silently ignored on load)** the per-filter `include_no_data` keys that lived under `indicators[*]` in v1/v2 presets.

Loader (`MainWindow._load_preset`) tolerates missing keys via `.get()` for forward-compat. v1/v2 presets load cleanly; the missing v3/v4 keys default to `False` (matching the prior "NaN passes" behavior of the removed per-row `include_no_data=True` defaults on the days_* rows).

---

## What "gap fill" means, per source (v6.3.3)

All three earnings sources now offer **Bulk / Gap / Spot**, and all three
define a gap the same way: *tickers with no rows from **this** source*. A
ticker another source already covers is still a gap for the one that is
missing it — coverage is independent, which is the whole point of having
several sources and of the cross-source disagreement report.

Zacks did not work that way until v6.3.3. Its menu action was called
**Targeted** Fill and selected on "no rows from **any** source", so a ticker
finviz or Finnhub already covered was never offered to Zacks. Measured on the
live store: **3,370 tickers had no zacks row and were unreachable**, because
finviz — the top-priority source, run on every auto cycle — already covered
them.

| Menu action | Selects | Candidates on the live store |
|---|---|---:|
| Gap Fill (Zacks) — **was** | no rows from **any** source | 10,041 |
| Gap Fill (Zacks) — **now** | no **zacks** rows | **13,411** |
| Gap Fill (Finviz) | no **finviz** rows | 11,566 |
| Gap Fill (Finnhub) | no **finnhub** rows | 14,837 |

<sub>Measured on the shipped store: 237,210 rows over 6,016 tickers, against a
16,057-symbol universe. Counts move as fills run; the *shape* is the point —
finviz holds 187,508 rows to zacks's 45,650, so any-source coverage is
overwhelmingly finviz coverage, and that is precisely what used to mask a
zacks gap.</sub>

That also starved the disagreement report, which can only compare a slot where
two sources both hold a row — the old rule actively prevented zacks from
acquiring them.

> **The naming collision that caused it.** Two modules exported a
> `find_gap_tickers` whose signatures differed by one keyword-only argument
> and whose meanings differed entirely:
>
> ```python
> earnings_history.find_gap_tickers(universe, blacklist)                 # ANY source
> fill_framework.find_gap_tickers(universe, blacklist, *, source="...")  # ONE source
> ```
>
> Importing the wrong one silently changed what a fill targeted, with no error
> and nothing at the call site to hint at it. The source-agnostic one is now
> **`find_uncovered_tickers`** — it answers "has this ticker any earnings data
> at all?", which is a real question, just not the one a gap fill asks.

`mode="targeted"` survives as the **worker** mode meaning "iterate exactly
this list, no checkpoint resume" — finviz and Finnhub use it for their gap
fills too. Only the candidate selection changed, not the fill primitive.

**Spot Fill (Zacks)** closes the last gap in the matrix. It shares
`_row_to_history_dict`, the history cap, the actual-value ingest gate and the
raw-layer capture with `_fill_via_zacks`, so a spot row is indistinguishable
on disk from one a bulk run wrote, and it returns the same
`(count, status)` shape as the other two sources' spot fills.

---

## Per-source failure reports (v6.3.2)

`Data → Show Last <Source> Failures…` exists for **all three** earnings
sources and is the same dialog parameterised by source. It answers "what
failed, why, and which of those should I stop asking for?"

**Why this was cheap for finviz and finnhub.** `fill_framework.run_fill_loop`
has always invoked `failed_cb(sym, kind)` on every failure path — those two
workers simply never passed one, so the classification the fill already did
was computed and thrown away. They needed a callback, a dict and a signal, not
new logic. Their kinds were already granular too (404→`empty`, 429→
`rate_limited`, 403→`forbidden`, 5xx→`server_error`), which is why they need
no equivalent of the Zacks detail-string work from v6.3.0: Zacks was the only
source that had collapsed everything into one `http_error` bucket.

### Selective skip-listing, and the guard on it

The old Zacks dialog had one button that added **every** failed ticker across
**every** kind. The kinds mean very different things, so the report now groups
them by what the failure says about the ticker
([`failure_kinds.py`](trade_scanner_fh/failure_kinds.py)):

| Group | Kinds | Pre-selected | Means |
|---|---|:--:|---|
| **Permanent** | `not_found`, `empty`, `forbidden`, `rejected_symbol`, `http_4xx` | ✅ | A property of the TICKER — this source will never cover it |
| **Transient** | `network`, `server_error`, `rate_limited`, `http_5xx`, `http_429` | ☐ | A property of the MOMENT — it will very likely succeed next run |
| **Upstream fault** | `parse_error`, `blocked`, `oversized`, `too_large` | ☐ + extra confirm | A property of the SOURCE — not the ticker's problem |
| **Never skippable** | `auth` | disabled | A revoked key fails every symbol equally |

The upstream group carries a second confirmation because it is the one that
can do real damage. The parse-failure spike alarm halts a run at ≥40% parse
errors and deliberately blacklists **nothing**, precisely because a format
break is upstream's fault. A one-click "add all" would hand you a way to undo
that guarantee and permanently skip-list hundreds of good tickers the moment a
page layout changes. Nothing is forbidden — `auth` aside — but the dangerous
choices have to be made on purpose.

An unrecognised kind classifies as **upstream**, so a future `FAIL_*` sentinel
can never be silently offered as a safe skip. `test_source_failures.py` has a
drift guard that fails if any client emits a kind the taxonomy does not know.

The dialog also marks how many tickers of each kind are **not already on the
list** (several permanent kinds are auto-added by the fill itself), and adding
rolls the in-memory set back if the write fails, so memory and disk cannot
diverge.

### Persistence

Each run writes `scanner_data/<source>_failures.csv`
(`ticker, kind, group, detail, run_at`). The breakdown used to live only on
the MainWindow and died with the process, so an overnight fill left nothing to
act on in the morning; the dialog now falls back to this file when the current
session has not run that source.

The file is **replaced wholesale** each run, which is the opposite of
`earnings_disagreements.csv`'s merge semantics — and deliberately so. A
disagreement is a standing property of the store; a fetch failure is an event.
Carrying rows forward would mix one ticker's outcome across two different
nights. A run with no failures therefore clears the file, which is honest.

---

## Storage layout

`scanner_data/` lives next to the executable — since v5.5.0 that means
*inside* the `--onedir` bundle folder, `dist/Trade_Scanner_FH/scanner_data/`
(`config.APP_ROOT` is `Path(sys.executable).parent` when frozen). A source
run anchors it to the package directory instead. Every entry is **sacred** —
never touched by a rebuild.

| Path | Type | Source | Purpose |
|------|------|--------|---------|
| `ohlcv/{TICKER}.parquet` | DataFrame | yfinance (or polygon if added) | Daily OHLCV cache, `OHLCV_HISTORY_YEARS` (default 5, Advanced-configurable). A split **or a dividend** in an incremental pull re-anchors the full history (v5.4.0) — `auto_adjust=True` back-adjusts for both, so before this every ex-dividend date left a permanent price discontinuity inside the file. **10.0.2:** so does one that Yahoo sends late or takes back, seen by the days asked again being off by one factor. **9.1.0:** an incoming bar with a close at or below zero is not written (bars already on disk are never removed by this; there is no upper bound, because a serial reverse-splitter's adjusted history is legitimately huge) |
| `universe.csv` | CSV | NASDAQ FTP + GitHub + SEC | Ticker universe with metadata |
| `sector_map.parquet` | DataFrame | Finnhub `/stock/profile2` (with FinanceDatabase + yfinance fallback) | ticker → (sector, sector_etf); 56-key SECTOR_ETF_MAP routes Finnhub sub-industries to SPDR ETFs |
| `earnings_dates.parquet` | DataFrame | Reconcile output (`nasdaq > yahoo > finviz > zacks > finnhub` priority chain) | last/next earnings dates per ticker (1:1 with ticker). Carries `last_source` / `next_source` — the IMMUTABLE per-position origins — alongside the compound, rewritten `source` label (v5.4.0) |
| `earnings_dates_by_source.parquet` | DataFrame | `nasdaq_fill`, `yahoo_fill`, finviz's forward-date flush | **v6.0.0.** Each date source's own observation, keyed `(ticker, source)`. Before it, all three wrote into the single row above, so the last fill to run won and the priority chain never applied to the date-backed sources. The reconciler reads this and still writes the 1:1 consumer file, so readers are unaffected |
| `earnings_history.parquet` | DataFrame | Finviz scrape + Zacks scraper + Finnhub `/stock/earnings` | Per-quarter EPS / revenue history (`EARNINGS_HISTORY_YEARS`, default 10); per-slot priority dedup (finviz > zacks > finnhub), with reported actuals merged across sources and estimate/surprise figures finviz-only (v6.0.0). **9.1.0:** a row whose quarter ends after its report date is refused on every save, from any source |
| `earnings_raw/{source}/<run_id>.parquet` | DataFrame | Each fill's raw response | Append-only audit/replay layer. **v6.0.0:** 365 d for every source (`RAW_RETENTION_DAYS`) plus a keep-newest-N floor (`RAW_MIN_RUNS_KEPT`, 5) that survives any quiet stretch. finviz/zacks were on 30 d, which is where the truncation guard falls back — and an age-only rule empties the directory exactly when the store has sat untouched |
| `earnings_disagreements.csv` | CSV | `report_cross_source_disagreements` (merged at every canonical history save) | Report-only cross-source EPS disagreement findings. **v6.3.0:** a standing record, not a snapshot — each save rewrites only the slots it could actually compare, so two sources finalizing in the same refresh no longer blank each other's findings. **v6.3.1:** gated on absolute **and** relative difference, and carries `rel_eps` plus a per-ticker `structure` score (lag-1 autocorrelation of the log-ratio) separating a basis difference from vendor noise |
| `{zacks,finviz,finnhub}_failures.csv` | CSV | `earnings_history.write_source_failures` (end of each fill) | **v6.3.2.** One run's per-ticker failures for that source — `ticker, kind, group, detail, run_at`. Replaced in full each run (a failure is an event, not a standing property), so an empty run clears the file. Read back by `Show Last <Source> Failures…` when the session has not run that source |
| `ohlcv_anomalies.csv` | CSV | `data_engine.write_anomaly_report` (end of every OHLCV update) | **v6.0.0.** One row per (ticker, anomaly) from `validate_ticker` — zero/negative prices, OHLC-bound violations, duplicate dates, price jumps, date gaps. Previously computed, logged at INFO and discarded. A run that flags nothing leaves the file alone rather than erasing a full sweep's findings |
| `.finviz_bulk_checkpoint.json` / `.finnhub_bulk_checkpoint.json` / `.zacks_bulk_checkpoint.json` | JSON | `fill_framework` | Resumable bulk-fill progress; cleared only on natural completion (preserved on stop / block-halt / spike-halt). **The zacks one is v6.0.0** — that fill had no resume at all, so a killed bulk restarted ~6.5 h of work |
| `.ohlcv_gap_attempts.json` | JSON | `data_engine.record_gap_attempts` | **v6.0.0.** Ledger of interior-gap repair attempts, so a hole that survives a rebuild (a real trading halt, or bars the provider lacks) isn't rebuilt again for `OHLCV_GAP_RECHECK_DAYS` (90) |
| `.earnings_gap_attempts.json` | JSON | `earnings_history.record_earnings_gap_attempts` | **v6.3.0.** The same idea for quarter gaps: `{ticker: ISO date}` of the last `missing_quarter` re-fetch, so a ticker rests for `EARNINGS_GAP_RECHECK_DAYS` (100 — a quarter plus reporting lag) before it can re-enter the finding. A legitimately-gapped name (went dark, fiscal-year change) cannot gain the missing quarter until its next filing, so re-asking sooner is pure traffic. Unreadable file → "no attempts recorded" |
| `.gap_fill_dedup_v1.done` | sentinel | `migrate_to_gap_fill_dedup` | One-time gap-fill dedup migration marker |
| `.acl_hardened_v2.done` | sentinel | `harden_data_dir_acl` | ACL hardening marker. Bumped to v2 in v5.5.0 so installs that ran the broken v1 repair themselves |
| `zacks_cookies.txt` | text | Firefox cookie capture | Imperva session tokens (DPAPI-encrypted at rest) |
| `firefox_zacks_profile/` | Firefox profile | Firefox itself | Persistent profile (login, cookies) |
| `blacklist.txt` | comma-separated text | User | Tickers to skip during refresh |
| `zacks_blacklist.txt` | `TICKER<TAB>ADDED_ON<TAB>REASON` | Auto + user | Zacks-specific skip list (auto-added on FAIL_NOT_FOUND) |
| `finnhub_blacklist.txt` | `TICKER<TAB>ADDED_ON<TAB>REASON` | Auto + user | Finnhub-specific skip list (auto-added on empty `/stock/earnings` response — typically ETFs) |
| `finviz_blacklist.txt` | `TICKER<TAB>ADDED_ON<TAB>REASON` | Auto + user | Finviz-specific skip list (auto-added on definitive FAIL_EMPTY — uncovered tickers) |
| `sec_contact.txt` | text | User (Settings → Set SEC Contact Email…) | Contact email SEC EDGAR requires in the request User-Agent for the universe download. Absent → SEC source skipped. Also settable via the `SEC_CONTACT_EMAIL` env var. |
| `user_config.json` | JSON | Settings → Advanced… (`config.save_user_config`) | User overrides for `OHLCV_HISTORY_YEARS`, `EARNINGS_HISTORY_YEARS`, `REFERENCE_TICKERS`, `PREFETCH_OHLCV_AT_LAUNCH`. Clamped on load; corrupt file degrades to defaults. Gitignored with the rest of `scanner_data/` |
| `presets/{name}.json` | JSON | User | Saved indicator + scan-window configs |
| `scan_history.json` | JSON | `scan_history.py` (written on every scan completion) | F2 watchlist diffing: latest per-(preset-or-adhoc, period) ticker set + bounded rolling run summary (200 entries). Atomic writes; corrupt file degrades to "no prior run" |
| `schedules.json` | JSON | `gui/scheduler.py` (Scans → Schedule… dialog + per-fire marker updates) | F3 scan scheduler entries ({label, preset, time, days, enabled} + last-fired date). Atomic writes; corrupt file degrades to "no schedules" |
| `exports/scan_*.xlsx` | XLSX | Quick Export (Scans → Quick Export, or auto after a scheduled scan) | Timestamped no-dialog result snapshots — all periods, current visible columns. Dir created lazily |
| `logs/*.log` | text | LogPanel | Per-session diagnostic logs (`scan_*`, `ohlcv_*`, `universe_*`, `bridge_*`). Rotated at `LOG_MAX_BYTES` (5 MB, 2 backups) and pruned past `LOG_RETENTION_DAYS` (30) at launch — nothing bounded these before v5.4.0 |
| `failed_tickers.log` | text | `ticker_universe` | Tickers dropped during yfinance universe validation |
| `ftp_raw/` | text | NASDAQ FTP (when SAVE_FTP_RAW=True) | Raw downloads for debugging |
| `estimate_revisions/{TICKER}.parquet` | DataFrame | finviz `ty=ea` page (`earningsRevisionsData`): every finviz earnings fetch, Refresh Estimate Revisions…, the passer pre-pass | **v9.0.0.** Analyst-consensus history per (fiscal period, estimate type, date): analyst count, up / down revisions, mean / high / low, price, `fetched_at`. Merge, never replace: a fetch supersedes only the span of each series it carries; an unreadable file is moved aside |
| `sector_industry.parquet` | DataFrame | finviz quote-page header (attribute sweep, earnings fills, revisions sweep) | **v9.0.0.** `symbol, sector, industry, fetched_at`; newest wins; a row with neither is a "checked, none listed" marker (funds) that never erases known values |
| `sector_overrides.csv` | CSV | You (right-click → Set sector / industry…, Data → Sector / Industry Overrides…, or by hand) | **v9.0.0.** `ticker,sector,industry` (blank = keep the scraped value; `#` comments allowed). Wins over every scraped value; global, never in a preset, never written by a fill |
| `filter_favorites.json` | JSON | The ☆ on a filter row | **v9.0.0.** Favorite row keys, shared by every preset and never saved in one |
| `scheduled_jobs.json` | JSON | `jobs.py` (`Trade_Scanner_CLI schedule`, Scans → Schedule… → Background jobs) | **9.1.0.** The background jobs of this data folder: name, its random start (`within`, minutes, 10.0.1; absent = the default), the command (`argv`), time, days, on / off. An unreadable file is reported, never silently replaced. Each job is a Task Scheduler task under `\Trade Scanner FH\store-<id>\` |
| `refresh_state.json` | JSON | The app's launch and `refresh` (9.4.0) | When the OHLCV update, the Nasdaq sweep and the weekly Finviz sweep last ran, for THIS data folder (the app also keeps its old registry values) |
| `refresh_status.json`, `refresh_stop.request` | JSON / text | A running `refresh` | What it is doing (the app's "already running" message, `refresh status`); a request to stop it |
| `refresh_requests/*.json` | JSON | A refresh that found the app open, or a scheduled one (10.0.0) | **9.4.0.** The command handed to the app, which runs it and removes the file. 10.0.0: beside it the app's answer to the job that watches (running / done / closed), removed when the job has read it |
| `app_show.request` | text | A second start of the app | **10.0.0.** Asks the open copy to come forward; it removes the file at once |
| `price_fills.json` | JSON | The OHLCV update | **10.0.0.** The days filled from Yahoo's quote service or hourly prices, per ticker, until Yahoo's own daily price replaces them (at most 30 days) |
| `source_asks.json`, `source_owed.json` | JSON | Every earnings fill | **10.0.0.** Per source: tickers it had nothing for, how often and when; and tickers it was not reached for, which are asked first next time |
| `universe_sources.json` | JSON | The ticker-list refresh | **10.0.0.** How many tickers each of the five source files held, and which could not be read last time |
| `job_report/seen.json` | JSON | The finished-jobs window was closed | **9.6.0.** Up to which run the list was read; the next window starts after it |
| `job_progress/<run>.json`, `.stop` | JSON / text | A background job while it runs | **9.5.0.** Its step, count and latest line, for the progress window and the Background jobs tab; `.stop` asks that run to stop. Removed about 10 minutes after the run ends |
| `job_runs/<job>/<time>.{json,log,out.json}` | JSON / text | Each background job run | **9.1.0.** The run's record (summary, exit code, seconds, results paths, `toast_shown`; 9.4.x: `handed_off` when a refresh went to the open app, `ran_in: "app"` for the app's own run of it; 10.0.0: `without_app` when the job had to do it itself, with the reason; 9.7.0: `cancelled` when you chose *Cancel this run*; 9.6.0: the app's run of a refresh keeps its report as `.out.json` too), everything it printed, and the command's JSON output. Newest 30 runs kept per job |
| `earnings_history.parquet.pre_impossible_periods_v1`, `impossible_period_rows_removed_v1.csv`, `.impossible_periods_v1.done` | parquet / CSV / sentinel | 9.1.0's one-time launch pass | The store as it was before the rows whose quarter ends after its report date were removed, the list of those rows, and the marker. Never overwritten |

**Outside `scanner_data/` (v9.0.0).** The command line and the backtest never
write into the data folder: scan results go where the spec or `--out` says
(refused inside the data folder), and a backtest writes its output folder plus
`backtest_ledger.json` beside it (also refused inside the data folder). Since
9.1.0 a background preset scan with no `--out` writes `job_results/<job>.csv`
beside `scanner_data/`. The exceptions inside the data folder are the job
list and the run records above, written by `schedule` and the job runner, not
by a scan. **9.2.0:** `app_runs/` beside `scanner_data/` holds the app's saved
runs (`<time>_<source>_<name>.tsfh.parquet`, plus `keep.json` for ☆ Keep;
newest 300 runs or 5 GB), and `scan --styled` writes `<results>.tsfh.parquet`
beside its results.

**Skip-list format (v5.4.0).** The three per-source lists carry `ADDED_ON` and
`REASON` under a `#` header instead of bare ticker lines. Before this they held
no metadata at all, which made a re-check cadence impossible to implement — a
single "empty" response (for finviz, a bare HTTP 404) excluded a ticker
*forever*, including a brand-new IPO with no earnings yet or a symbol 404-ing
during a site migration. Data → **Re-check Stale Skips…** re-offers aged
entries so the next Gap Fill tries them; anything still uncovered is re-added
on the next fill. The loader reads legacy bare-ticker files unchanged, so
upgrading loses nothing.

**v6.3.0 — the re-check is a dialog, not a hardcoded rule.** It was fixed at
"`REASON=empty`, older than `SKIP_RECHECK_DAYS` (90), capped at
`SKIP_RECHECK_MAX` (500) per list", and as a fixed rule it could not reach the
list that most needed it. On 2026-09-18 the zacks skip list held **10,143
entries, 100% labelled `manual`** — and `manual` was the fallback stamped on
any entry that arrived with *no recorded reason*, not evidence of curation. The
rule read them as the user's deliberate exclusions and re-checked **none** of
them.

Two changes:

1. **The fallback label is now `unknown`.** `manual` claimed an intent nobody
   expressed. Entries already on disk keep the label they were written with —
   relabelling them would be guessing at intent we do not have.
2. **Every part of the filter is selectable at run time**: the staleness
   window, the per-list cap, which of the three earnings sources participate,
   which reason codes count, and whether undated legacy rows are included
   (off by default — they sort last so the cap is spent on entries that can
   actually be aged). Eligible counts update live as you change any of them,
   so you can see what a filter would do before running it.

Against the live lists that reads:

| Setting | zacks | finviz | finnhub |
|---|---:|---:|---:|
| Default (`empty` only, cap 500) | **0** | 500 | 500 |
| Tick `manual` | **500** | 500 | 500 |
| Cap raised to 10,000 | **10,000** | 4,515 | 3,019 |

Scope is the three **earnings** skip lists. The universal OHLCV `blacklist.txt`
is deliberately absent: it is one comma-joined line with no dates and no
reasons, so "older than N days" has nothing to read. The dialog re-enables
entries only — it fetches nothing, same as before.

**How an entry actually leaves a skip list.** Removal is *optimistic, not
evidence-driven*, which is worth stating because the reverse is the intuitive
guess:

1. The re-check removes the selected entries **up front**, before anything is
   fetched.
2. You then run the relevant Gap Fill, which now attempts them.
3. **Data found** → the ticker simply stays off. Nothing removes it *because*
   data was found; it was already removed in step 1 and nothing re-adds it.
4. **No data** → the fill re-adds it with today's date, restarting the clock.

There is no success-driven removal anywhere in the codebase, and there cannot
usefully be one: a source can never find data for a ticker on its own skip
list, because the list is applied *before* the fetch
(`work = [t for t in tickers if t not in blacklist]`).

The lists are also strictly per-source with **no cross-source clearing**. If
finviz, nasdaq and yahoo all carry a ticker, that fact never touches the zacks
skip list — a well-covered name can sit on one source's list indefinitely,
revisited only by the staleness clock, a manual edit, or the failure dialog. A
cross-source staleness signal ("source Y has a quarter dated after X skipped
it") would be a genuine improvement and is deliberately **not** implemented;
managing it by hand is the current answer.

Relatedly, the universal `blacklist.txt` is no longer *unioned into* the finviz
and finnhub lists. That merge was irreversible — removing a ticker from
`blacklist.txt` left it skipped by those two sources permanently. It is now
combined at read time only, matching what `zacks_blacklist.txt` always did.

#### Not-covered tickers (10.0.1)

The finished-jobs window has a button per source, and the app the same list under
**Data → Not-Covered Tickers…**: every ticker Zacks, Finviz or Finnhub had
nothing for, and the ones the price update got no prices for. One tab per source.

- **Each source has its own list.** A ticker added under Zacks is skipped by
  Zacks fills only; the other sources, prices and scans still have it. *Prices*
  adds to the ticker blacklist, which counts for every source, so nothing is
  ticked there and it asks first.
- **What helps to decide is in the table:** what the source said, the last report
  on file from any source (for prices, the last price), and whether the ticker is
  on the list already.
- **Ticked from the start** are the tickers with no recent report. A company that
  does report is listed too, not ticked: a source can be missing it for a few
  days. Ticking one of those anyway asks a second time.
- **What you add stays.** It is filed as `manual`, and no refresh asks about it
  again until you take it off (Data → Edit … Skip List). The app does ask about
  its own entries again. Ticking one of those makes it yours. The same goes for
  a ticker you type into a skip list, or pick in *Show Last … Failures*.

The finished-jobs window is another program and can add to a list while the app
is open. The two write one at a time, and the app takes the change over before
it uses or saves a list (`gui/skip_sync.py`).

QSettings (registry-backed under `HKCU\Software\trade_scanner_fh\Trade_Scanner_FH\`) holds:
- Cookie-browser monitor preference
- Window geometry (Qt default behavior)
- Hotkey sender config (`hotkey/` group), color-match tolerance
  (`match_color/tolerance_days`), menu toggles (backoff, Nasdaq
  auto-refresh), and assorted view/session checkbox states

The four JSON state files (`user_config.json`, `scan_history.json`,
`schedules.json`, presets) deliberately live in `scanner_data/` rather
than QSettings so they survive a registry wipe and travel with the
data directory.

---

## Testing

Test suite at `trade_scanner_fh/tests/`: **4,638 tests, all passing** for
v10.0.2 (3,543 at v9.0.0). v9.0.0 added about 960 across the filter registry (a drift guard, a
property test that the funnel stage and the Display Only flag always agree,
and parity fixtures generated by the real v8.2.0 code), every new family
against hand computations, estimate revisions, the score, the run spec and the
command line (including a fuzz test that the window and the command line
resolve any spec identically), the backtest and its statistics (brute-force
references), the filter pane, and sector / industry. New behaviour is
mutation-checked: each rule is broken on purpose and a test must fail. v8.2.0
had 2,599. Run all from inside `trade_scanner_fh/` (one test imports
`tests.conftest`, which resolves only from there):

```bash
cd c:/python/EDA_Project/Trade_Scanner_FH/trade_scanner_fh
c:/python/envs/eda-pipeline/python.exe -m pytest tests -q
```

**Coverage**: `pytest-cov` is wired in — line coverage was **78%** at the
last measure (2026-06):

```bash
c:/python/envs/eda-pipeline/python.exe -m pytest tests -q \
    --cov=trade_scanner_fh --cov-report=term
```

**Isolation (v8.0.0).** An autouse fixture in `conftest.py`,
`_isolate_main_window`, stubs `MainWindow._startup`,
`_load_universe_and_update` and the coordinator's background split-artifact
rebuild, and backs `_qsettings()` with a throwaway INI file. Without it a
real `MainWindow()` in a test could start the launch universe / OHLCV
pipeline (network, writes into the package dev store) and a closed test
window wrote its geometry into the user's registry. A suite run now writes
nothing outside its temp directories. v8.0.1 added the flagged-session list
(`ohlcv_suspect_sessions.json`, written by every OHLCV run's `_finish`) and the
favorites file to the same fixture: both point at a per-test temp file.
v9.0.0 registers every `DATA_DIR`-derived constant in `config.DATA_DIR_PATHS`
(the fixtures redirect the whole registry, and a drift guard fails on a new
constant that is not registered), points the session logs, the estimate
revisions folder and the filter favorites at per-test folders, and seals the
sector / industry files unless a test has re-pointed `DATA_DIR` itself.

**Canonical fixtures** live in
[`tests/conftest.py`](trade_scanner_fh/tests/conftest.py) (centralized
2026-06 from per-file copies): `_qapp` (module-scoped QApplication — the
suite doesn't use pytest-qt), `tmp_parquets`, and `fake_scan_cache`.
The latter two redirect `config.DATA_DIR` **plus every import-time
DATA_DIR-derived path** — both earnings parquets, the finviz/finnhub
bulk checkpoints, and the `earnings_raw/` root — via
`_redirect_data_dir_derived_paths`. That redirect is a known trap:
monkeypatching `DATA_DIR` alone leaves the module-level `Path` constants
pointing at the user's REAL `scanner_data/`, and a fill under test will
silently write into it. Per-file fixtures remain only where they differ
meaningfully (e.g. per-source `tmp_world` trees that neutralize a
client's rate limiter).

### Test file layout

| File | Coverage |
|------|----------|
| `test_scanner.py` | Funnel pipeline end-to-end |
| `test_indicators.py` | Each pure indicator function |
| `test_data_engine.py` | OHLCV cache + parquet I/O |
| `test_earnings_history.py` | History parquet, `compute_consecutive_beats` (incl. divergent-cadence regression), per-slot priority dedup (finviz > zacks > finnhub), backfill-estimates, integrity checks (incl. cross_source_slot_overlap) |
| `test_finviz_client.py` | earningsData extraction (raw_decode, brackets-in-strings), failure kinds (empty/blocked/429/parse) |
| `test_finviz_fill.py` | Adjusted-field mapping, forward-row skip, history-years cap, report_time bucketing, fetch classification, spot-fill write path |
| `test_earnings_cache.py` | earnings_dates.parquet schema + IO |
| `test_earnings_reconcile.py` | Multi-source priority chain (nasdaq → yahoo → finviz → zacks → finnhub), aug-label generation, stale-date filtering, finnhub-as-last-resort |
| `test_earnings_aligned_dates.py` | Date-alignment + match-color anchoring |
| `test_earnings_raw.py` | Raw audit/replay layer per source |
| `test_zacks_scraper.py` | curl_cffi parser, fetch, session, **failure taxonomy** (status-code → kind, curl_cffi's real exception base, detail strings, `failed_cb` arity probe) |
| `test_finnhub_client.py` | Finnhub REST primitives, rate limiter, key storage |
| `test_finnhub_fill.py` | Bulk/gap/spot fills, period_ending day-1 normalization, fiscal-year multi-record dedup, canonicalization handling |
| `test_nasdaq_fill.py` | finance-calendars bulk fill |
| `test_nasdaq_weekly_auto.py` | Daily calendar-day auto-trigger (`_is_nasdaq_refresh_due` fresh/same-day/prior-day/stale/corrupt-ISO), toggle persistence, `_maybe_run_nasdaq_refresh` gating, and same-launch smart-refresh chaining (`_pending_smart_refresh` armed/disabled/not-due paths) |
| `test_yahoo_fill.py` | yfinance gap + spot fills |
| `test_imperva_pause.py` | Auto-pause heuristic on Zacks block streak |
| `test_browser_cookie_autorefresh.py` | Firefox launcher, reading its cookies, the monitor pin, the menu action |
| `test_v95_zacks_cookies.py` | **9.5.0.** New Zacks cookies by themselves: the trial request, the reload, when the window comes up, the fill that carries on, short runs of blocks, the window's place |
| `test_v96_ohlcv_session.py` | **9.6.0.** The empty-price check judges the session the update aimed for (the 2026-12-15 night), nothing after it is written, the split / dividend re-anchor still happens, a priced re-send repairs an empty bar |
| `test_v97_empty_bars.py` | **9.7.0.** Bars that came back without a price: which count as missing, the second try (test a few, most-traded first), the launch gates, a background job's 15-minute tries and how they end |
| `test_v1002_price_basis.py` | **10.0.2.** Prices on the wrong side of a split or dividend: late and withdrawn ones, one day against several, corrections that are none, days another source filled, a cut history, and the seam check in both directions and a few days early |
| `test_v1001_due.py` | **10.0.1.** Who gets an earnings update: ADRs at Finviz only, companies no calendar follows (their own rhythm, a night's share), and new quarters counted apart from data, in the engine, the weekly sweep, the app and the reports |
| `test_v1001_moved_dates.py` | **10.0.1.** A report date that Nasdaq moved on is no report: what counts as moved, days that weren't read, other sources' dates, real reports, the due rule and what the scans read |
| `test_v1001_start_window.py` | **10.0.1.** A job's random start: the task, the job list, waiting for it past midnight, the notes about bad times, `--within`, the form and the table |
| `test_v1001_not_covered.py` | **10.0.1.** Not-covered tickers of a run and in the app, the list with the ticks, adding by hand (two programs at once, an unreadable file, a running refresh), the app taking changes over, share classes at Zacks, the progress window staying open |
| `test_v100_scheduled_app.py` | **10.0.0.** A scheduled refresh in the app: opened minimized, handed over and watched, the job doing it when the app can't, closing the app on the way, a second start, the spread start time, renewing old tasks |
| `test_v100_prices.py` | **10.0.0.** The price update: a request without an answer is a failure, a lost connection is waited for, a second try, when an update is finished, empty days filled from quotes and hourly prices |
| `test_v100_zacks.py`, `test_v100_app_fills.py` | **10.0.0.** What zacks.com really answers, a refusal checked before it is a block, Zacks after Finviz, the second try the same night, what is owed; the same in the app's own fills |
| `test_v100_due_and_asks.py`, `test_v100_fill_loop.py` | **10.0.0.** Who is due when a report date has passed, asking again before a skip list, and the per-ticker loop every source runs on |
| `test_v100_finviz_sweep.py` | **10.0.0.** The one weekly Finviz sweep: attributes, revisions and new quarters, and when it is done |
| `test_v100_safe_stores.py`, `test_v100_universe.py` | **10.0.0.** A file that couldn't be read is never replaced by the new rows alone; a ticker-list source that is missing keeps its tickers |
| `test_v100_reliability.py` | **10.0.0.** A step that hangs, keeping the PC awake, lost connections in the calendar / date / sector loops, silent sources, an interrupted rebuild |
| `test_v972_fixes.py` | **9.7.2.** The Nasdaq request's browser and its give-up words, a Zacks fill that gets no answers (a new connection, then stop), the partial-answer warning, cookies renewed before the first request, the Zacks profile's cache, the ticker list by calendar days, finviz "not found" re-checks (refresh and app), holes behind the reference's shorter file, completing late-starting histories |
| `test_v971_history_and_sweeps.py` | **9.7.1.** A full download that is shorter than the stored history (a one-day answer, holes, empty prices, the routine trim), a split or dividend on a kept history, what the update and the rebuild window say, and weekly sweeps that take every ticker |
| `test_v97_refresh_gaps.py` | **9.7.0.** The Nasdaq sweep giving up, *Cancel this run*, and what a scheduled refresh left out next to the app's: failure reports, an update that gave up or crashed, an abandoned or "failed" weekly sweep |
| `test_v96_job_report.py` | **9.6.0.** The finished-jobs window: what it lists, each run in words, when it comes up (the last job of a chain, not while another runs, a refresh the app ran), marking it read |
| `test_v95_job_chain.py` | **9.5.0.** A job that runs after another: loops, renames, failure / stop / warnings, the open app, the form and `--after` |
| `test_cookie_dialog_smoke.py` | Cookie-paste dialog |
| `test_zacks_failure_breakdown.py` | FAIL_* sentinel classification |
| `test_smart_refresh.py` | Candidate selection (gap / just-reported / long-stale) |
| `test_smart_refresh_workers.py` | Concurrent smart-refresh worker bringup (targeted mode); **all-blocked trim scoped to the sources that actually run** |
| `test_earnings_coordinator_spawns.py` | EarningsRefreshCoordinator delegate parity + worker spawn wiring |
| `test_blacklist_manager.py` | `gui/blacklists.py` load/save/normalize plumbing (incl. the `unknown` no-reason fallback) |
| `test_skip_recheck.py` | Stale-skip re-check: configurable window / reasons / sources / cap, undated opt-in, failed-save rollback, and `StaleSkipDialog.selection()` driven directly |
| `test_parse_spike.py` | Parse-failure spike alarm (threshold math, checkpoint preservation, no-blacklist guarantee) |
| `test_disagreements.py` | Cross-source EPS disagreement report (detection tolerances, report-only guarantee, **slot-scoped merge** — concurrent finalize cannot blank another source's findings, a re-examined slot still clears, findings accumulate, CSV round-trip key match) |
| `test_quarter_gap_refetch.py` | **v6.3.0.** `missing_quarter` detector ↔ finding agreement, attempt ledger round-trip / corruption degradation / clear, resting window incl. the edge day, widest-hole-first ordering |
| `test_zacks_parity.py` | **v6.3.3.** The per-source Zacks gap rule vs `find_uncovered_tickers`, the resolved name collision, and `spot_fill_zacks` (history cap, actual-value ingest gate, failure-kind passthrough, and that it replaces only the zacks rows) |
| `test_source_failures.py` | **v6.3.2.** The shared failure taxonomy (incl. a drift guard that every client's `FAIL_*` sentinel is classified), per-source CSV persistence and its degradation modes, the selective-add dialog's defaults and both confirmation gates, and the MainWindow wiring for all three sources |
| `test_series_selectors.py` | **v6.3.0.** The shared series engine: selection modes, Backward Only, bridging allowance, strict-vs-inclusive thresholds, `keep_valueless`, beats-default-equals-legacy parity, the report_date-ordering phantom gap, the config knobs, and the GUI controls on all eight rows |
| `test_quarter_gap_refetch_gui.py` | **v6.3.0.** The re-fetch action row: offers exactly the detected tickers, stamps the ledger before launching, hands finviz + zacks (never finnhub) to the fill, refuses while a fill runs, reset button |
| `test_rvol_atr_stop.py` | RVOL indicator + funnel stage + panel row; ATR Stop derived column |
| `test_adr_dollar_stops.py` | ADR% ratio-form formula + lookback-20 default; $ADR indicator/filter/panel row; ADR Stop column; configurable stop multipliers; preset back-compat |
| `test_watchlist_diff.py` | scan_history persistence, Chg column stamping, baseline-poisoning guards, 90-day prune |
| `test_scheduler.py` | Schedule persistence, due-entry math, once-per-day firing, toast/quick-export chain |
| `test_prefetch_wiring.py` | Launch-time OHLCV prefetch gating + stop + no-contention ordering |
| `test_user_config.py` | user_config.json load/save/clamp/corrupt-file handling |
| `test_phase1_quickwins.py` | Observability wave: `_log_error`/`_start_worker` helpers, window-title version, silent-except logging |
| `test_version_info.py` | version_info.txt ↔ `trade_scanner_fh.__version__` sync |
| `test_theme_spinbox.py` | Spin-box arrow assets + the stylesheet rules that make them visible; fallback when the assets cannot be written or no QApplication exists |
| `test_end_date_anchor.py` | Quick-range End anchoring + stale-End warning |
| `test_most_recent_proxy.py` | Proxy-row exclusion from most-recent-quarter pick (keep-if-orphan) |
| `test_etf_adr_auto_skip.py` | ETF/ADR auto-skip parity across fills |
| `test_ohlcv_gate.py` | OHLCV freshness gate |
| `test_market_close.py` | `last_market_close` / trading-day helpers |
| `test_hotkey_gui.py` | HOTKEY GUI wiring (button, eventFilter cue) |
| `test_display_only.py` | Display-only mode + red-on-fail (incl. NaN-streak crash regression) |
| `test_filter_stages.py` | `_build_filter_stages` correctness |
| `test_phase7_filters.py` | Per-quarter Zacks filters + EPS/Rev mutex |
| `test_phase8_output.py` | Result column formatting |
| `test_phase9_integration.py` | End-to-end with earnings filters |
| `test_q_date_columns.py` | Per-quarter report-date columns |
| `test_column_reorder_and_palette.py` | ResultsTable header reorder + alignment palette |
| `test_main_window_imports.py` | Smoke check that GUI module imports cleanly |
| `test_audit_fixes.py` | Pinned regressions for prior audit findings |
| `test_audit_gui_fixes.py` | GUI-side audit regressions |
| `test_chunk_periods.py` | Sequenced-run chunking math |
| `test_surge_trend_continuous.py` | Trend-continuous surge algorithm |
| `test_surge_ignition.py` | Ignition surge mode — catalyst-bar re-anchoring + UI greyout |
| `test_sector_map.py` | Bulk + targeted sector mapping |
| `test_universe.py` | Universe download + merge logic |
| `test_tradestation.py` | TradeStation watchlist bridge |
| `test_hotkey.py` | Per-row HOTKEY ticker sender |
| `test_config.py` | Holiday calendar, atomic writes |
| `test_refetch_overlap.py` | Incremental refetch overlap — widened window, provisional-bar replacement, history preservation, conflicting-resend guard, re-anchor filter both directions, tz normalisation |
| `test_acl_hardening.py` | DATA_DIR ACL hardening against the REAL `icacls` — pre-existing files stay readable, non-empty DACL, v1-sentinel rerun |
| `test_period_stats_and_hidden_types.py` | **v6.4.0.** Period Avg / Max over the resolved window (engine + scanner + columns), the checkbox-gated thresholds, and hide-by-column-type. Contains the regression guard proving that hiding `Q-X Reported EPS` cannot collapse the EPS block or switch off Interleave |
| `test_volatility_and_zscore.py` | **v7.0.0.** Price z-score (period selection, ddof=1, the 20-bar floor, truncation flagging) and the realized-volatility set, each checked against a hand-written computation rather than a frozen constant. Also pins that `max_trailing_bars()` only counts the long new lookbacks when the indicator will actually run |
| `test_v8_bugfixes.py` | **v8.0.0.** The eight fixes end to end (FV join scope, layout-level column hiding, per-field ranges + suffix spinbox + v7 preset migration, benchmark loading for Beta / display-only RS, display-only red for Beta and finviz, the Columns dialog, the Beta lookback), the preset row-reset rule, and Hide FV Columns |
| `test_v8_hide_unhide.py` | **v8.0.0.** Hide / unhide rows and columns through the real menus, Delete key and Ctrl+Z, every export path, Send to Watchlist, presets replacing every hide set, the ribbon indicator and timeframe labels, order preservation through a drag |
| `test_v8_coloring.py` | **v8.0.0.** The colour-rule engine — including a verbatim copy of the 7.0.2 renderer as an oracle that the default rules must match cell for cell (hand-built edge cases + a 400-row random corpus) — plus every condition kind, operator, scope, target, per-channel precedence and the JSON round trip |
| `test_v8_color_rules_ui.py` | **v8.0.0.** The Color Rules editor (lossless round trip of any rule, building rules through the widgets, list operations, palette editor, live status), and its wiring into the table, presets and multi-sheet Excel colouring, including unique export headers |
| `test_v801_ohlcv_health.py` | **v8.0.1.** A null re-send never replaces real cached prices (normal and overwrite mode) while a null cached bar is still repaired and a null bar on a new date is still written; the flagged-session list — flag, per-ticker re-check, the alphabet-clustered partial-run trap, the burst-only share rule, resolution boundaries, file tolerance; the watch reaching `download_one` on the batch and the rate-limit probe; the launch reminder, status-label suffix and Dismiss |
| `test_v801_layout.py` | **v8.0.1.** Monitor moves: FlowLayout wrapping / minimum / gaps / hidden items, filter rows fitting a narrow panel with every label kept beside its input, the panel's content-derived minimum (no sideways scrollbar), the window fitting a 1,080 px monitor measured with the dark theme, every full-width row being a wrapping layout, the top bar holding every control, fit-to-monitor (shrink + pull on-screen, maximized left alone), fitting only after the move settles on a new monitor and never with the mouse button held, and a guard against any `nativeEvent` override (it crashes PyQt 6.7.1 on show) |
| `test_v801_lookup.py` | **v8.0.1.** Lookup mode: parsing and share-class matching, `lookup_params` (Top X% off; display-only builds zero funnel stages with every filter on; caller's params untouched), `run_scan(lookup=True)` outcomes (passed / failed at a stage / no data / quarantine / error, benchmarks kept, Top X% guard), the worker's per-period outcomes, the report, the dialog's STW form factor, the window using the scan's own periods and params, and completion leaving scan history and the session counter alone |
| `test_v802_ticker_input.py` | **v8.0.2.** The shared ticker parser on the user's own 45-ticker TradeStation / finviz paste (CRLF and tab variants, every tag placement, inner `$` / `^` kept, re-parsing a saved list changes nothing), and every list dialog and Spot Fill prompt driven end to end through a scripted dialog — including the one-line `blacklist.txt` / `greylist.txt` files a column paste used to break. Mutation-checked: reverting any of the 14 call sites or 3 parser rules fails it |
| `test_v810_quarter_view.py` | **v8.1.0.** The Quarter view's layout rules (own quarters only, date headers, sides, hidden types vs individually hidden quarters, ✓ rows incl. numpy run lists and the series hide, colours from RowStyles, tooltips, the Current fallback, the empty note, TSV, file-safe names); the xlsx read back (dates, numbers, number formats, ✓, freeze panes, colours on / off); a real sorted table — which double-clicks open a view (plain left only, never mid-render) and the snapshot surviving a re-render; and the real window — one window per double-click, closed ones forgotten, colours identical to the table, hides, snapshot vs a new scan, Copy, Export, the nothing-to-show state. Mutation-checked: 20 of 20 rule breaks caught |
| `test_v802_dates_and_tooltips.py` | **v8.0.2.** The growth / accelerating Start / End columns (real run dates, empty when there is no run), Last Report Date beside Q-X blocks, the tooltip-only keys (beats run dates, fiscal quarters, ER dates); the seven Dates types (all default-hidden, a run date under both its Dates and its (all cols) tick); the real window — hidden on a fresh scan, untick to show, presets save / a pre-8.0.2 preset re-hides, (all cols) beats a shown Dates tick, Show All, the export dialog, the unhide menu, the button count; and every tooltip kind, including the real table under a sort. Mutation-checked: 20 of 20 rule breaks caught |
| `test_v802_quarters_and_columns.py` | **v8.0.2.** `q_block_count` (highest cap wins, 0 beats every number, the 20 ceiling, display-only and accelerating rows counted, switched-off rows ignored, both sides drawn alike); the column merge (new columns right, removals drop, extra quarter blocks extend their run in both layouts, a new side goes right even without a counter); and the real window scan after scan — additions, an empty scan, a removal plus a fourth quarter, after Reset, after a drag. With the two end-to-end cap tests in `test_display_only.py`, mutation-checked: 14 of 14 rule breaks caught |
| `test_v801_color_favorites.py` | **v8.0.1.** The favorites store (copy semantics, case-insensitive names, rename / delete, unreadable files), `unmet_requirements` for every condition kind and target, and the dialog: right-click save, overwrite confirmation, greyed entries with reasons, picking adds without painting, duplicates select, Manage dialog, end to end across presets |
| `test_v8_series_display.py` | **v8.0.0 round 2.** Built from ATRO / ELOX / a late filing: the Backward Only tail limit (growth + accelerating), counted-quarter membership in fiscal order, growth Q-X blocks / Span / V, the phantom beats column, `in_run` + skip-N/A colouring, the rules v1 → v2 upgrade, the dialog round trip, preset settings falling back to defaults, and Beta at weekly / monthly (exact slopes, the fast period picker against pandas resample, the scan path) |
| `test_finviz_snapshot.py` | **v7.0.0 - 7.0.2.** Snapshot parsing (duplicate `EPS next Y`, the seven two-value cells, short ETF grids, the `Change %` label), the not-found gate that decides permanent skip-listing, the store's merge-never-replace rule, the sweep's block/abort behaviour, the launch cadence prompt, per-field spinbox ranges, sweep log visibility, the attributes skip list's reason codes end to end, its editor, and the gap fill's target selection and clock handling |
| `test_filter_registry.py` | **v9.0.0.** The registry: generated ScanParams / columns / stages / panel against v8.2.0 fixtures, the funnel-flag property test, point-in-time invariants, stage order |
| `test_data_dir_paths.py` | **v9.0.0.** Every `DATA_DIR`-derived constant is registered and redirected (the drift guard behind invariant 98) |
| `test_earnings_sources.py` | **v9.0.0.** Source descriptors drive the Data-menu groups, skip lists and fill workers |
| `test_v9_launch_fixes.py`, `test_v9_fill_loop_fixes.py`, `test_v9_yahoo_dates_chain.py`, `test_v9_gap_repair_order.py`, `test_v9_finviz_next_date.py`, `test_v9_display_fixes.py` | **v9.0.0 Phase 2.** The Nasdaq retry, the single-instance guard, fill-loop deferrals, the daily Yahoo slice, liquid-first gap repair, finviz's next date, Display Only fixes |
| `test_v9_ohlcv_indicators.py` | **v9.0.0.** The eight Phase 3 families against hand computations; the build lists every module |
| `test_v9_earnings_metrics.py` | **v9.0.0.** Divergence, SUE, Beats N of M, estimate columns, the fiscal grid |
| `test_v9_revisions.py` | **v9.0.0.** Revisions parsing, store merge rules, the metrics and split guard, the sweep, the passer pre-pass (fixture: three trimmed real pages) |
| `test_v9_quality_proxy.py` | **v9.0.0.** FCF / NI proxy, current-value labelling in the panel, tooltips and exports |
| `test_v9_scoring.py` | **v9.0.0.** Both methods, ties, min factors, Keep top N, zero-volume exclusion, the dialog, re-score on screen, presets |
| `test_v9_runspec.py` | **v9.0.0.** Validation and resolution, outputs, the CLI's exit codes and JSON, no Qt in the CLI, a fuzz test that the panel and the resolver agree |
| `test_v9_backtest.py`, `test_v11_backtest_stats.py` | **v9.0.0.** Studies end to end on a synthetic store, outcomes, caching, the Scorecard against brute-force references, the ledger |
| `test_v10_filter_pane.py` | **v9.0.0.** Chips, pills, Favorites, the pane's width, presentation-only parity |
| `test_v12_release.py` | **v9.0.0.** Hover help on every new filter row; every example spec and backtest config in `docs/examples/` still validates |
| `test_v11_sector_industry.py` | **v9.0.0.** Parsing, the store and its markers, overrides, resolution and RS, the families, the picker and dialogs, the attribute refresh's due list |

### Test invariants

- Pure indicator tests use synthetic DataFrames (no I/O) — safe for CI.
- Scanner integration tests use the canonical `fake_scan_cache` / `tmp_parquets` conftest fixtures, which redirect `config.DATA_DIR` AND every import-time DATA_DIR-derived path (parquets, checkpoints, raw dir) to a tmp path — never write to the real `scanner_data/` from a test.
- GUI widget tests use the `_qapp` module-scoped QApplication fixture (also in conftest).
- The `tests/_*.py` files (underscore prefix) are diagnostic scripts NOT run by pytest collection — use them for manual smoke tests against live endpoints.

---
## Build & deploy

### Dev environment

Python 3.11+. The shared interpreter at `C:\python\envs\eda-pipeline` is the
expected dev/run environment.

```bash
pip install -r requirements.txt
pip install pytest pytest-cov      # for the test suite
```

PyInstaller in this env: **6.15.0**.

### Build the bundle

```bash
# 1. Run the test suite — must be green.
cd c:/python/EDA_Project/Trade_Scanner_FH
c:/python/envs/eda-pipeline/python.exe -m pytest trade_scanner_fh/tests -q

# 2. Close any running instance. PyInstaller cannot overwrite a locked exe
#    (WinError 5), and a half-written bundle is worse than no rebuild.

# 3. Nuke stale build artifacts AND bytecode caches.
#    --clean alone does NOT clear __pycache__ — that is the gotcha that has
#    bitten prior rebuilds. Stale .pyc files can mask source edits.
rm -rf build
find . -name __pycache__ -type d -not -path "./venv/*" -not -path "./dist/*" \
       -exec rm -rf {} + 2>/dev/null

# 4. Build to a SCRATCH output dir — never straight into dist/.
#    --noconfirm deletes the output directory first, and scanner_data/ lives
#    inside dist/Trade_Scanner_FH/. See the preservation section below.
c:/python/envs/eda-pipeline/python.exe -m PyInstaller \
    Trade_Scanner_FH.spec --clean --noconfirm --distpath dist_build

# 5. Verify the fresh bundle BEFORE it touches dist/.
ls -lh dist_build/Trade_Scanner_FH/Trade_Scanner_FH.exe   # ~25 MB stub
powershell -Command "(Get-Item dist_build/Trade_Scanner_FH/Trade_Scanner_FH.exe).VersionInfo.FileVersion"

# 6. Swap in only the two build outputs; scanner_data/ never moves.
rm -rf dist/Trade_Scanner_FH/_internal
mv dist_build/Trade_Scanner_FH/_internal          dist/Trade_Scanner_FH/_internal
mv -f dist_build/Trade_Scanner_FH/Trade_Scanner_FH.exe dist/Trade_Scanner_FH/
mv -f dist_build/Trade_Scanner_FH/Trade_Scanner_CLI.exe dist/Trade_Scanner_FH/   # v9.0.0
rm -rf dist_build

# 7. Confirm the store is untouched (compare against the count from step 0).
find dist/Trade_Scanner_FH/scanner_data -type f | wc -l
```

**Two executables (v9.0.0).** The spec has a second Analysis
(`launch_cli.py`) that builds the console program `Trade_Scanner_CLI.exe` into
the same `--onedir` folder, sharing `_internal/`; PyQt6 and the `gui` package
are excluded from it. `version_info_cli.txt` mirrors `version_info.txt`
(test-pinned). A release folder therefore holds `Trade_Scanner_FH.exe`,
`Trade_Scanner_CLI.exe` and `_internal/`, and a rebuild swaps all three while
`scanner_data/` stays put. Verify both exes' FileVersion before swapping.

### `--onedir`, and why the data directory moved

The build was `--onefile` through v5.4.0. That meant the PyInstaller
bootloader unpacked the **entire** payload to `%TEMP%\_MEIxxxxxx` on every
single launch before one line of application code ran — measured on the
v5.4.0 exe at **393 MB across 4,429 files, 8.4 s of pure extraction**,
against **0.108 s** of actual app-side startup work. Windows Defender then
real-time-scanned all 4,429 freshly written files. Because the bootloader
only removes its directory on a clean exit, abandoned `_MEI` directories
accumulated — 21 of them, 5.2 GB, on a volume with 23 GB free. That was the
whole "slow to launch and sometimes hangs" problem; the app code was never
involved.

`--onedir` has no extraction step. The exe loads from `_internal/` beside it,
so launch cost is process start plus imports.

Two consequences:

- **`scanner_data/` moved.** `config.APP_ROOT` is `Path(sys.executable).parent`
  when frozen, so the data directory is now
  `dist/Trade_Scanner_FH/scanner_data/`, not `dist/scanner_data/`. When
  migrating an existing install, **move** the directory (a same-volume rename
  — instant); never *copy* it, or the two stores diverge as each build writes
  to its own.
- **The release artifact is a folder**, so it needs zipping. See
  [Packaging a release](#packaging-a-release).

### Spec file (`Trade_Scanner_FH.spec`)

Pulls C-library DLLs from `BASE_PREFIX/Library/bin` so it works under venv or
conda, and declares explicit hidden imports for lazily-imported modules
(yfinance, lxml, keyring, openpyxl, curl_cffi, psutil, win32api, win32crypt,
finnhub). **When adding a data source that imports lazily, update
`hiddenimports`.**

**Excludes.** The build environment is shared with unrelated projects, and
their dependency closures were being swept in. `llvmlite.dll` alone was
**101.7 MB — 26% of the payload** — pulled in by `numba`, required by
`openai-whisper`. `sklearn` arrived via pyannote / pytorch-metric-learning /
neurokit2, `jedi` via ipython. None is reachable from this app. Excluding
them plus the pre-existing `matplotlib` / `tkinter` / `scipy` /
`PySide6` / `shiboken6` entries took the bundle from **4,429 files / 393 MB**
to **2,165 files / 294 MB**.

`PySide6` / `shiboken6` must stay excluded for a different reason: the shared
env carries them for sibling projects, and PyInstaller aborts at the
`hook-PySide6` stage the moment it detects two Qt bindings. This app is
PyQt6-only.

Keep `libscipy_openblas64_*.dll` — despite the name that is **numpy's** BLAS,
not scipy.

Before adding an exclude, verify it rather than assuming: block the module at
import time and confirm the package still imports, the parquet round-trip
still works, and the indicator functions still run.

### Version stamping

The single source of truth is **`trade_scanner_fh.__version__`**
(`trade_scanner_fh/__init__.py`). Two consumers mirror it:

- The window title (`Trading Scanner v{__version__}`), so screenshots and bug
  reports self-identify the build.
- The Windows VERSIONINFO resource — the spec's `version='version_info.txt'`
  embeds `version_info.txt` from the repo root. Its string fields and the
  numeric `filevers` / `prodvers` tuples all derive from `__version__`. The
  resource intentionally carries **no personal fields**.

`version_info.txt` is hand-maintained; a version bump must touch both files.
[`tests/test_version_info.py`](trade_scanner_fh/tests/test_version_info.py)
pins the sync — bump one without the other and the suite goes red.

### Packaging a release

The bundle folder contains the user's live `scanner_data/`, which holds
personal data — cookies, the SEC contact email, saved presets, scan history,
and the full local data stores. **Never zip the folder as-is.** Stage a copy
with `scanner_data/` excluded entirely; the app recreates it on first launch.

Excluded from any release archive:

| Path | Why |
|------|-----|
| `scanner_data/` (entire tree) | Cookies, SEC contact email, presets, scan history, blacklists, and the OHLCV / earnings stores |
| `**/__pycache__/`, `*.pyc` | Build noise |
| `*.log` | May contain scanned tickers |

A fresh unzip should therefore contain exactly `Trade_Scanner_FH.exe`,
`Trade_Scanner_CLI.exe` (v9.0.0) and `_internal/`.

### `scanner_data/` preservation — READ THIS BEFORE REBUILDING

Under `--onedir` this is no longer automatic, and the failure mode is total
data loss.

`PyInstaller --noconfirm` **deletes the entire output directory** before
building — and since v5.5.0 `scanner_data/` lives *inside* that directory.
A naive rebuild destroys the whole store (43,869 files at the time of
writing: every OHLCV parquet, the earnings history, cookies, the SEC contact
email, and every saved preset).

**Do not park the store and move it back.** That was the original drill and
it does not work: `firefox_zacks_profile/` holds an open directory handle even
with no Firefox process running and no file locked, so the `mv` fails
part-way — and that directory is ~76% of the store's files, so a partial move
is the worst possible outcome. It is also unnecessary.

**Build to a scratch `--distpath` and swap the two outputs in.** The store
never moves at all, so nothing can go wrong with moving it:

```bash
# 0. Record the baseline so step 3 can prove nothing was lost.
find dist/Trade_Scanner_FH/scanner_data -type f | wc -l

# 1. Build into a scratch directory (see "Build the bundle" above).
c:/python/envs/eda-pipeline/python.exe -m PyInstaller \
    Trade_Scanner_FH.spec --clean --noconfirm --distpath dist_build

# 2. Swap ONLY the exe and _internal/.
rm -rf dist/Trade_Scanner_FH/_internal
mv dist_build/Trade_Scanner_FH/_internal          dist/Trade_Scanner_FH/_internal
mv -f dist_build/Trade_Scanner_FH/Trade_Scanner_FH.exe dist/Trade_Scanner_FH/
mv -f dist_build/Trade_Scanner_FH/Trade_Scanner_CLI.exe dist/Trade_Scanner_FH/   # v9.0.0
rm -rf dist_build

# 3. Same count as step 0.
find dist/Trade_Scanner_FH/scanner_data -type f | wc -l
```

`dist_build/Trade_Scanner_FH/` right after step 1 is also the right thing to
cut a release archive from — it is provably just `Trade_Scanner_FH.exe`,
`Trade_Scanner_CLI.exe` and `_internal/`, with no user data anywhere near it.

Beyond that, a rebuild may freely delete `build/`, `__pycache__/`
directories, and the previous `_internal/`.

---

## v9 module map

v9.0.0 turned the scanner's hard-coded filter lists into a registry, moved the
scan path out of the window so it can run without one, and added the run
spec, the command line, the backtest, the score, estimate revisions and
sector / industry.

**Registry and filters** (`filters/`)

| Module | Role |
|---|---|
| `filters/spec.py` | `FilterSpec`, `Param` (incl. the `multi` name-list kind), `Check`, `ComputeContext`: the declaration every family is |
| `filters/registry.py` | Assembles the families; generates ScanParams fields, compute and stage order, Display Only flags, panel rows and categories, result columns, header tooltips, chip texts; pins the v8.2.0 orders |
| `filters/trend.py`, `gaps.py`, `volatility.py`, `volume.py`, `relative_strength.py` | The OHLCV families, v8.2.0's and Phase 3's |
| `filters/earnings_dates.py`, `earnings_current.py`, `earnings_block.py`, `quarter_series.py` | The earnings-date, current-quarter, Q-X block and quarter-series families; the point-in-time earnings slice |
| `filters/earnings_metrics.py`, `earnings_reaction.py` | Divergence, SUE, Beats N of M; Earnings Reaction % |
| `filters/revisions.py` | The five estimate-revision families (computed late, for survivors) |
| `filters/quality.py` | FCF / Net Income proxy (late, finviz snapshot) |
| `filters/sector.py` | Sector and Industry |
| `filters/finviz.py` | The 93 finviz snapshot rows, one `finviz_filters` dict |
| `filters/formatting.py` | Shared cell formatting |

**Scan path without the window**

| Module | Role |
|---|---|
| `panel_state.py` | The panel's state with no widgets: values, clamping and rounding exactly as the spin boxes do, preset migrations, `PRESET_SCHEMA_VERSION` |
| `periods.py` | The per-period loop, timeframes, latest data date and universe pre-filters (was inside the scan worker) |
| `runspec.py` | Run spec: validation from the registry, resolution (defaults → base preset → spec), `run_spec()`, outputs, `describe()` |
| `cli.py` + `launch_cli.py` | `Trade_Scanner_CLI`: scan / validate / describe / backtest |
| `tickers.py`, `lookup_core.py`, `skiplists.py`, `export_safety.py` | The ticker parser, lookup report, skip-list manager and formula neutraliser, moved out of `gui/` (re-exported from their old homes) |
| `single_instance.py` | One running app per data folder (a named mutex). 9.1.0: `hold()` (a writing command-line run takes it for its whole run) and `held_elsewhere()` (a probe that never creates it) |
| `jobs.py` (9.1.0) | Background jobs: the job list, checking a job's command, Task Scheduler through `schtasks` (one folder per data folder), the runner a task starts (`Trade_Scanner_FH.exe --run-job NAME`, branched off in `launch_scanner.py` before Qt), run records; 9.4.1: the start window's choice and starting the app (`start_choice`, `launch_app`), 72 hours for refresh tasks. 9.5.0: a job that runs after another (`follow`). 10.0.0: a scheduled refresh handed to the app, opened minimized, and watched (`hand_to_app`), the start spread over 45 minutes, renewing tasks an older version registered (`needs_sync`). 10.0.1: a job's own random start (`within`) |
| `app_show.py` (10.0.0) | A second start brings the open copy forward instead of saying it is running |
| `runfile.py` (9.2.0) | In-app run files (`.tsfh.parquet`): every column of every period, hidden ones JSON-encoded with type tags, the report and settings in the parquet metadata |
| `runs_index.py` (9.2.0) | What the Runs tab lists: discovery, grouping a run's files, ticker search, the default folders |
| `job_report.py` (9.6.0) | What the background jobs did, kept until someone has read it: the runs finished since the window was last closed, each in words (steps, counts, warnings), and the "read" marker. Qt-free |
| `job_progress.py` (9.5.0) | What a running background job is doing: its progress file, whether it is still alive (a named mutex Windows frees however the process ends), the request to stop it. Qt-free |
| `notify.py` (9.1.0) | Windows toasts without Qt (`Shell_NotifyIconW` through ctypes, the call Qt's tray icon makes) and the toast texts for scan / backtest / failure |
| `coloring.py` (moved in 9.3.0) | The colour rule engine (was `gui/coloring.py`, which stays as an alias of it): model, JSON, `default_rules()`, evaluation, and since 9.3.0 a spec's `color_rules` (`validate_spec_rules`, `spec_rules_payload`, `rules_schema`) and `paint_sheet` (cell colours on an openpyxl sheet, shared by the window's Excel export and the command line's XLSX). Qt-free, so the command line uses it |
| `anchors.py` (9.3.0) | Match-colour anchoring (moved out of `gui/widgets.py`, which re-exports it): every cell's anchor date and which cells anchor on an earnings report |

**Earnings**

| Module | Role |
|---|---|
| `earnings_history/` | The former 4,100-line module as a package: `schema`, `store`, `merge`, `eps_flags`, `disagreements`, `analytics`, `integrity`, `fills`, `migrations`; the package re-exports every name |
| `earnings_sources.py` | Source descriptors driving the Data-menu groups, skip lists, editors and fill workers |
| `earnings_series.py` (extended) | v9 adds `FiscalGrid`: quarters laid on the fiscal calendar by period end, so a quarter not yet reported is a hole, not a shift |
| `revisions_store.py`, `revisions_metrics.py`, `revisions_sweep.py` | Estimate-revision store (one parquet per ticker), the revision / forward-P/E maths with the split guard, the paced sweep |

**Scoring, backtest, sector**

| Module | Role |
|---|---|
| `scoring.py` | The composite score: rank average or z-sum, Keep top N |
| `backtest.py` | Studies: config validation, sweeps, point-in-time scans per date, outcomes, signals, outputs |
| `backtest_stats.py` | The Scorecard: block bootstrap, trimmed means, effect sizes, Holm / Romano–Wolf, the ledger, holdout, placebo band, stability, rank IC |
| `sector_industry.py` | finviz sector / industry parsing and store, overrides, the three-layer resolution |
| `refresh.py` (9.4.0) | The data refreshes without the window: every target, `daily` (the launch sequence + the weekly Finviz sweep when due), the unattended rules, the report and toast text; 10.0.0: a step that hangs is left behind, a second Zacks try |
| `price_fill.py` (10.0.0) | Days Yahoo's daily history has no prices for, filled from its quote service or hourly prices, and the note of which |
| `asks.py` (10.0.0) | When a source that had nothing for a ticker is asked again, and which tickers it still owes an answer |
| `not_covered.py` (10.0.1) | What each source had nothing for (a finished run's, or the last fill's), what helps to decide, and putting it on that source's skip list. Qt-free |
| `net.py`, `awake.py` (10.0.0) | Is the internet there, and waiting until it is back; keeping the PC awake during a refresh |
| `safe_store.py` (10.0.0) | Refusing to save over a file that couldn't be read |
| `ohlcv_update.py` (9.4.0) | The OHLCV update (moved out of the app's `UpdateWorker`, which is now QThread + it); 9.7.0: the second try at newest bars without a price; 10.0.0: failures that count as such, and filling empty days |
| `refresh_state.py` (9.4.0) | Per-data-folder refresh clock, the running refresh's status, the stop request, the hand-off requests |
| `startup_passes.py` (9.4.0) | The launch's store passes (moved out of `main()`): ACL, sector ETF re-map, raw prune, migrations, EPS flags |
| `app_prefs.py` (9.4.0) | The app's menu switches read from the registry without Qt (read only) |

**Window** (`gui/`)

| Module | Role |
|---|---|
| `gui/filter_pane.py`, `gui/filter_favorites.py` | The filter pane (chips, pills) and Favorites |
| `gui/score_dialog.py` | Score… |
| `gui/run_spec_actions.py` | Run From Spec… / Save Run Spec… |
| `gui/command_panel.py` (9.2.0) | The Command tab: history, completion, routing (scan in the window; validate in place; others as a CLI process) |
| `gui/app_runs.py` (9.2.0) | Saving every finished app run, retention, ☆ Keep, the Settings switch |
| `gui/run_view.py` (9.2.0) | Viewing a saved run in the Results tab: the banner, Load its settings, Back to live |
| `gui/runs_tab.py` (9.2.0) | The Runs tab: folders, search, previews (rendered Markdown, tables, reports, text) |
| `gui/job_watch.py` (9.2.0) | Noticing background jobs that finish while the app is open; the Open / Dismiss bar |
| `gui/jobs_tab.py` (9.1.0) | Scans → Schedule… → Background jobs: the jobs table and the add / edit form (built on first view of the tab); 9.4.0: the refresh kinds and timing notes; 9.4.1: the *Ask at the start…* box |
| `gui/report_window.py` (9.6.0) | The finished-jobs window (`Trade_Scanner_FH.exe --job-report`): its own process, one per data folder, reads `job_runs/`; Close marks the list read; 10.0.1: a button per source for its not-covered tickers |
| `gui/not_covered_dialog.py` (10.0.1) | The not-covered tickers, one tab per source, with ticks and the button that adds them to its skip list |
| `gui/skip_sync.py` (10.0.1) | The app's skip lists in memory and their files: what another window changed is taken over before a list is used or saved |
| `gui/progress_window.py` (9.5.0) | The progress window and its tray icon (`Trade_Scanner_FH.exe --job-progress`): its own process, one per data folder, reads `job_progress/` only |
| `gui/start_prompt.py` (9.4.1) | The start window of a scheduled refresh: *Run it minimized* (the default, also Esc), *Open the app* or *Cancel this run* (9.7.0), counting down 60 seconds; loaded only by the job runner |
| `gui/app_refresh.py` (9.4.0) | Data refreshes inside the open app: the hand-off poll, the refresh thread, the toast / record / reload when done; 9.5.0: starts what runs after it |
| `gui/revisions_refresh.py` | Refresh / Stop / Coverage for estimate revisions, the passer pre-pass |
| `gui/multi_pick.py`, `gui/sector_overrides.py` | The name-list picker; Set sector / industry and the overrides list |
| `gui/source_fills.py`, `gui/earnings_diagnostics.py` | Per-source fill menus and workers; the diagnostics dialogs (moved out of `main_window.py`) |

## v8 module map

| Module | Role |
|---|---|
| `gui/coloring.py` | Colour rule engine: model, JSON, `default_rules()`, vectorised evaluation, per-channel precedence (**9.3.0:** moved to the top-level `coloring.py`; this name is an alias) |
| `gui/color_rules_dialog.py` | The Color Rules editor (non-modal; Apply repaints live), the ★ Favorites menu and `ManageFavoritesDialog` |
| `gui/color_favorites.py` | **v8.0.1.** Colour-rule favorites store — named single-rule copies shared by every preset, in `scanner_data/color_rule_favorites.json` |
| `gui/flow_layout.py` | **v8.0.1.** `FlowLayout` (a row that wraps instead of forcing its parent's width; minimum = widest single item, height-for-width) and `WrappingBar` (the top control bar, search row and ribbon: wrapping, with groups so a label stays with its control) |
| `gui/lookup.py` | **v8.0.1.** Lookup mode — matching the typed list to cached symbols, the Lookup dialog, the per-ticker report (parameter changes live in `scanner.lookup_params`) |
| `gui/quarter_view.py` | **v8.1.0.** The Quarter view — `build_quarter_view` (pure: one results row → quarters × metrics + run ✓ rows, the table's colours), the window, Copy (`view_as_tsv`) and `write_quarter_view_xlsx` |
| `gui/ticker_input.py` | **v8.0.2.** `parse_ticker_list` / `strip_qualifiers` — the one parser behind every ticker-list box and the Spot Fill prompts (TradeStation columns, finviz `(HB)` tags), plus the shared dialog wording |
| `gui/hiding.py` | `HideManager` — hide / unhide rows and columns, undo stack, preset replace, indicators |

## v7 module map

Four modules were added in the v7 line. Everything else in `trade_scanner_fh/`
predates it.

| Module | Role |
|---|---|
| `finviz_snapshot.py` | Parses the quote-page snapshot grid (93 fields), owns the field taxonomy, per-field spinbox ranges and panel grouping, and the merge-never-replace store plus its write buffer |
| `finviz_snapshot_fill.py` | The paced weekly sweep (v10.0.0: attributes, estimate revisions and new quarters from one page). NOT chained into the market-open update — a full run is ~11 hours |
| `indicators.price_zscore` / volatility set | `price_zscore`, `historical_volatility`, `yang_zhang_volatility`, `atr_pct`, `hv_rank`, `hv_percentile`, `beta_vs_benchmark` |
| `earnings_series.window_values` / `series_avg` / `series_max` | Period Avg / Max over the window a series filter resolved to |

The free attribute scavenge is not a module: it lives inside
`finviz_client.fetch_earnings` (which stashes the parsed grid) and
`finviz_fill._fetch_one_ticker` (which queues it). Every earnings request
therefore refreshes that ticker's attributes at no extra cost, independently
of whether the sweep ever runs.

## Changelog

### v10.0.2 — late splits and dividends reach the older prices (2026-12)

- **A split or dividend that Yahoo reports late is applied.** The update only acted
  on one dated after the last stored day. Yahoo sends some a day or more late, for
  a day the file already has, and then everything before it stayed unconverted for
  good: ETHA had a false 3x jump on 2026-10-06, and about 1 in 9 splits since July
  went that way. Now the update compares the days it asks for again with the stored
  ones. When Yahoo's prices are off by one factor from the oldest of them on, the
  ticker's whole history is downloaded again. The log says *cached prices up to …
  are on another basis*.
- **A split that Yahoo takes back is noticed the same way** (JZ, 2026-12-24), and so
  is a history of which only the last days were converted.
- **One corrected price is not a split.** A single day counts only when a split or
  dividend explains it or its volume moved by the inverse factor. Days filled from
  another source are left out.
- **When Yahoo no longer sends the full history**, the stored days are converted
  instead of replaced.
- **The split check works in both directions.** It holds tickers out of scans whose
  prices step at a split, and only knew the step of prices converted twice. It
  now knows that of prices never converted too, also when the split's own day has
  no price or the step comes a few days before it.
- **What is already wrong is not repaired by the update itself**, because it only
  sees the last days. The check above holds most of those tickers out. Use
  `Data → Rebuild Tickers…` for them. Where Yahoo's own prices are wrong, that
  doesn't help, and they stay held out.

### v10.0.1 — not-covered tickers onto a skip list, in two clicks (2026-12)

**Who gets an earnings update** ([the whole rule](#who-gets-an-earnings-update))

- **Finviz is asked about foreign companies' shares (ADRs).** ARM, BABA, PDD,
  SHEL and about 300 more were left out of every earnings refresh, so scans had
  no earnings to filter them on. Their quarters come in dollars per ADR. The
  first refresh fetches them all, the weekly sweep keeps them up to date. Zacks
  and Finnhub still leave them out.
- **Companies no calendar follows are asked about again.** The newest report date
  anybody had was that of the last stored report, so they looked up to date for
  ever. Once the next report is more than two weeks late by the company's own
  rhythm it is asked about, up to 50 a night.
- **New quarters are counted apart from "filled"**, which only said that a source
  had data. The summary, the notification, the finished-jobs window (with the
  tickers), the app's log and its progress bars say how many tickers got a new
  quarter. The weekly sweep tells new quarters from corrected ones.

- **A report date that Nasdaq moved on is no report.** Nasdaq lists an estimated
  date, and when that passes without a report puts a new one in its place, a
  week later as a rule. The app kept the passed one as the last report: BHP
  "reported" on 2026-12-22, so Days Since ER was wrong, its latest quarter was
  empty, and it was asked about every night for three weeks. The date goes when
  Nasdaq's next calendar shows that it moved. Of 735 such dates since August, 22
  were real reports, and those keep their date once a source has their numbers. A
  date withdrawn without a new one stays, because most of those were real.

**Scheduled jobs**

- **A random start you can set.** A refresh has started up to 45 minutes after its
  time since 10.0.0. Now each job has its own number of minutes (0 to 720): *Random
  start within* in the form, `--within MIN` on the command line. Scans and
  backtests can have one too. The jobs' list shows from when to when, and says
  *any moment, by 01:00* while a start is still to come. The notes about bad times of
  day count it. See [Scheduled jobs and toasts](#scheduled-jobs-and-toasts-v910).

**Skip lists**

- **A button per source in the finished-jobs window**, such as *Zacks: 142 not
  covered…*, and the same list in the app under **Data → Not-Covered Tickers…**.
  Tick the tickers that belong on that source's own skip list and add them; the
  other sources, prices and scans keep them. Those without prices can go on the
  ticker blacklist, after a question. See
  [Not-covered tickers](#not-covered-tickers-1001).
- **A company that does report is listed, not ticked**, because a source can be
  missing it for a few days.
- **What you add by hand stays there.** Tickers you typed into a skip list were
  filed as "unknown", and since 10.0.0 a refresh could ask about them again.
- The app takes over what the finished-jobs window changed while it is open. It
  used to write its own copy of a list back.
- A run's report names every ticker a source doesn't cover (`not_covered`), not
  only the first 25 of each kind.

**Fixes**

- **Zacks writes BRK-B as BRK.B.** It was asked for BRK-B and said it didn't know
  it, for every share class. The ones that went on the skip list that way are
  asked about once more.
- **The progress window could close itself in the middle of a job**, when it
  looked at its file at the moment that was being replaced. The job itself went
  on. It looks again now, and closes only after 5 looks without a job.

### v10.0.0 — refreshes that arrive, in the app, minimized (2026-12)

Refresh reliability, from reading every night's log since the scheduled refresh
exists and an audit of the whole refresh code.

**Scheduled refreshes**

- **They run in the app.** The job opens it minimized, or uses the open one, and
  leaves it open. The app then starts nothing of its own and asks nothing at its
  launch. The job watches: if the app doesn't come up or ends on the way, the job
  does the refresh itself. Scans and backtests still run without the app. See
  [Data refreshes without the app](#data-refreshes-without-the-app-940).
- **The start is spread over 45 minutes**, so no site is asked at the same time
  every night. Jobs you already have get this the first time the app opens.
- **Starting the app while it is minimized** brings that copy up. Closing it
  during a refresh asks first.
- **The start window** offers *Run it minimized*, *Open the app* and *Cancel this
  run*.

**Zacks**

- **A symbol Zacks doesn't know was taken for a block.** Zacks sends such a
  request to its search page, which is behind its bot check. Five in a row
  stopped the fill, and new cookies never helped. They are now recognised, and
  a refusal counts as a block only when AAPL is refused as well.
- Firefox, which gets the cookies, loads Zacks' own content only. One full page
  load could use up the connections a network allows a PC for a minute or two.
- Zacks runs after Finviz, asks for companies it has quarters of first, tries once
  more the same night when it had to stop, and starts the next night with what
  it still owes.
- 85 liquid tickers were never asked for, because an unclear page had put them on
  the skip list. Such entries are asked again now.

**Prices**

- **A failed request counted as an update.** Without internet a test update of 8
  tickers said "8 updated, 0 errors". It is a failure now, is asked again, and an
  update with too many of them isn't marked done.
- **Days without prices are filled** from Yahoo's quote service (the newest
  session) or hourly prices (older days) until its own daily prices arrive. They
  used to stay empty for good after 5 days.
- A scheduled refresh tests a few tickers before the two-hour download and does
  the calendar and earnings first when Yahoo has no prices yet.

**Earnings**

- **A passed report date makes a stock due**, whichever calendar it came from. When
  the Nasdaq calendar lost a report, its quarter was never looked for again.
- **One empty answer no longer skip-lists a company** for 90 days. A new listing or
  a company that reports is asked again after 1, 3, 7 and 14 days.
- **One weekly Finviz sweep instead of two**: attributes, estimate revisions and new
  quarters come from one page per ticker. It is done only when it went through.

**Reliability**

- A lost connection is waited for, up to 6 hours, instead of failing every ticker
  that is left.
- A file that couldn't be read is never replaced by the new rows alone.
- A ticker-list source that can't be read keeps its tickers and is tried again the
  next day; about 3,100 used to drop out for a week when the SEC's file failed.
  The ticker NA (Nano Labs) is no longer read as "no value".
- A step that gives no sign of life for an hour is left behind, the PC stays awake
  while a refresh runs, and *Cancel* works during every pause (it could take half
  an hour at Finviz).

### v9.7.2 — Nasdaq answers again, and a silent Zacks is reported (2026-12)

Found by the first weekly audit of the nightly refresh.

- **The Nasdaq earnings calendar works again.** The app sent the headers of the
  `finance-calendars` package, whose browser name is a 2020 Chrome on Linux.
  From the night of 2026-12-17 Nasdaq took such requests and never answered,
  so every sweep failed and the report dates froze, while nasdaq.com opened in
  a browser on the same PC. The calendar now goes out with the same browser
  profile as the Zacks requests, and the warning says how the requests failed.
- **A Zacks fill that gets no answers stops.** One night Zacks's bot protection
  held this PC for half an hour: 78 of 94 tickers timed out, 20 seconds each,
  and the step said *ok*. A timeout isn't a block, so the fill never paused.
  Now 5 tickers in a row without an answer get one new connection; if that
  doesn't help, Zacks stops and the warning says how many tickers are left.
  A fill where 5 or more tickers and 20% or more of them got no answer is a
  warning as well, not only one where Zacks answered for none.
- **Zacks requests name one browser.** They said Chrome 131 on macOS and Chrome
  127 on Windows at once; the browser profile's own headers go out alone now.
  Cookies older than 20 minutes are renewed before the first request instead of
  after 5 blocked ones, and the Zacks Firefox profile keeps no page cache (it
  had grown to almost 1 GB).
- **A price history that starts too late is completed.** Yahoo first serves a
  ticker under a new symbol with a few days and adds its older years later; the
  gap repair only looked between a file's first and last day, so such a file
  stayed short. After the price update, up to 200 trading tickers whose file
  starts later than the reference's are asked for the days before it (liquid
  ones first, each again after 90 days). With 5 or more such days the ticker is
  rebuilt, and the rebuild is kept only if no stored day with a price is missing.
- **Small holes no longer hide.** The gap repair compares a file's row count
  with the reference ticker's sessions. Right after SPY's file was trimmed to
  five years, older files kept a few months SPY no longer had, and those rows
  hid their real holes (34 trading tickers, 102 days here). A file that starts
  before the reference is now counted only inside the reference's window.
- **Finviz "not found" tickers are asked again.** The attribute skip list never
  re-checked an entry, so a ticker finviz lacked for a day kept its attributes
  frozen. A weekly refresh now asks again for up to 300 of them (listed, still
  trading, listed for 90+ days); found ones leave the list.
- **The weekly ticker-list refresh can't miss by seconds.** It was due after 7 × 24
  hours, and a nightly run that reached it a few seconds earlier than the week
  before skipped it for another day; it counts calendar days now, like the
  weekly sweeps.

### v9.7.1 — price histories are kept, and weekly sweeps are complete (2026-12)

- **A short answer never replaces a price history.** Once a ticker stops trading
  or changes its symbol, Yahoo serves only its last day or so. Three things
  download a ticker's whole history again and wrote that over the stored one:
  the nightly gap repair, the re-download after a split or dividend, and
  `Data → Rebuild Tickers…`. Over two weeks this cut 35 tickers here from up to
  five years to a few days; scans of tickers that trade normally weren't
  affected, charts and backtests of the others were. Now an answer with less
  than 80% of the stored days that have a price is refused, and the update's
  last line says how many tickers kept their history. After a split or
  dividend the stored prices are moved to the new price basis, by the factor of
  the days both answers have; without such a day nothing is written. If a
  history was already cut and the ticker still trades, try
  `Data → Rebuild Tickers…`: Yahoo can have its older years again later. For a
  ticker that stopped trading, a copy of `scanner_data/ohlcv/` from before is
  the only source.
- **A weekly sweep takes every ticker.** The Finviz attribute and estimate
  revision sweeps come due after 7 calendar days but took only tickers fetched
  more than 7 × 24 hours ago. A sweep takes most of a day, so the next one,
  starting at the same hour a week later, found nearly all of them a few hours
  too young, and still counted as done. They take everything older than 5 days
  now, in the app too.
- A refresh that was stopped no longer says *earnings none due* when it never
  looked.

### v9.7.0 — scheduled refreshes repair empty prices, and can be cancelled (2026-12)

- **Empty prices are fetched again.** A nightly update got more than half of a
  session without prices from Yahoo, which had them an hour later, before the
  job had even finished. Nothing asked again: a bar counted as current by its
  date alone, so the gap stayed until the night after the next session (over a
  weekend, until Monday night). Now an empty newest bar counts as missing; an
  update tries such tickers once more at its end; a background job goes on
  testing for up to 3 hours; and the launch update runs for them though no new
  session has closed. See
  [Data refreshes without the app](#data-refreshes-without-the-app-940).
- **Cancel this run.** The window a scheduled refresh asks with has a third
  button: nothing is updated this time, the jobs that run after it are skipped
  (the window names them), and the next scheduled run goes ahead. Closing the
  window still means *Run in the background*.
- **The Nasdaq calendar sweep gives up after 5 days in a row it can't read.**
  With Nasdaq not answering, it used to fail all ~129 days one by one, about a
  minute each. It isn't marked done, so the next refresh tries again. A sweep
  that ends early no longer records an older report as a ticker's last one.
- **A scheduled refresh now does and says what the app does.** Comparing the
  two step by step turned up:
  - the per-ticker failure reports (*Show Last Zacks / Finviz Failures*) were
    never written by a scheduled refresh; they are, and the finished-jobs
    window says why tickers failed (`zacks: 6 errors - 5 HTTP 4xx (…)`);
  - a weekly sweep that finviz throttled and the app would call *ABORTED* got
    a tick; it is a warning now;
  - one ticker's error marked the whole estimate-revisions sweep, and so the
    job, as failed (the app's log said so too);
  - a Zacks fill that crashed didn't take the report dates of what it had
    already saved.
- **An update that gave up isn't done.** A price update stopped by Yahoo's rate
  limit says it will retry the rest at the next launch, but was recorded as
  complete, so the next launch skipped it. The same went for one that crashed
  in the app. Neither is marked done anymore.

### v9.6.0 — a finished-jobs window, and the empty-price check fixed (2026-12)

- **The finished-jobs window.** When the last background job ends (the end of
  a chain, a job on its own, or a refresh the open app ran for a job), one
  window lists every job and step since you last closed it, with the result,
  the counts, warnings, failures, stops and the time taken. It stays until
  you close it; a job that ends while it is open is added. The toasts stay.
  See [When the last job ends](#when-the-last-job-ends-960).
- **The empty-price check judged the wrong day after midnight.** A nightly
  update runs past midnight, and a ticker going ex-dividend (or splitting)
  that day came back with a price-less row dated that day. The check judged
  the newest date it saw, found a handful of tickers there and stayed silent,
  while the session the update was for had come back almost entirely without
  prices. It now judges the session the update aimed for, and such rows are
  no longer saved (they also made those tickers look up to date, so the next
  update skipped them). The split / dividend re-anchor still happens. A deep
  refresh is judged the same way; what it writes is unchanged.
- **An empty bar is repaired by the next update even when its volume came
  back lower.** The guard that keeps a settled bar from being replaced by a
  provisional re-send also protected an empty bar whose provisional volume was
  higher, night after night.
- **The refresh log says what the check found** (`Last-bar health: …`); in a
  background refresh that line used to be dropped. The OHLCV step of a
  refresh's report carries the same numbers (`last_bar`).
- A refresh the open app runs for a job keeps its whole report beside the run
  record, as a background run does.

### v9.5.0 — watch, chain and trust your background jobs (2026-12)

- **The progress window.** Every schedulable command reports while it runs as
  a background job: a refresh its steps and ticker counts, a scan its periods,
  a backtest its scans. One window shows them all, with the time left in the
  step, Stop and Open log. It starts in the tray (on screen only when you have
  just clicked *Run in the background*); closing it leaves the jobs running.
  See [Watching a job run](#watching-a-job-run-950).
- **Jobs that run after another one.** `schedule add NAME --after JOB …`, or
  *After another job has finished* in the form: a scan when the daily refresh
  is done. It starts once all of the first job has ended, is skipped when that
  job failed or was stopped (the toast says so), and works when the open app
  did the refresh. See [Scheduled jobs and toasts](#scheduled-jobs-and-toasts-v910).
- **Zacks gets new cookies by itself, in scheduled refreshes too.** A
  scheduled refresh used to stop Zacks at the first bot check, so it lost
  Zacks as soon as the saved cookies were stale. In the app, Firefox opened
  over everything and was left for you to close. Now Firefox works out of
  sight, the cookies are tried with one real request, and it closes by itself;
  the window comes up only when the page needs you. See
  [Cookie acquisition flow](#cookie-acquisition-flow-firefox).
- **The last few blocked tickers of a Zacks fill are no longer lost.** New
  cookies were asked for only after five blocks in a row: with fewer tickers
  due, or near the end of a fill, they just failed.
- **A Zacks step that got no answer for any ticker** is reported as a warning;
  it used to end as "ok".
- **Set Cookie Browser Monitor** saved a position beside every monitor on a
  display with scaling. Fixed; an old pin is recognised.
- **Stop for background scans and backtests** (refreshes had `refresh stop`).
  A stopped scan writes no results, so the last file stays; a stopped
  backtest keeps its finished scans. Both exit with the new code **5**.
- **"Running now"** in the Background jobs tab (Last run) with **Show
  progress…**, in `schedule list`, and `schedule progress [--window]`. The
  app's "a data refresh is running" message offers **Show its progress**.
- **The price update's count moves every second** or so (it was every 200
  tickers, about 100 seconds), in `refresh status` too. Two earnings sources
  running at once are counted together instead of taking turns.
- **After stopping a weekly sweep** the app's message now says the rest waits
  for the next weekly one; it used to say the next refresh picks it up.
- The start window of a scheduled refresh opens faster: it no longer loads
  the whole app first.

### v9.4.1 — a scheduled refresh asks before it starts (2026-12)

- **Run in the background, or open the app?** When a scheduled refresh starts
  and the app is closed, a small window asks; after 60 seconds it runs in the
  background. *Open the app* starts the app instead, whose launch does the same
  update. `--no-prompt` (or the form's *Ask at the start…* box) turns it off
  for a job; a typed `refresh` never asks; with the app open the app runs it.
- **Refresh jobs may run up to 72 hours** in Task Scheduler (24 before). A
  first daily refresh with both weekly finviz sweeps due can take ~21–25 hours.
  A refresh job added with 9.4.0 keeps 24 hours until it is registered again
  (`schedule sync`, or edit and save it).

### v9.4.0 — data refreshes from the command line and on a schedule, report-date and split fixes (2026-12)

- **`Trade_Scanner_CLI refresh`.** Every data refresh the app's Data menu has,
  without the window: `daily` (what the app does at launch, plus the two weekly
  finviz sweeps when due), `universe`, `ohlcv` (`--deep N`, `--missing-only`,
  `--tickers`), `splits`, `nasdaq`, `yahoo-dates`, `earnings`, `zacks` /
  `finviz` / `finnhub`, `reconcile`, `sector-map`, `attributes`, `revisions`;
  `status` and `stop`. Where the app would ask, a refresh decides: a
  bulk-sized earnings refresh is skipped (`--allow-bulk`); a Zacks block stops
  Zacks only. See [Data refreshes without the app](#data-refreshes-without-the-app-940).
- **Scheduled refreshes with toasts.** `refresh` can be a background job;
  `schedule daily-refresh --at HH:MM` is the shortcut, also in the app's
  Background jobs form. Times before 17:00 New York on a weekday, or in Yahoo's
  20:00–21:20 null-bar window, get a note.
- **The open app runs a scheduled refresh** that finds it open (hand-off), and
  the Command tab runs `refresh …` in the app. Opening the app while a refresh
  runs offers **Stop it and open the app**.
- **One refresh clock per data folder** (`refresh_state.json`), shared by the
  app and the command line.
- **The daily Nasdaq sweep is marked done again** (it never was since 9.0.0).
  Nasdaq publishes about eight weeks ahead and answers "no data" for later
  dates; those ~25 days counted as failures, so every launch re-ran the
  7-minute sweep and logged FAILED. A day not yet published is no longer a
  failure, and the request has a 30-second timeout and one retry.
- **Days Since ER and the quarter's data describe the same report.** Where the
  calendar and the history disagree, the newest real history report decides
  when it is the same report (dates up to 3 days apart: 89 tickers on the
  2026-12-06 store) or a newer quarter the calendar missed (130). See
  [Which report is the last one](#which-report-is-the-last-one-940).
- **Estimate revisions across a forward split have a value.** finviz's partial
  restatement is undone from the mean itself, so an EPS revision near a
  whole-number forward split is no longer N/A and doesn't look past a
  backdated End; reverse splits and spin-offs keep the guard.
- Internal: the OHLCV update moved to `ohlcv_update.py`, the launch's store
  passes to `startup_passes.py`; the app's behaviour is unchanged.

### v9.3.0 — colour rules in specs, custom backtest lookbacks, point-in-time fixes (2026-12)

- **Colour rules in run specs.** A top-level `color_rules` (a list of rules,
  `{"version": 2, "rules": [...]}`, or `"default"`) **replaces** the base
  preset's colour rules; left out, the base preset's rules (or the built-in
  ones) apply. The format is exactly what a preset file stores, so rules made
  in the Color Rules dialog can be copied into a spec. Checked strictly;
  `describe` lists the format and the built-in rules. Applying a spec sets the
  window's rules, and *Save Run Spec* includes the window's rules when they
  are not the built-in ones. The command line's **XLSX** results are now
  coloured by the run's rules (as the app's Excel export is); CSV, parquet and
  JSON are unchanged. Colour rules never change a scan and are not part of the
  backtest cache key.
- **Saved runs keep their colours.** Run files (the app's saved runs,
  Command-tab outputs, `--styled`) store the colour rules they were painted
  with, and the saved-run view paints with them without changing the
  window's rules. Files from 9.2.0 show with the window's rules, as before.
- **Custom lookbacks.** `window.lookback_days: N` (1..1825) is a window of the
  N calendar days ending at End, counted as the timeframe buttons are (30 =
  1M), labelled `ND`. A backtest variant may use it instead of a timeframe;
  its window moves with each as-of date, and a sweep can vary it.
- **Fixed: a report filed after the close on a past End counted as known at
  that day's close** (look-ahead in backtests and backdated scans). When the
  store has a bar after End, a report dated End now counts only when filed
  before the open; Close / Market / Unknown count from the next session. A
  live scan still reads every stored report. Backdated results can move.
  Compared with 9.2.0 on a frozen copy of the data (16 scans, live and three
  backdated Ends), every live scan was identical; every backdated change was a
  stock with a report dated on that End and not filed before the open (76 by
  their history rows, 12 by a calendar date with no time), plus the scores,
  not the picks, of one ranked scan that ranks stocks against them.
- **Fixed: Days Until ER / Days Until ER (Max) were labelled point-in-time.**
  They are hindsight on a backdated scan (the report that actually came next);
  `describe`, the scan report's `non_point_in_time` and the row tooltips now
  say so (`describe` adds `point_in_time_note` to every family). The backtest
  already refused them without `allow_non_pit`.
- **Fixed: the Command tab's `scan --out` wrote a cut-down report** (no
  funnel, notes, warnings, timings, store counts or lookup section, and
  `started` was the time the file was written). Runs made in the window now
  write the command line's report, built by the same function, with
  `started` recorded when the scan begins, plus `name` and `source`; saved
  app runs carry the same report, so the Runs tab shows their funnel.
- Under the hood: the colour engine moved from `gui/coloring.py` to the
  top-level `coloring.py` (the old name is an alias), and the match-colour
  anchor helpers from `gui/widgets.py` to the Qt-free `anchors.py`, so the
  command line can colour results.

### v9.2.0 — the Command tab, saved runs and the Runs tab (2026-12)

- **Command tab** beside the Log: the command-line commands inside the app,
  with history and completion. A typed `scan` runs through the window's own
  scan path (the filters and results show what ran, Chg and history update,
  and `--out` / `--styled` / `--toast` still write what the command line
  would). `validate` runs in place; `backtest`, `describe` and `schedule` run
  as a separate process with streamed progress and Stop.
- **Saved runs:** every scan or lookup that finishes in the app is saved to
  `app_runs/` beside `scanner_data/` as an in-app run file (`runfile.py`):
  every column, hidden styling columns included, and the settings. Newest 300
  runs or 5 GB; ☆ Keep; a Settings switch. `scan --styled` (and a box in the
  Background jobs form) writes one beside command-line results.
- **Runs tab** beside Results: the app's runs, every background job's output
  folder and folders you add; search by name, folder or ticker. Saved runs
  reopen in the Results tab **cell for cell as they looked** (pinned by a
  test that compares every cell's text, colours, fonts and tooltips) under a
  "Viewing a saved run" banner with *Load its settings* / *Back to live
  results*; backtest folders render their `summary.md`; results files show as
  tables; reports as readable pages.
- **Background jobs** that finish while the app is open show an Open /
  Dismiss bar (or open by themselves when the window is idle, if you switch
  that on).
- Under the hood: the scan display code was moved out of the scan-done handler
  into one method that both a live scan and a reopened run use.
- Repository cleanup: removed the unused `scan8.png`, the original
  `earnings-filters-spec.md` (its rules are in the README's quarter-series
  section), five one-off diagnostic scripts from `trade_scanner_fh/tests/`,
  and the `trade_scanner_fh/tools/` helpers (`hotkey_probe.py`,
  `set_zacks_cookies.py`; the app refreshes Zacks cookies itself).

### v9.1.0 — scheduled jobs and toasts from the command line, store guards (2026-12)

**Scheduled jobs for anything the command line runs.**

- `Trade_Scanner_CLI schedule add|list|remove|enable|disable|run|runs|sync`
  registers a job with Windows Task Scheduler, so it runs whether or not the
  app is open (while you are logged on). A task starts
  `Trade_Scanner_FH.exe --run-job NAME`, which runs the command with no
  window, beside an open app if need be.
- Every run shows a toast and keeps a record, a log and the command's output
  in `scanner_data/job_runs/`.
- `Scans → Schedule…` gains a **Background jobs** tab that manages the same
  jobs; the in-app scheduler is unchanged.
- One Task Scheduler folder per data folder. The app re-points its jobs at
  itself if its folder moved.
- See [Scheduled jobs and toasts](#scheduled-jobs-and-toasts-v910).

**Command line.**

- `--toast` (and `--label`) on `scan` and `backtest`: a Windows
  notification with the result, made without Qt.
- `scan --preset NAME` runs a saved preset as it stands, with no spec file.
- A run report's periods list their tickers (`symbols`) and the ones `new`
  since the previous run that wrote the same report file.
- **Fix:** `--allow-writes` now takes the app's one-copy guard for the
  whole run. It is refused (exit 3) while the app is open on the same data
  folder, and the app cannot open halfway through it; before, both could
  write estimate revisions at once. `validate` reports
  `writes_blocked_by_open_app`.

**Store guards** (both changes to what is stored, signed off before they were
built).

- **Earnings rows whose quarter ends after its report date** are refused on
  every save, from any source, and at Finnhub ingest.
  - The cause, measured in the raw Finnhub captures: for a few weeks after a
    company with a non-calendar fiscal year reports, Finnhub's own `period`
    is its fiscal label read as a calendar quarter. STE's quarter to
    September 2026 came back as June 2027. Finnhub corrects it later.
  - Such a row sat in a slot no scan could use, so that ticker's newest
    quarter read as missing.
  - A one-time launch pass removes the ones already stored. It first copies
    the store to `earnings_history.parquet.pre_impossible_periods_v1` and
    lists every removed row in `impossible_period_rows_removed_v1.csv`. YoY is
    recomputed only for the affected tickers.
  - On the author's store that was 22 rows: 12 from Finnhub (8 of them
    duplicates of a quarter Zacks or finviz already held) and 10 old finviz /
    Zacks one-offs, such as a 2025 quarter with a 2017 report date.
- **Price bars with a close at or below zero** are not written. Measured on
  a 2026-11-06 store: 77 tickers carried negative closes (PADEF and junk
  foreign OTC listings) and 5 carried zero closes.
  - Incoming bars only: a cached file is never shrunk.
  - No upper bound was added. Eleven tickers have closes above 1e9, but
    eight of them are real serial reverse-splitters (BINI, WHLR, ADTX…) whose
    adjusted history is legitimately enormous.

### v9.0.0 — filter registry, command line, backtest with a Scorecard, score, estimate revisions, sector / industry (2026-12)

A release in twelve phases, each proved against a frozen copy of the store: a
golden-master capture of every preset × window (44 runs, about 100 million
cells) compared cell by cell with v8.2.0, so every change to an existing
result was listed and explained before it was accepted.

**Under the hood**

- **Declarative filter registry** (`filters/`). Every family is one
  `FilterSpec`; ScanParams, the compute loop, the funnel, Display Only, the
  panel rows, result columns and header tooltips are generated from it, with
  v8.2.0's orders pinned. `scanner.py` 3,386 → about 1,500 lines. No
  behaviour change (0 differences in 91.5 million cells).
- `earnings_history` became a package; earnings sources are descriptors that
  drive the Data menu, skip lists and fill workers; the Zacks fill runs on the
  shared fill loop.
- The scan path no longer lives in the window (`panel_state`, `periods`), so
  the command line runs the window's exact scan.

**Fixes**

- The daily Nasdaq sweep is marked done only when it succeeded; a failed
  sweep runs again next launch.
- One running app per data folder (two copies launched together had raced
  each other's earnings saves).
- A bounded daily Yahoo earnings-date refresh after the Nasdaq sweep.
- Hole repair in price history takes actively traded names first.
- finviz's next earnings date is used when no forward row exists.
- Current-quarter columns go blank when the calendar shows a report newer than
  any captured quarter.
- RS vs Sector gets a value in Display Only; Earnings Dates Display Only reads
  the same columns as its filter; HV Percentile no longer counts float noise as
  "lower".
- Fill loop: a deferred save keeps its batch and the raw capture; a resumed
  Zacks block retries its whole window.
- Point-in-time: YoY no longer divides by a prior-year quarter reported after
  the scan's End, and a later real report no longer hides the proxy dates
  that were all a backdated scan could know.

**New filter families** (all off by default; see
[Filter families added in v9.0.0](#filter-families-added-in-v900)): Range %,
Range Stair, Position in Base, BBW Percentile, ADX, RS Line near High,
Up / Down Volume, Earnings Reaction %, EPS- and Revenue-Price Divergence, SUE
(EPS / Revenue), Beats N of last M, four Estimate Revision families, Forward
P/E Compression, FCF / Net Income proxy, Sector, Industry. Analyst estimates as
display columns.

**Estimate revisions.** finviz's consensus history is stored per ticker
(`estimate_revisions/`), refreshed by a paced sweep with a weekly offer, by
every finviz earnings fetch, and optionally for a scan's passers.

**Composite score.** Rank average or z-sum over chosen factors, Keep top N,
Rank / Score columns, Score… dialog, saved per preset (preset schema 7 → 8).

**Run spec and command line.** `Trade_Scanner_CLI.exe` (scan, validate,
describe, backtest), strict validation with suggestions, JSON reports, exit
codes, `run_spec()` for Python, and Run From Spec… / Save Run Spec… in the
window. See [Command line](#command-line-automation-and-working-with-an-llm).

**Backtest.** Point-in-time scans at past dates, outcomes, base rates,
placebo, quintiles, caching and resume; the **Scorecard** with trimmed means,
probability of superiority, median shift, block-bootstrap intervals, Holm and
Romano–Wolf corrections, a cross-study ledger, and optional holdout, placebo
band, edge ratio, stability, rank IC and parameter sweeps. See
[Backtesting](#backtesting-v900).

**Window.** The filter pane: active-filter chips, category pills, Favorites,
a Spec button, a theme that replaced about 500 per-widget stylesheets. Hovering
a new filter row explains what it measures.

**Sector and industry.** finviz's sector and industry from pages the app
already downloads (finviz wins over the sector map), your own overrides
(in-app or CSV; a standard sector moves the RS ETF, a custom group does not),
Sector and Industry filters with a searchable picker. One attribute refresh
fills industry for the whole universe; the revisions sweep fills it too.

**Presets.** `v9 growth-quiet ranked` and `v9 growth-quiet strict` are added to
`presets/` (never overwriting a preset of the same name). See
[Presets shipped with v9.0.0](#presets-shipped-with-v900).

**Store.** New files only: `estimate_revisions/`, `sector_industry.parquet`,
`sector_overrides.csv` (yours), `filter_favorites.json`. No existing file's
schema or contents were changed by the upgrade.

### v8.2.0 — RS Scan Window, P/S columns N/A without a split, Q-1 Dates Only, V tooltips, plain-English reconcile (2026-10-18)

**Q-1 Dates Only.** A button beside Hide Q Columns' Show All hides every Q-X
Date column except Q-1's (EPS and Rev) in one click, and a second click brings
them back. Built as a hide type ("Q-X Dates except Q-1") so it covers any
number of quarters, saves with the preset and is cleared by Show All. See
[Earnings date columns and hover tooltips](#earnings-date-columns-and-hover-tooltips-v802).

**The V columns explain themselves.** Hovering a V header (Accel … V, Consec
YoY … Grw V) explains that it is the metric in the run's first (oldest) and
last (newest) quarter and what rule the run follows; hovering a V cell says the
same in one line above the run's dates.

**The reconcile counts read as plain English.** After every earnings-dates
reconcile the log said `z=…, y=…, aug=…`; it now says how many tickers got
their dates from past earnings reports (Finviz / Zacks / Finnhub), how many
from the earnings calendars (Nasdaq / Yahoo), and how many used both. The
Data-menu Reconcile action reports the same wording (in the status bar — the
log line already reaches the log panel, so it is no longer printed twice). The
counters themselves are unchanged.

Smoke-tested with a real window on a scratch copy of the store (600 tickers,
Beats + Growth + Accelerating rows on): Q-1 Dates Only removed exactly the 38
Q-2+ date columns and a second click restored the identical layout; the
Quarter view kept all 20 quarter dates; every V header and cell carried its
explanation; a full reconcile reported 7,306 tickers in the new wording, once.
Eleven deliberate mutations of these changes were all caught. The button sits
outside the Hide Q Columns group: inside it, the group (which never wraps)
widened the window's minimum by ~170 px and broke the 1,080 px fit.

**Each RS row gains a Scan Window box.** RS vs S&P 500, RS vs NASDAQ and RS
vs Sector ETF each have a `Scan Window` checkbox next to Days. Ticked, the row
measures relative strength over the scan's own Start → End range — the same
base bar as `% Gain` — and Days is greyed out and unused. Saved in presets; a
preset written before the box existed loads with it unticked. A filtering RS
row says so in the funnel (`RS S&P >= 1.0 (scan window)`).

**`% Gain P/S`, `P/S Start` and `RS S&P P/S` are N/A unless a split falls
inside their window.** They used to fall back to the un-anchored figure, so
every ticker showed a number. `RS S&P P/S` was also handed the whole price
history, so a split of ANY age anchored it: on the 2026-10-16 store, 1,890
tickers showed an RS S&P P/S measured from a split outside the 20-day lookback
(e.g. ABEO from a 2022 split, next to a 20-day RS S&P). It now uses its row's
window — the last Days bars, or the scan window when the box is ticked — and
`% Gain P/S` uses the scan window as before. An ex-date on the window's first
bar now counts as inside it (the anchor skips that bar, which is the one that
can still be quoted on the old basis — WCUFF's zero-volume 0.148 print).

`RS S&P`, `RS Nas`, `RS Sec` and `% Gain` are unchanged with the box unticked.
Smoke-tested on a scratch copy of the store (14,880 tickers, 3M / 1Y windows):
every non-P/S cell identical to v8.1.0 (206,822 cells); every RS and P/S cell
equal to an independent recomputation from the prices across five scans
(lookback and Scan Window, 1W / 3M / 1Y); the real panel → scan → table path
renders `N/A` for tickers without a split. Twelve deliberate mutations of the
change were all caught by the tests.

### v8.1.0 — Quarter view (2026-10-04)

**Double-click a ticker to read its quarters across time.** A new window per
double-click shows that ticker's quarters as columns (report date and fiscal
quarter in each header) and the per-quarter metrics in the scan as rows, with
a ✓ row per Beats / Growth / Accelerating filter under the quarters its run
counted. Quarters ignore hiding; metrics follow it (a metric is dropped when
its Hide Q type is ticked or every quarter of it is hidden). Colours are the
table's own — reused from the render rather than re-evaluated, because the
date-match rule's palette depends on which columns are visible, so a second
evaluation could have coloured a visible cell differently. Copy and Export to
Excel (one sheet, real numbers and dates, colours optional) are on the window.
See [Quarter view](#quarter-view-v810).

Contained by design: `gui/quarter_view.py` is new; the table only gained a
double-click signal (plain left button, no modifiers, never mid-render), a
row-snapshot accessor and a kept copy of the colours it computed. The scan,
the stores and every existing table behaviour are unchanged. Smoke-tested on
599 real tickers from a scratch copy of the store with Beats, Growth,
Accelerating and Current rows on: every view's quarters were the ticker's own,
all 45,680 metric cells equalled the row's values, every ✓ row matched its
run, colours matched the table cell for cell (12,626 coloured), and 25
exported sheets read back identical; about 2 ms to build a view.

### v8.0.2 — paste TradeStation columns and finviz lists, one quarter depth, new columns on the right, earnings date columns and hover tooltips (2026-10-04)

**Every ticker-list box now reads a TradeStation column and drops finviz
tags.** The ten ticker-list boxes split their text in different ways — some
on commas only, some on commas and newlines, Lookup on commas, newlines,
spaces and semicolons — and every one kept a finviz qualifier as part of the symbol, so
`AGL(HB)` (hard to borrow) went to TradeStation, to Rebuild, or into Lookup's
"not in the OHLCV cache" list as a ticker called `AGL(HB)`. They now share one
parser (`gui/ticker_input.py`): commas, semicolons, newlines, tabs and spaces
all separate, anything in parentheses is dropped, case and a leading `$` are
normalised and duplicates removed. The four single-ticker Spot Fill prompts
drop a pasted tag too. See [Pasting ticker lists](#pasting-ticker-lists-v802).

**A column pasted into the Blacklist or Greylist editor blacklisted nothing.**
Those two boxes split on commas only, so a one-per-line paste became a single
entry with newlines inside it: none of the tickers was skipped, and the
newline broke the one-line shape of `blacklist.txt` / `greylist.txt`. Fixed by
the shared parser; the test pins the file staying on one line.

Checked against the live store before shipping: no universe, cache, blacklist
or skip-list symbol contains a parenthesis or whitespace or starts with `$`,
so pressing OK on an unedited editor cannot change a stored list; `$` and `^`
inside symbols (`ABR$D`, `AIIA^`) are kept.

**One quarter depth for the whole table.** Each quarter filter drew its own
Q Cap's worth of Q-X blocks on its own side, and "no cap" meant 20 blocks on a
beats row but only back to the run's oldest counted quarter on a growth row —
so how deep the table went depended on which filter asked. Now, the user's
rule: with several quarter filters on (display-only included, all eight rows
with a Q Cap), the **highest** cap sets how many quarters are shown, 0 (no
cap) beats any number, at most 20, and the EPS and Rev blocks share the count.
Display only: each filter still counts over its own cap (pinned by a test in
which a 2-quarter beats streak stays 2 beside 6 blocks where the uncapped
streak is 6). Of the user's six presets only `EPS YoY` changes — its uncapped
display-only Rev Growth row now widens both sides to 20.

**New filters' columns go to the right.** After a scan, columns whose filter
was just switched on were put at the far LEFT of a dragged layout, or — with
no dragged layout — at their panel row's slot, often mid-table. Now they go to
the right of everything already shown; switched-off filters' columns drop out;
extra quarter blocks on a side already shown extend that run (Q-5 after Q-4).
Also fixed on the way: a scan with no results reduced a dragged layout to the
four always-visible columns.

**A date column for every earnings filter, hidden unless it is a beats
row's.** The accelerating rows had no date at all (their Span is the fiscal
quarter, not the report date), and Last Report Date vanished whenever Q-X
blocks were drawn. Now each YoY Growth and Accelerating row produces a Start
/ End report-date pair for its run, and the Current rows always produce Last
Report Date. Following the user's rule, all of them are hidden by default,
each with its own Hide Q Columns tick, while the beats rows' Q-X Dates stay
visible; unticking is remembered and saved with presets. See
[Earnings date columns and hover tooltips](#earnings-date-columns-and-hover-tooltips-v802).

**Hover an earnings cell to see its quarter.** Report date plus fiscal
quarter, or a run's first → last for a series filter's cells — built only on
hover, so it costs a 15k-row render nothing. Smoke-tested on 600 real tickers
from a scratch copy of the store with every earnings filter on: every
growth / accelerating run's dates were real report dates of that ticker in
order (2,524 runs), dated exactly when the count was above 0; Last Report Date
equalled Q-1 Date on every row; every Q-X tooltip named its quarter's report
date; about 10 µs per tooltip. One reading it immediately made plain: with no
cap, ticker A's longest accelerating EPS series ran 2003 → 2004.

### v8.0.1 — Lookup mode, follow a flagged session, refuse null re-sends, colour-rule favorites (2026-10-01)

**A null re-send could overwrite good prices.** `_reject_conflicting_bars`
measures a disagreement as a percentage of the cached Close; a null on either
side makes that null, which reads as "no conflict", and the keep-last merge
adopted the incoming bar. One direction is wanted — a null *cached* bar losing
to a real re-send is how the next update's refetch overlap repairs a null
session — but the other was a hole: a date already held with real prices, re-sent
null, was nulled, for every date in the 5-day overlap, with overwrite off **and**
on (proved on a scratch file: a cached Close of 100.0 came back NaN). Now
`_keep_priced_cached_bars` refuses exactly that case in both modes and keeps the
cached bar whole; a null bar on a new date is still written so the health check
sees it. Refusals are counted in the update summary. Not covered: paths that
rewrite a whole file on purpose (split / dividend re-anchor, Rebuild Tickers,
the interior-gap rebuild) — their old prices are on a different adjustment basis.

**Nothing confirmed a flagged session was ever repaired.** The null-bar
warning judged only the newest session of each run, once, in one log line.
Measured on the code path: the first update after the next close usually does
repair it — its overlap re-requests the date and the null cached bar loses —
but silently, and if the provider was still serving nulls nothing noticed. A
flagged session is now written to `scanner_data/ohlcv_suspect_sessions.json`
with the tickers whose bar was null; every later run (launch, Force, Missing,
Deep) reports the state of **exactly those bars** and logs "re-checked — N now
have prices, M still null", resolving the session once fewer than 1% of its
tickers **and** at most 10% of the flagged bars are still null. Tracked per
ticker because the 2026-09-24 nulls were clustered by sweep order: a run
stopped after the clean first letters would otherwise have measured 0% and
cleared a session that was still 21.5% null. Until resolved, a reminder is
logged at every launch and the OHLCV status label carries `⚠ <date> suspect`
(orange, details in the tooltip); `Data → Dismiss OHLCV Health Warnings…` clears
it when the provider will never supply the prices. Nothing is repaired or
scheduled automatically — repair stays with the ordinary overlap or a manual
Deep OHLCV Refresh.

**Colour-rule favorites.** Save any rule by name from the Color Rules editor
(right-click) and add it back into any preset from the new ★ Favorites
dropdown; picking adds it to the list and Apply paints it. Favorites the scan
on screen cannot feed are greyed out with the reason. See
[Favorites](#favorites-v801).

Smoke-tested without network on scratch copies of the live store: the real
`UpdateWorker` over 1,611 real tickers through a replayed clustered null
session (flag → stopped A–D run learns nothing → partial re-check stays
suspect → full re-check resolves with the store's 3 real straggler tickers
left) plus null re-sends in normal and overwrite mode — 33/33; the real
MainWindow + ScanWorker with the user's presets (save from `eps test`,
greyed / picked / applied under `gap scan` and `EPS YoY`) — 29/29.

**Lookup mode.** Scans → Lookup… runs the current filter panel, timeframes
and Sequenced Run over a typed list of tickers, either with the filters as set
or with every filter display-only, and writes a per-ticker report of where
each one ended up. See [Lookup mode](#lookup-mode-v801). To make it, the
timeframe / parameter building in `_run_scan` was extracted into
`_scan_timeframes` and `_scan_params_list`, shared by both paths, so a lookup
cannot drift from the periods a scan would run. Smoke-tested on a scratch copy
of the live store with the user's presets (real MainWindow + ScanWorker):
on `EPS YoY` a lookup of 12 scan passers + 12 non-passers + an uncached
ticker showed exactly the scan's passers in every period with identical row
values; display-only showed all 24 with failures flagged and painted red;
`breakout 1d-6m` (Top X%) reported the percentile as not applied; a Sequenced
Run lookup ran every chunk; a hidden passer was reported; scan history and the
session counter were untouched — 44/44. Later the same day the dialog
gained the two optional pre-lookup earnings refreshes (finviz, or finviz +
zacks + finnhub), which reuse the existing fill workers and start the lookup
when the last source finishes.

**Moving between monitors.** Measured on the user's machine: the window could
not be narrower than 2,116 logical px — the bottom button row alone was
1,846, the search / view row 1,520 plus the filter panel's hard 580 — while
the monitors are 2,560 (150 %), 1,536 (125 %), 1,440 and 1,080 (100 %, both
portrait). Dragged onto any of the narrower three, Windows' resize was refused
as below the minimum: the window jumped or hung across two screens. The filter
panel's rows needed 1,963 px, so the panel always scrolled sideways. Now every
toolbar row wraps (`gui/flow_layout.py`; the top bar is no longer a QToolBar,
which hid Preset / Load / Save / Universe / IPO / Columns behind its overflow
arrow on a narrow window), each filter row wraps its settings beside its name,
the panel's minimum comes from its content, and the window minimum dropped to
900 × 600 — the layout settles at ≈ 880 px with the dark theme. When a move
settles on a different monitor, a window bigger than it is shrunk and pulled
fully onto it, never mid-drag. A first attempt watched Windows'
end-of-move message through a `nativeEvent` override; the live test on the
real monitors showed that ANY Python `nativeEvent` calling the base class
crashes PyQt 6.7.1 / Qt 6.7.3 with an access violation the moment the window
is shown, so the move is detected with a settle timer plus a check of the
physical mouse button instead (a test guards against the override returning).
Verified live on all four monitors: a 2,400 × 1,300 window dropped onto each
was fitted inside it, with no sideways scroll in the filter panel — 17/17.

### v8.0.0 — hide / unhide, colour rules, and eight fixes (2026-09-26)

**Hide instead of delete.** Rows and columns are hidden (right-click, Delete
key, Columns dialog) and unhidden (right-click submenus, Unhide all, the new
**Hidden ▾** ribbon button, multi-level Ctrl+Z). Hidden rows leave every
period, every export and Send to Watchlist; hides persist across scans and
presets; only the Ticker column cannot be hidden; Hide Q / Hide FV Columns
trump the right-click. See [Hide rows](#hide-rows-v800--replaced-delete) and
[Hide columns](#hide-columns-v800--replaced-delete).

**Color rules.** A ranked, per-preset list of rules — value / filter / date /
per-quarter conditions, text colour + background + bold, fixed or random
colours with an editable palette — replaces the three hard-coded schemes,
which ship as the defaults and reproduce the old colours cell for cell. Excel
export now colours every period. See [Color rules](#color-rules-v800).

**Hide FV Columns ▾.** The finviz counterpart of Hide Q Columns: one tick per
panel heading hides that category's FV columns.

**Fixes**

1. **Every FV column showed on every scan.** `run_scan` joined all ~90
   snapshot columns; it now joins only the finviz rows set to Filter or Display
   Only (and skips the store entirely when none are). The 11 fields with no
   panel row got a collapsed **Info** section of display-only rows.
2. **Deleting a column left an empty column** (quarter blocks are laid out by
   index) — fixed by hiding from the layout.
3. **Finviz spinbox ranges** are now per field, profiled against 11,594 real
   tickers; big numbers read and type as `2.5B`. **"Income ≥ 0" was
   impossible to express** (a bound at its limit means "open", and Income's
   floor was 0); Enterprise Value, EV/EBITDA and EV/Sales had the same hole.
4. **Beta (calc) never appeared** — SPY was only loaded when an RS filter was
   *enabled*; as a filter it zeroed every scan.
5. **RS in display-only mode** had the same SPY gap.
6. **Display-only red** never fired for Beta (calc) or any finviz row.
7. **The Columns dialog could not bring a hidden column back.**
8. **The split-seam quarantine ignored Beta (calc)'s lookback.**

Found during testing and fixed:

- **Loading a preset kept every row it did not mention** in the session's
  state, so filters leaked between presets (every pre-v7 preset omits the v7
  rows).
- **The Hide menus listed every type before any scan.**
- **Excel colours could land on the wrong column** after a column drag.
- **The null-bar warning missed a refresh that went bad part-way through.**
  The 2026-09-24 evening refresh came back 21.5% null (SPY and every sector ETF
  included) — 0–2% for A–O, 65–84% from Q onward, starting ≈20:10 ET — and the
  50% run-wide threshold kept it at INFO. Not a block (0 errors, steady pace);
  volumes were short even where prices were fine. New thresholds: 5% overall,
  or 25% in any run of 400 consecutive tickers.
- **Test isolation:** a real `MainWindow()` in a test could start the launch
  universe / OHLCV pipeline (network, writes to the package dev store), and a
  closed test window wrote its geometry into the real registry. A `conftest`
  fixture now isolates both for every test.

**Round 2 — from user testing (2026-09-26)**

- **"Calculated Beta is wildly off finviz's."** Not a bug: finviz publishes a
  **5-year monthly** beta vs SPY (recomputed from our closes it matches within
  0.05 on 96% of tickers); ours was 1 year of daily returns. Beta (calc) now
  has a **Returns** choice — Daily (default, unchanged), Weekly, Monthly;
  choosing one by hand sets Lookback to 252 / 104 / 60 — and Monthly × 60
  reproduces finviz as of the scan date (within 0.1 on 98.3%; all $10B+
  names). Weekly / Monthly use simple period returns. The header names the
  basis (`Beta calc 60M`); finviz's is labelled *5Y monthly*.
- **"N/A columns counted as beats."** The count was right (an N/A surprise is
  a miss — 0 of 5,659 shaded quarters had one); the streak green painted the
  whole block, including a YoY cell N/A under the $0.05 base. Rules version 2:
  streak rules leave N/A cells alone and colour the quarters actually counted.
- **A growth count used quarters that were not on screen**, and **Backward
  Only let a years-old growth run pass** past N/A newest quarters — see
  [Series and Backward Only](#series-and-backward-only) and
  [Consecutive YoY Growth](#consecutive-yoy-growth). Growth rows now draw
  their own Q-X blocks, Span and V, and a default rule shades their counted
  quarters.
- **A growth-only scan showed an all-N/A "Consec EPS Beats" column.**
- **Settings a preset predated kept the session's value** (Period Avg / Max,
  Series, Backward Only, display-only).
- **Exports lost a date column per quarter** when both EPS and Rev blocks were
  on screen, and v8 colours then landed one cell over — see
  [Color rules](#color-rules-v800).

`PRESET_SCHEMA_VERSION` 6 → 7 (see [Preset format](#preset-format-v8)).

### v7.0.2 - attributes skip list editor, gap fill, reason fix, and sweep visibility (2026-09-21)

**The attributes skip list had no editor.** Finviz, Zacks and Finnhub each had
an Edit ... Skip List item; the finviz attributes list
(`scanner_data/finviz_snapshot_blacklist.txt`) was only reachable through
Re-check Stale Skips or the file itself. New: **Data > Edit Finviz Attributes
Skip List...**, next to the other attribute items. Kept entries retain their
date and reason; tickers you add by hand are tagged `manual`, which Re-check
Stale Skips leaves alone by default. It is a separate copy of the existing
editor rather than a shared rewrite, so the other three are untouched.

**Every attributes skip entry was saved with reason `unknown`.** The
not-found handler wrote the reason to `self._pending_skip_reasons`, which
never existed, inside an `except AttributeError: pass`. The saver reads
`self._skip_reasons`, found nothing, and fell back to `unknown`. The entries
themselves were correct (the definitive-404 handler is the only thing that
writes to this list), only the label was wrong. Fixed, with the guard removed
so a miss is loud, and pinned by a test that runs a not-found through to the
saved file. The 3,126 entries from the first full sweep (2026-09-21) were
relabelled `not_found` in place in the user's data store.

**Gap Fill Finviz Attributes.** Data > Gap Fill Finviz Attributes... fetches
only universe tickers that have **no** attribute row at all, minus the
combined skip set: new listings after a universe refresh, tickers a stopped or
aborted run never reached, or ones Re-check Stale Skips re-enabled. A row
that is merely old is never refetched here; that stays the weekly refresh's
job. The selector is a new `finviz_snapshot.missing_symbols()`, kept separate
from `stale_symbols()` so the refresh path is unchanged. It shares the refresh
worker, pacing, not-found handling and Stop item, refuses to start while a
run is live, and **does not reset the weekly refresh reminder** (only a
refresh stamps it). Its log and status lines are labelled "gap fill".

**You could not check in on a running attribute sweep.** A full sweep is ~18
hours, and its only output was the status bar, which is shared with every
other operation and leaves no scrollback. Every other long job in the app
writes to the log panel; this one had zero `log_panel.write_line` calls
against the app's 160.

Now: a start line naming the ticker count, the pacing and the estimate; a
progress line every 250 tickers (about 65 over a full run, rather than the
~640 that echoing every 25-ticker signal would have dumped on the panel); and
a completion line carrying the full breakdown including network errors and
empty pages, which were previously counted and then discarded. An aborted run
says so and notes that progress is saved and the next run resumes from
staleness; a stopped one says "stopped by user".

The status bar additionally carries percent complete and a live ETA, and the
Coverage dialog leads with a notice when a sweep is actually in flight instead
of reading like a static report.

Every log write is individually guarded, so a broken log panel cannot take
down an 18-hour job. There is a test for that.

### v7.0.1 - filter ranges scaled to what they measure, and a universe-lookup fix (2026-09-20)

**The attribute sweep never offered itself.** `_finviz_universe_symbols`
called `data_engine.load_universe()`, but `main_window` imports
`load_universe` directly from `ticker_universe` and never binds `data_engine`
as a name. The `NameError` was swallowed into an empty list and the launch
prompt returned on its "no universe loaded" guard, so the only visible symptom
was one WARNING line. Refresh Finviz Attributes and Finviz Attribute Coverage
were affected the same way. It now reads the `_universe_df` the launch path
already loaded, falling back to the real `load_universe()`.

The tests missed it because the cadence fixture stubbed
`_finviz_universe_symbols`, the one function that was broken. Four tests now
call the real method.

**Every filter row is scaled to its own measure.** The shared +/-1e12 sentinel
made the panel unreadable and stepped a market cap in hundredths. Bounds,
defaults, step and decimals now come from `finviz_snapshot.field_range`, so
Short Float runs 0-100 in steps of 1, Market Cap runs 0-5T in steps of 100M
with no decimals, Recom runs 1-5, Beta runs -5 to 10. Historical Volatility
and Yang-Zhang cap at 300% rather than 999, ATR% at 50, the price z-score at
+/-5 sigma.

Defaults still sit AT the limits, so a row enabled but untouched filters
nothing: a bound resting on its limit is read as "no limit on this side".
Readable defaults must not become silently filtering defaults.

Funnel stage labels now render large bounds with suffixes
(`Market Cap >= 2B and <= 500B` rather than `>= 2e+09`).

### v7.0.0 - Price z-score, realized volatility, and the finviz attribute layer (2026-09-20)

**Price standard deviations from the mean.** How many sample standard
deviations the scan-end close sits from the mean close of a 5Y / 1Y / 6M
window, or of the scan period itself. The three calendar windows measure
backward from the scan END date, not from today, so a backdated scan sees only
what its own end date could have seen. Sample stdev (ddof=1) and a 20-bar
floor - below that the statistic is noise dressed up as a number, and it
reports N/A instead.

The store holds `OHLCV_HISTORY_YEARS` (5) of bars, so a 5Y comparison is at
the boundary even for a scan ending today and a backdated one has
proportionally less room. When the cache cannot reach back far enough the mean
is computed over the history that exists and the period reports a NOTE saying
how many tickers were affected - a new `ScanResult.notes` channel, rendered
per period.

**Realized volatility.** Historical (close-to-close) Volatility, Yang-Zhang,
ATR%, HV Rank and HV Percentile, all annualized at 252 days and in percent so
they read directly against an implied-vol quote. Yang-Zhang was chosen over
Parkinson and Garman-Klass because it is the only common estimator that
handles OVERNIGHT GAPS, and gappy momentum names are what this scanner exists
to surface. HV Rank and HV Percentile are the computable analogues of IV Rank
and IV Percentile; they disagree exactly when one spike dominates the range,
which is worth seeing.

`max_trailing_bars()` now accounts for these, but only when the indicator will
actually run. The classic lookbacks top out near 200 bars and are counted
unconditionally; HV Rank reaches 272 and a 5Y z-score reaches 1,260, and
applying those to every scan would have quarantined five years of split seams
for users who never enabled a volatility filter.

**Finviz attribute layer.** All 93 fields of the quote page's snapshot grid -
valuation, ownership, margins, performance, technicals - parsed, stored and
filterable. Beta, weekly and monthly Volatility, Optionable and Shortable sit
under a new **Options** header alongside a per-period **Beta (calc)** computed
against SPY; the rest live under **Finviz Additional** in eight collapsible
sub-sections, all closed by default.

Two producers feed one store. The first is FREE: the `&ty=ea` page the
earnings fill already downloads embeds the same grid, so every earnings
request now yields a full attribute set at zero extra cost. The second is a
paced universe sweep against the plain quote page, which at ~271 KB is 8.3x
lighter than the 2.25 MB earnings page. The sweep is deliberately NOT chained
into the market-open auto-update: at 4.0s pacing a ~9,750-ticker universe is
~10.8 hours, and blocking the Nasdaq calendar step behind that would stall the
morning chain every day. It runs weekly-by-staleness or on demand.

The cadence is a PROMPT, never an automatic start. `_startup` schedules a
deferred due-check that fires ten seconds after launch - after the OHLCV /
Nasdaq / earnings chain is already under way, so it can never delay them. If
the last run is `FINVIZ_SNAPSHOT_STALE_DAYS` (7) or more ago AND tickers are
actually stale, it offers the sweep with the stale count and the estimated
hours; declining leaves the offer for next launch. Due by the clock with
nothing stale just re-stamps, because the free earnings scavenge kept up.
The stamp is written when a sweep STARTS, not when it finishes: a run the
user stops still spent its requests.

Three properties of the live page drove the parser, each verified against real
responses rather than assumed: `EPS next Y` appears TWICE with different
meanings, so parsing is positional; seven cells pack two values; and an ETF
returns a shorter grid (SPY 144 cells vs AAPL 168). The label is literally
`Change %`, not `Change`.

A ticker is auto-skip-listed ONLY on finviz's definitive 404 plus
`Ticker "X" not found`, or when the OHLCV blacklist already excludes it. A
429, a 403 or a challenge page means we were BLOCKED, which says nothing about
coverage. The finviz page wraps the symbol in markup, so the check strips tags
first - matching raw HTML found nothing and would have retried every uncovered
ticker forever. The list is separate from the finviz EARNINGS skip list (an
ETF has no earnings tab but does have Beta) and appears as its own source in
Re-check Stale Skips.

2,059 tests pass.

### v6.4.0 — Period Avg / Max on every series filter, and hide-by-column-type (2026-09-20)

**Every multi-quarter earnings filter now reports the average and the maximum
of its qualifying window.** All eight series filters (two beats, two YoY
growth, four accelerating) resolve through one engine, and that engine already
knew the exact `(start, end)` index pair of the run it picked — it just threw
the members away. `RunSeries` and `AcceleratingSeries` now carry a `values`
tuple, so `Period Avg` and `Period Max` are computed from the same quarters
that produced the count and the two can never disagree. A zero-length run
reports N/A rather than 0.00%, because "no qualifying quarters" and "averaged
zero percent" are very different statements about a ticker.

For the four accelerating filters the statistic is the METRIC at each quarter,
not the quarter-over-quarter step the acceleration threshold tests — matching
what the existing `_vals` column shows.

**Both statistics are filterable, via a checkbox rather than a sentinel.**
Each series row gained `Avg % >=` and `Max % >=` pairs, each a checkbox plus a
spinbox that greys out while unticked. An earlier cut used `0.0` to mean
"off", which quietly made `Avg >= 0` — "every quarter in the run averaged
positive" — impossible to express. The threshold gates rows; it never gates
the column, so the values are populated on every scan regardless.

**Hide whole earnings column types.** A new row under the search bar carries a
`Hide Q Columns` dropdown that collapses the quarter dimension: one tick hides
`Q-X Reported EPS` across every rendered quarter. Series filters group per
filter, so one tick hides everything a filter emits.

Hiding is applied when the column list is BUILT, never by dropping columns
from the frame. That ordering is load-bearing: `n_eps` / `n_rev` are derived
from which `q*_reported_eps` columns exist, and `use_interleave` is gated on
both being > 0, so hiding via the frame would have collapsed the entire EPS
block and silently switched off the interleave layout. The data stays intact,
which is also what lets the Excel dialog default to the on-screen columns
while still offering the hidden ones as a separate unticked bundle.

Selections persist into presets under `hidden_earnings_col_types`, kept apart
from `column_hidden` (which is per-column and resets every scan).

### v6.3.3 — Zacks brought to parity with the other two sources (2026-09-19)

**Gap Fill (Zacks) now means what the other two mean.** It was called
*Targeted* Fill and selected on "no rows from **any** source", so a ticker
finviz or Finnhub already covered was never offered to Zacks — **3,370
tickers** on the live store, 10,041 candidates where the per-source rule gives
13,411. Its own "No Gaps" dialog already claimed the per-source meaning
("Every ticker in the universe already has Zacks history"), so the wording was
true of the new behaviour and false of the old.

**Renamed the helper that caused it.** `earnings_history.find_gap_tickers`
collided with `fill_framework.find_gap_tickers` — same name, two modules,
signatures one keyword-only argument apart, meanings entirely different
(any-source vs one-source). It is now `find_uncovered_tickers`.

**Added Spot Fill (Zacks).** Zacks was the only source without one, so
checking a single ticker meant running a targeted fill over a one-element list
and reading the log. Shares the row builder, history cap, ingest gate and raw
capture with the bulk path, and returns the same `(count, status)` shape as
the finviz and Finnhub spot fills.

Every source now offers Bulk / Gap / Spot, with one meaning of "gap".

1,928 tests.

### v6.3.2 — the same failure report, and selective skip-listing, for all three sources (2026-09-19)

`Show Last Zacks Failures…` had one button that added every failed ticker
across every kind at once, and the other two sources had no report at all.

**Selective skip-listing.** Failure kinds are grouped by what they say about
the ticker — permanent, transient, upstream fault — and only the permanent
group is pre-selected. Upstream faults (`parse_error`, `blocked`) take a
second confirmation, because that is the group the parse-spike alarm exists to
protect: a page-format change makes hundreds of good tickers fail at once, and
the alarm deliberately blacklists nothing for that reason. `auth` is not
offerable at all — a revoked key fails every symbol equally.

**The same report for finviz and finnhub.** `fill_framework.run_fill_loop` has
always called `failed_cb` on every failure path; those two workers simply never
passed one, so the classification the fill already performed was computed and
discarded. They needed a callback, a dict and a signal. Their kinds were
already granular (404→`empty`, 429→`rate_limited`, 403→`forbidden`,
5xx→`server_error`), so unlike Zacks in v6.3.0 they need no detail-string
plumbing.

**Persisted per source.** `scanner_data/<source>_failures.csv`, written at the
end of each run and read back when the session has not run that source — an
overnight fill is now reviewable in the morning. Replaced wholesale rather than
merged, because a fetch failure is an event, not a standing property.

Removed the superseded Zacks-only dialog (145 lines). Its all-at-once bulk-add
helper stays: it is a legitimate primitive and is pinned by tests.

1,908 tests.

### v6.3.1 — the disagreement report learns the difference between a basis and a rounding error (2026-09-19)

Follow-up to v6.3.0's disagreement fix. That release made the report stop
erasing itself; this one makes what it reports worth reading.

**The gate is now absolute AND relative.** `EPS_DISAGREEMENT_REL_TOL` (25%)
joins the existing $0.10 absolute floor. An absolute-only threshold is
inverted relative to where the risk is — it flags a 5% vendor difference on a
$3.00 EPS and ignores a 100% error on a $0.05 one. On the live store this
suppressed **70 of 221 findings (32%)**, all ≤25% relative with a median |EPS|
of $3.37, and removed nothing real.

The cause was mundane once measured: **zacks publishes EPS rounded to 2
decimals** and finviz does not, so **51.3% of all overlapping slots differ by
≤$0.005**. That is arithmetic, not disagreement.

**New `structure` column: is it a different basis, or noise?** The lag-1
autocorrelation of `log(|eps_a| / |eps_b|)` over every overlapping quarter for
the ticker. Noise is independent per quarter (acf₁ ≈ 0); a basis difference is
the same multiplier every quarter (acf₁ → 1). Live store: **median +0.010, 27
of 37 tickers below 0.2** — overwhelmingly noise. Five above 0.5 remain
unexplained, and notably *not* by splits: price does not step at their
changepoints and the recorded ex-dates do not match.

Also corrected: an earlier claim that a source change "nearly doubles the
discontinuity rate" (28.1% vs 16.5%) was confounded — seams do not fall on a
random sample of tickers. Against each ticker's *own* non-seam steps the
median seam is **smaller** than that ticker's typical step; the excess is a
right tail of ~8%.

1,868 tests.

### v6.3.0 — diagnostics that can be acted on (2026-09-18)

Prompted by reading one nightly cache-update log closely. Four defects, a
visibility gap, and the two features the defects made obvious.

**The cross-source disagreement report was erasing itself again.** 221 findings
were written at 21:23 and were a bare header by 21:26. The v5.5.1 guard refused
to write when a frame had *zero* comparable slots, which stops the failure it
was written for but not this one: the smart refresh runs finviz + zacks
concurrently, so the second source to finalize did so on the already-deduped
store plus its own 64 fresh rows, re-created a handful of comparable slots —
enough to clear the guard — found none contested, and wrote the empty result
over the whole file. The report is now a **standing record merged across
saves**: each save rewrites only the slots its own frame could compare. A slot
that was contested and is now clean still clears. The 221 findings were
recovered from the rolling `.autobak1`; all were finviz-vs-zacks, and a cluster
of them look like split-adjustment mismatches (NTRP is exactly 10× on three
separate quarters) rather than noise.

**`http_error` was one bucket for five unrelated outcomes**, all logged at
DEBUG, and the end-of-run summary called the lot "transient". In the observed
run that covered 38 of 111 attempts, mostly 404s. Split into `http_4xx` /
`http_429` / `http_5xx` / `network` / `rejected_symbol` / `oversized`, each
carrying a detail string, with permanent and transient reported separately and
`Show Last Zacks Failures…` listing per-ticker causes. See
[Failure taxonomy](#failure-taxonomy-v630).

**The network handler caught an exception that does not exist.** `except
requests.RequestException` — but this module's `requests` is curl_cffi's
drop-in, which exports the base as `RequestsError`. A missing attribute in an
`except` clause raises `AttributeError` *when an error occurs*, so every
genuine network failure escaped classification into the catch-all "unknown"
bucket. It read as correct because the class is internally named
`RequestException`.

**The smart-refresh trim intersected a source that wasn't going to run.**
`_trim_all_blocked_candidates` ANDed all three blacklists including finnhub's,
on a cycle that excludes finnhub — so a ticker finviz and zacks had both given
up on survived the trim. **1,090 tickers** on the live store, each counted into
the announced "N due" and then dropped by both workers: exactly the
over-promise the helper exists to prevent. It now takes the running source set
as an argument.

**Zacks reconciled twice per fill**, five seconds apart, both reporting
`z=1, y=72, aug=0`. The worker's "belt-and-suspenders per spec §5.2" reconcile
duplicated the one `_finalize_fill` already does, and could not add anything —
a ticker that errored gained no rows, so reconciling it is a no-op. It was not
a crash guard either, despite the name: it sat on the success path, so a fill
that *raised* skipped it entirely. Moved to the `except` branch, where
`_finalize_fill` genuinely never ran.

**New — `missing_quarter` is a work queue, not a wall.** The finding reported
525 tickers and offered no way to act on them, and no memory of what had been
tried, so the same names returned every run whether or not anything was done.
It now has a **Re-fetch these (N)…** button (targeted finviz + zacks against
exactly the detected tickers) backed by a `.earnings_gap_attempts.json` ledger
mirroring the OHLCV one: each attempt rests the ticker for
`EARNINGS_GAP_RECHECK_DAYS` (100 — a quarter plus reporting lag, since a real
hole cannot fill before the next filing). Stamping happens *before* the fill,
so a permanently-uncoverable name still rests; **Reset rested (N)** is the
escape hatch, and `apply_attempt_ledger=False` still gives the unfiltered
truth. `find_quarter_gap_tickers` is now the single source of truth behind both
the finding and the button, so the queued list cannot drift from the reported
one.

**New — the stale-skip re-check is a dialog.** The fixed `empty`-only rule
could not reach the zacks list's 10,143 entries, every one labelled `manual` —
which was the fallback for *no recorded reason*, not curation. The no-reason
fallback is now `unknown`, and the window, cap, sources and reason codes are
all selectable with live eligible counts. Existing entries are **not**
relabelled. Earnings lists only: the OHLCV blacklist has no dates to age. See
[Skip-list format](#storage-layout).

**New — one series engine under all eight quarter-run filters.** Beats,
consecutive YoY growth and accelerating quarters were three implementations
quietly disagreeing about the same three questions. They now share
`earnings_series.run_series` / `accelerating_series`, and every row carries
`Series` (Longest / Most Recent) and `Backward Only`. Defaults reproduce each
type's prior behaviour exactly — beats `backward_only=True` / bridge 0 /
strict `>`, growth and accel `longest` / bridge 1 / inclusive `>=` — so an
existing preset selects identically. The missing-quarter bridging allowance is
now a per-type setting in Settings → Advanced… (`SERIES_MAX_BRIDGED_BEATS` /
`_GROWTH` / `_ACCEL`, 0–4). The funnel log names the active mode, because "4
passed" means very different things under `backward` and `longest`. See
[Series and Backward Only](#series-and-backward-only).

**Fixed while unifying them: the beats streak was truncated by a phantom
missing quarter.** `compute_consecutive_beats` measures the `period_ending`
gap across a frame ordered by **`report_date`** — the right metric over the
wrong ordering. When a late filing puts two quarters out of fiscal sequence,
that diff spans two quarters and reads as a hole that does not exist. ALRM's
2019 quarters arrive `2019-09, 2019-03, 2019-06` under report_date DESC; the
measured gap was 184 days and a real 35-quarter streak was reported as 28.
The series path sorts into fiscal order before measuring, so the hole never
appears. Five tickers across both metrics were affected (0.05% of 5,931) —
every divergence is this bug, and every one restores a real streak.

1,852 tests, plus a 20-check end-to-end smoketest against the live store.

### v6.2.0 — quarter-series filters + three point-in-time fixes (2026-09-07)

**Six new earnings filters** that read a *run* of quarters rather than the
most recent one, all built on one primitive in `earnings_series.py`:
Consecutive YoY EPS / Rev Growth, and Consecutive Accelerating Quarters
over EPS Surprise, Rev Surprise, YoY EPS and YoY Rev. Acceleration is
measured in **percentage points**, a single missing quarter is bridged
while two break the run, and a negative→positive step breaks it however
large. Each accelerating row reports its series as three condensed cells
(quarter count, fiscal-period span, `V(start) -> V(end)`), and all three
carry the series' report dates as match-colour anchors — the one place a
cell pairs on *two* candidate dates rather than one. See
[Quarter-series filters](#quarter-series-filters--beats-consecutive-growth--accelerating-quarters).

Verified three ways: the spec's own T1–T8 acceptance cases, a full-universe
invariant sweep, and a differential check against a brute-force oracle
written from the spec's definitions — **156,060 comparisons, zero
mismatches**.

**Behaviour changes to existing filters** — a saved preset can select
differently than it did on v6.1.2:

- **The beats Q Cap is now pool-defining.** It previously limited which
  Q-i columns were populated while `compute_consecutive_beats` still
  walked the full history, so a cap of 4 could report a streak of 12. It
  now bounds both. A cap of 4 changes the reported EPS streak for 15.3%
  of tickers. "No cap" stays genuinely uncapped — the
  MAX_BEATS_QUARTERS=20 display ceiling is deliberately not reused, since
  95 tickers carry a streak longer than 20.
- **`relative_strength_ratio` slices the benchmark by date, not
  position.** The post-split variant was fixed for this reason in v6.1.0;
  the base indicator was not. 9.0% of tickers have a 20-bar window
  starting on a different date than SPY's, and the old form **overstated**
  RS in 97% of the cases it changed. Moves `rs_market`, `rs_nasdaq` and
  `rs_sector` for 8.7% of tickers; no new NaNs.
- **`days_since_er` / `days_until_er` resolve as of the scan end date.**
  The pair was read as of *today*, so on a backdated scan the store's
  `last_earnings` was still in the future and the day count went negative
  — the filter's floor of 0 then dropped the row. At `end_date=2025-06-01`
  that hit 86.1% of tickers and left "Days Since ER 0–90" passing 452 of
  them; it now passes 4,950 with no negatives at any backdate. See
  [Point-in-time correctness](#point-in-time-correctness-of-the-earnings-date-filters).

**Fixed:** `yoy_eps_pct` / `yoy_rev_pct` were gated by `earnings_data_only`
in the funnel but missing from the display-only red-on-fail NaN set, so a
NaN YoY cell rendered plain while the funnel dropped the row. Both lists
are now covered by a drift-guard test.

**Docs:** corrected the `Earnings Data` toggle table — it listed the
consec-beats filters as gated by the toggle, which they never were (and
should not be).

1,759 tests.

### v6.1.1 — null-bar detection and deep refresh (2026-08-29)

A Saturday refill wrote a bar with **NaN Open/High/Low/Close but populated
Volume** for **12,457 of 14,747** cached tickers — ~99.9% of every ticker that
had a bar for that session. Every scan returned **zero results** across all five
timeframes, and the refresh that caused it reported `0 errors`, because every
download did succeed. What came back was null.

The cause was upstream: the provider was still consolidating the previous
session and served it with a null adjusted close. `auto_adjust=True` computes
`ratio = AdjClose / Close` and multiplies Open/High/Low by it, so one null
nulls all four price fields at once while leaving Volume and Stock Splits
intact. Cached volumes sat 0.02–1.77% **below** the settled figures on 12 of 12
sampled tickers — every one short, never over, which is what an unsettled bar
looks like. *Refreshing over a weekend is not safe either; the previous rule
only covered market hours.*

Three properties turned a transient upstream glitch into a stuck store, and all
three are addressed:

- **The failure was silent.** `validate_ticker` counted the NaNs but is
  advisory — the write proceeds regardless — and nothing ever computed the one
  number that mattered: what fraction of this refresh is unusable. Every
  refresh now reports that and warns past
  `OHLCV_NAN_LAST_BAR_WARN_PCT` (50%). The denominator is tickers whose last
  bar falls **on** the newest session, so the thousands of delisted and
  illiquid names that legitimately have no bar that day cannot dilute the rate
  and hide the failure.
- **The guard could not see it.** `_reject_conflicting_bars` rejects a re-sent
  bar whose Close disagrees beyond `PRICE_JUMP_PCT`, but that comparison is
  `NaN` against a null bar and falls through as "no conflict"; the volume test
  requires a non-null incoming volume, and volume was present.
- **It could not be repaired from inside the app.** Staleness is judged by a
  file's last **date**, which was correct on every poisoned file — so
  `Force OHLCV Refresh` re-checked all 14,747 tickers and skipped 12,737 of
  them. It bypasses only the launch-time gate, never the per-ticker check.

**`Data → Deep OHLCV Refresh…`** closes that hole: it re-pulls the last N
market days for every cached ticker with no staleness test at all. The window
is counted in **trading** days against the reference ticker's own session index,
so "1 day back" means the most recent session on a Saturday just as it does on a
Tuesday. An overwrite option (on by default) suspends the cache-wins guard,
which otherwise resolves every disagreement in favour of the cache and would
silently discard the repair being asked for; replaced bars are counted and
reported.

The dialog deliberately offers **only a days-back count, never an arbitrary
date range**. `download_one`'s window is what decides whether a merge or a
whole-file replace happens, and a user-supplied range is the one input that
could route a narrow pull down the replace path and truncate years of history
per ticker. A days-back count cannot express that, and the write is refused
outright if a merge ever comes out shorter than what was already on disk.

Scope is always the full cached store. A narrower "only the tickers that look
damaged" mode was considered and rejected: null prices are only the visible
failure, and the same provisional responses leave understated **volume** on
bars whose prices look perfectly fine — exactly the tickers any damage filter
would skip.

**Dialog fix (v6.1.2).** The "Market days back" field was unusable: its two
spin buttons rendered as ~5 px stubs side by side with no arrow glyph, and they
squeezed the number itself out of view. The cause is in `gui/theme.py`, not in
the dialog — setting `border` / `padding` on `QSpinBox` switches Qt to full
stylesheet rendering for the widget, and the up/down sub-controls then lose
their native geometry. **Every one of the app's ~14 spin boxes had it.**
`theme.build_stylesheet()` now gives the sub-controls explicit stacked geometry
plus hover / pressed / disabled states, and — because Qt draws *no* arrow inside
a styled button unless an `image:` is supplied — paints the two triangles into
small PNGs under `scanner_data/ui_assets/` at startup and points the stylesheet
at them. No packaged asset, so the `.spec` needs no data entry and a frozen
build behaves exactly like a source run; if the write fails, a geometry-only
fallback keeps Qt's own (smaller) native arrows rather than losing them. The
dialog itself gained a 700 px minimum width so the runtime estimate stops
wrapping, an explicit field width, and `setAccelerated(True)` so a held arrow
ramps instead of ticking once per click.

### v6.0.0 — data-integrity overhaul (2026-08-16)

A full audit of the earnings and OHLCV stores, on the premise that they
accumulate for years between resets and so **silent corruption is the
highest-cost failure mode**. Seventeen findings; the major version reflects
two behaviour changes external readers can see (see *External readers* under
the [earnings_history schema](#earnings_historyparquet-schema-earnings_historyschemapy)).

**Silent data loss on the write path**

- **A short-but-successful source response no longer truncates a ticker.** Both
  flush paths dropped every `(ticker, source)` row and wrote whatever came
  back, so a 200-OK response carrying fewer quarters than last time — a
  partially-rendered page, a cached stub, a source trimming its own history —
  permanently deleted the difference. Silent, per-ticker, and repeating every
  run. Replaced with a span rule: **a response is authoritative over the range
  it covers and only that range.** A full-span response still supersedes
  everything, so a genuine restatement can still withdraw a quarter. Simulated
  against a 215k-row store, this retained **19,200 rows** a single truncating
  run would have deleted.
- **A fill can only retract what it owns.** With reported values now merged
  across sources, a row can sit on disk as `source=finviz` while holding zacks
  revenue — and the next finviz fill superseded it by `source`, taking the
  zacks value with it while the donor row had already been deleted. Foreign
  values now ride across onto the incoming row.
- **Re-sent OHLCV bars are rejected on a volume regression**, not just on
  `Close`. The refetch overlap exists so final bars replace provisional ones,
  but the guard deciding that compared `Close` alone — while volume was the
  field actually wrong on 60/60 sampled tickers. Settled volume is revised up,
  never down, so a material drop means the incoming bar is the less-final one.
- **Numeric columns can't drift to `object`.** A finnhub-only batch has no
  revenue at all, so the column arrived as object-dtype `None`s and dragged the
  float column with it on concat. This is the drift `verify_integrity` check #6
  was written to *report*; it is now fixed at the origin.

**Cross-source merging (the reason for the major bump)**

- **Reported actuals now mix across sources.** `reported_eps` and `reported_rev`
  are taken independently from the highest-priority row that has one, with
  `eps_source` / `rev_source` recording which. The merge mechanism existed but
  was dead code: the canonical save deleted the losing rows before any reader
  could inherit from them. On a real store that left **2,946 quarters showing an
  EPS with no revenue, 1,069 of which had revenue in a row the dedup was about
  to discard.**
- **Estimates and surprises are finviz-only.** They are one provider's opinion
  and inextricably paired, so the columns now mean the same thing on every row.
  Other sources still supply them to the raw layer and the disagreement report.
- **Revenue-only quarters are kept.** Zacks' sales table runs deeper than its
  EPS table; that revenue was being fetched and discarded. Ingest now agrees
  with `verify_integrity` check #14 instead of contradicting it.
- **The Zacks EPS/revenue merge keys on `period_ending`, not `report_date`** —
  the quarter's identity everywhere else in the codebase. Two quarters announced
  on the same day (a catch-up filing after a delinquency) previously overwrote
  each other.

**Detection — the tools could not see any of the above**

- **Interior OHLCV gaps are found and repaired.** Staleness was judged only by a
  file's *last* bar, so a ticker with a current last bar was never re-fetched
  however many sessions were missing from the middle — and an incremental update
  could only ever repair the last few days. A footer-only sweep against a
  reference ticker's sessions found **5,634 of 11,854 cached tickers holed**,
  4,428 of them missing the same three sessions. Repair is bounded per run
  (`OHLCV_GAP_MAX_REBUILDS_PER_RUN`) and ledger-guarded so an unfixable hole
  isn't rebuilt every launch.
- **`verify_integrity` gained a missing-quarter check** (#15) over a recent
  window — the detector for the truncation above.
- **`validate_ticker` findings are persisted** to `ohlcv_anomalies.csv` instead
  of being logged at INFO and discarded.
- **A parquet schema-version mismatch now prompts** instead of writing one line
  to a log file. An *older* cache offers continue / re-stamp / exit; a *newer*
  one — written by a build this one may not understand — defaults to exit.

**Universe, durability, resume**

- **`universe.csv` can no longer be silently truncated.** The prior-universe
  read no longer swallows errors (which flipped the refresh into full
  re-validation), an empty validation response now reaches the per-ticker
  fallback (it was keyed on exceptions, so the most likely failure mode never
  triggered it), and a shrink floor keeps the previous file.
- **Earnings dates are stored per source**, so the documented priority chain
  applies instead of being decided by whichever fill ran last.
- **Atomic writes `fsync` before the rename.** The previous form survived a
  process crash but not a power loss, where the rename can land before the data
  and leave an empty file under the real filename.
- **The Zacks bulk fill resumes from a checkpoint** — it was the only fill
  without one, so a kill restarted ~6.5 hours of work.
- **Orphaned atomic-write temps are reaped**, and history backups are spaced by
  *time* rather than by write, so three slots span three days instead of three
  saves in one session.

**Test suite:** 1,399 → **1,498**.

### v5.5.0 — packaging, OHLCV correctness, ACL repair (2026-08-13)

**Launch time.** The build moved from `--onefile` to `--onedir`. The old
build re-extracted 393 MB across 4,429 files to `%TEMP%` on every launch —
8.4 s before any app code ran, against 0.108 s of actual startup work — and
left abandoned `_MEI` directories behind (21 of them, 5.2 GB). Excluding
dependency closures that the shared build environment was contributing
(`llvmlite` at 101.7 MB via numba ← openai-whisper; `sklearn`, `jedi`) took
the bundle to 2,165 files / 294 MB. See
[Build & deploy](#build--deploy); note that `scanner_data/` now lives inside
the bundle folder.

**The most recent OHLCV bar is no longer permanently wrong.** The
incremental update started at `last_date + 1 day`, so the newest cached bar
was never requested again — and the provider's newest daily bar is still
provisional for hours after the close. Whatever a post-close refill captured
that evening was therefore permanent. Sampling 60 tickers against a fresh
pull of the same date: **Volume differed on 60 of 60** (52 understated,
median 1.2%, p90 22.6%, worst 99% — one large-cap was short by 2.1 M shares),
High differed on 30, Low on 31. That corrupts RVOL, ADR% and ATR on the most
recent session. The window now reaches back
`config.OHLCV_REFETCH_OVERLAP_DAYS` (5) so finalized bars replace provisional
ones. The existing conflicting-bar guard still refuses any re-send that
disagrees by more than `PRICE_JUMP_PCT`, and the corporate-action detector
now ignores actions at or before the last cached bar so the overlap cannot
re-trigger a full re-anchor every run.

**`validate_ticker` now checks the prices themselves.** It validated NaNs,
duplicate dates, zero volume, price jumps and date gaps — but never whether a
price was sane. It was therefore silently passing 554 all-zero bars and 278
**negative**-price bars in the live store. Two checks were added:
non-positive prices, and OHLC bound violations (High must bound the bar
above, Low below). The bound check uses a relative tolerance,
`config.OHLC_INVARIANT_TOL_PCT` (0.1%), because the provider's
split/dividend-adjusted prices are rounded: an exact comparison fires on ~21%
of the store and buries the real defects.

**Saved presets that appeared corrupt were an ACL bug.** v5.4.0's
`scanner_data` hardening ran
`icacls … /inheritance:r /grant user:(OI)(CI)F /T`. With `/T` that strips
inherited ACEs from every *file* too, but `(OI)`/`(CI)` are container-only
flags that produce no valid ACE on a file — so every pre-existing file ended
with an **empty DACL, denying everyone including the owner**. Files written
afterwards were fine, which made the damage look arbitrary; in practice it
hit the saved presets and `sec_contact.txt`. Hardening is now two passes
(harden the directory, then reset the children so they inherit) and the
sentinel is bumped to `v2`, so an install that ran the broken version repairs
itself on next launch. To repair a file by hand: `icacls "<file>" /reset`.

**Also:** the earnings integrity auto-fix cleared the residue the v5.4.0
checks were reporting, and `README.md` absorbed `quickstart.md` and the
stray `UPDATE_*.md` notes so there is one document instead of four.

Suite: **1,396 tests**, up from 1,366 (+11 price validation, +12 refetch
overlap, +7 ACL hardening).

### v5.4.0 — audit remediation (2026-08-12)

A full robustness / efficiency / security audit produced 40 findings; all 40
were addressed. The changes that alter observable behaviour:

*Data integrity*

- **A transient read failure can no longer destroy a store.**
  `load_earnings_history()` returned `None` both for "no store yet" and for
  "store exists but unreadable", and both flush helpers treated `None` as "no
  history" — writing the flush buffer as the *whole* store. One simulated
  `OSError(32)` destroyed 4,001 of 4,003 rows. Both flush paths (and
  `sector_map`, which had the same bug with no retry at all) now defer and
  retry. This path ran ~600 times per universe fill.
- **Dividends re-anchor the OHLCV cache.** `auto_adjust=True` back-adjusts
  for dividends as well as splits, but only splits triggered a re-download —
  so every ex-dividend date left a permanent discontinuity inside a cached
  file (19 of 20 payers drifting >0.5%, worst 1.76%). Self-healing: the next
  dividend per payer triggers one re-anchor.
- **Reconcile no longer destroys forward earnings dates.** It read its own
  inputs by exact `source ==` match out of the same row whose label it then
  rewrote, so pass #2 NaT'd the finviz forward date. Immutable
  `last_source` / `next_source` columns make each pass idempotent.
- **`verify_integrity` gained four checks** (`report_before_period_end`,
  `future_report_date`, `absurd_yoy`, `placeholder_no_actual`) and canonical
  saves now leave rolling `.autobak` backups — there was no automatic backup
  anywhere in the project before this.
- **finnhub and zacks reject rows with no reported EPS**, matching finviz.
  Placeholder rows occupied a quarter slot and suppressed the gap fill that
  would have replaced them.
- **Lowering a history-depth setting now asks first**, stating the row count
  it will drop.
- **A re-sent OHLCV bar contradicting the cache by >`PRICE_JUMP_PCT` is
  rejected** in favour of the cached bar.

*Performance*

- **Scans are ~2.8× faster on a cold cache** (224 s → 81 s on a
  14,300-ticker cache) via a `SCAN_MAX_WORKERS` (6) thread pool. Output is
  bit-identical; set it to 1 for the old serial path.
- **Per-scan earnings setup is built once per run**, not once per timeframe —
  a sequenced run rebuilt a 148k-row parquet up to 30 times.
- **Cached OHLCV reads are column-projected, tz-naive and float32**
  (10.4 ms → 1.9 ms per file), keyed by symbol so a refresh *replaces*
  rather than accretes toward a 1.6 GB ceiling.
- **Fills flush every 200 tickers, not 25.**

*Security*

- `scanner_data/` is ACL-restricted to the current user + SYSTEM on first run
  (see the v5.5.0 note above for the follow-up fix).
- Ticker symbols are validated against an **allowlist** before reaching a URL
  or filesystem path; the old denylist let `AAPL/../../admin` through.
- The NASDAQ symbol directory is fetched over **HTTPS**, falling back to
  anonymous FTP only on failure.
- `TRADE_SCANNER_FH_DATA_DIR` is gated to non-frozen runs, rejects UNC paths,
  and warns loudly when ignored.
- The Finnhub key suffix is gone from logs; `token=` is redacted from
  network-error messages.
- Cookie capture takes only the Imperva cookies it needs, and a DPAPI failure
  is a visible WARNING instead of silently writing plaintext.
- Exports neutralise CSV/XLSX formula injection.

*Deliberately not done, recorded so they aren't re-litigated*

- **Exe code signing** needs a certificate this environment cannot supply.
  `disable_windowed_traceback=True` (the actionable half) is set.
- **Re-enabling Firefox updates / the pop-up blocker** on the dedicated Zacks
  profile — both prefs exist to keep an unattended Imperva challenge working.
- **`ticker` as a category dtype** — categorical groupers change `groupby`
  semantics across several call sites; a correctness risk beyond the memory
  saved.
- **Proxy-based view filtering** in the results table. The full-model reset is
  already heavily optimised (124,608 ms → 363 ms); the low-risk half
  (pre-extracting rows) is done.

### v5.3.0 (2026-06-18)

Hotkey: adjustable return-click delay. Repository published publicly; the
GitHub release version now matches internal `__version__`.

### v5.2.0 (2026-06-17)

**Hotkey / TradeStation order-misfire fix** — tickers are typed lowercase so
`pyautogui`'s Shift-for-capitals cannot trigger Trade Bar order hotkeys.
**Finnhub 403 handling** — out-of-plan symbols route to the skip list without
counting toward the block-backoff streak. **Non-sequenced preset date
re-anchoring** — End moves to the most recent trading day and Start preserves
the saved span; sequenced runs keep exact dates. Dev-only
`TRADE_SCANNER_FH_DATA_DIR` override added.

### Earlier (2026-06)

Three waves landed in June 2026: **(1)** observability + version stamping and
the `Settings → Advanced…` user config; **(2)** a MainWindow decomposition
(`gui/earnings_coordinator.py`, `gui/blacklists.py`, `gui/exports.py`,
`gui/columns.py`), the shared `fill_framework.py` orchestrator, and scraper
resilience (drift-tolerant fallback parsers + a parse-failure spike alarm);
**(3)** new scan features — RVOL filter, ATR Stop column, watchlist diffing,
single-level undo delete, Quick Export, the in-app scan scheduler, the
cross-source EPS disagreement CSV, and opt-in launch-time OHLCV prefetch. A
follow-up reworked the **ADR% formula** to the classic ratio form
`mean(100 × (High/Low − 1))` with the default lookback 14 → 20, and added the
**$ADR filter + ADR Stop column + per-scan stop multipliers**.

A SEC EDGAR (GAAP) earnings source existed through 2026-05-31 and was
removed — GAAP figures aren't useful for this scanner's purpose, and every
remaining EPS source is single-basis (adjusted). The separate SEC
`company_tickers.json` download is retained purely as a **universe-building**
ticker source. Finviz took EDGAR's priority slot the same day.

---

## Critical invariants

These are properties the codebase depends on. Breaking any one is a regression worth catching in tests.

### Data layer
1. **`scanner_data/` is sacred** — no rebuild, no migration, no auto-cleanup ever wipes user data.
2. **Atomic writes** — every parquet/text write goes through `config.atomic_write_parquet` / `atomic_write_text`. Crash mid-write must never corrupt the canonical file.
3. **OHLCV cache is tz-naive** on disk and at access time. Benchmark loads in `run_scan` strip tz explicitly.
4. **Reference tickers** (`config.REFERENCE_TICKERS`) are excluded from scan results but always kept in the OHLCV cache for RS calculations.

### Pipeline layer
5. **`_compute_ticker` never raises** to the caller — exceptions are caught at the per-ticker level in `run_scan`, logged into `result.errors`.
6. **`_build_filter_stages` returns only enabled-non-display-only filters.** Display-only filters MUST be skipped to preserve the "compute but don't filter" semantic.
7. **`_compute_display_only_fails` mirrors `_build_filter_stages`** for every filter that has a `_display_only` flag. Drift between the two means the red-on-fail color shows for cells that wouldn't actually have been filtered.
8. **`compute_consecutive_beats` cadence test uses `period_ending`** (not `report_date`) — see BUG-9 analysis. Late filings shouldn't break beat streaks.
9. **NaN coercion**: any code that does `int(value)` where `value` could be a Pandas-NaN must use `_safe_streak` (or equivalent) — `bool(nan) is True` makes `int(value or 0)` a crash trap.

### GUI layer
10. **Filter ↔ Display Only mutex** at the GUI level — both checkboxes can't be on simultaneously per row.
11. **Threshold inputs are always editable** (in both Filter and Display Only modes). Display Only needs the threshold for red-on-fail.
12. **`ResultsTable.populate` is per-row try/except** — a bad row leaves an empty cell, never crashes the table.
13. **`ResultsTable.populate` yields to `processEvents()` every 200 rows** — keeps the GUI responsive at 15k+ rows.
14. **`ScanWorker.run`, `_on_scan_done`, and `_populate_row` are all wrapped in try/except** — uncaught exceptions in main-thread Qt slots can abort the exe under PyInstaller windowed mode on Windows.
15. **`LogPanel._append` flushes after every write** — so crash diagnostics survive an abort.

### Match-color subsystem
16. **`_earnings_aligned_dates` only contains earnings dates that match a NON-EARNINGS indicator date column.** No false alignment from gain_start_date (excluded — was BUG-2).
17. **Per-match randomization is seeded by `(ticker, date)`** — stable across re-renders, distinct across tickers.
18. **`_ALIGN_PALETTE` band**: hue ∈ [165°, 330°], brightness ≥ 150. No reds, yellows, greens, or dark colors. Test enforces.

### Earnings columns (Option B)

19. **Each of the 6 individual earnings columns gates on its own `_enabled OR _display_only`.** Off → column absent. No "always-on context" surfacing.
20. **`last_report_date` is produced whenever** at least one individual earnings column is active (v8.0.2 — it used to be dropped beside a beats or growth Q-1 Date). It is hidden by default through Hide Q Columns → "Last Report Date", like every non-beats earnings date column.
21. **Q-i column display gating is decoupled from streak length.** `_build_dynamic_columns` uses `_max_present(suffix)` to render every populated quarter (up to MAX_BEATS_QUARTERS=20), NOT `min(streak, present)`. The streak count drives only the green-text coloring inside `_populate_row`. This is what keeps post-streak earnings cells eligible for match-coloring against non-earnings indicator dates.
22. **`consec_*_beats_min = 0` is a valid threshold.** Spinbox minimum is 0, not 1. With min=0 the filter trivially passes everyone AND the display-only red-on-fail can never fire.
23. **`consec_*_beats_quarter_cap` is per-side, independent, and pool-defining.** EPS cap controls only the EPS side; Rev cap only the Rev side. Default 0 means no cap — and no cap means the FULL history, not MAX_BEATS_QUARTERS=20 (that constant is a display ceiling only; 95 live tickers have a longer streak than 20). Values 1-20 restrict the pool at the scanner level via `past_pref.head(cap)`, so the cap bounds both the populated `q*_*` columns and the streak `compute_consecutive_beats` can report.
24. **NaN handling for earnings filters is driven by TWO independent global flags — `ScanParams.earnings_dates_only` (gates `days_since/until` filters) and `ScanParams.earnings_data_only` (gates the 6 most-recent-quarter earnings filters + consec beats).** Per-row `*_include_no_data` flags were removed (9 of them). Both `_build_filter_stages` and `_compute_display_only_fails` consult these flags so funnel filtering and red-on-fail coloring stay consistent. Mask form: `(v >= t) | (v.isna() & nan_passes)` — NaN-safe in both branches.
25. **Dates ⊇ Data invariant.** A row passing the earnings-data filter MUST also pass the earnings-dates filter (data implies date). Enforced at both layers: the funnel masks for the dates filters explicitly OR in `_data_present_mask(df)` so a row with NaN date columns but populated data columns still passes; the view filter's dates check OR's in the data coverage mask. Tests: `test_earnings_dates_filter_respects_data_implies_date_invariant`, `test_view_filter_dates_supersets_data`.
26. **View-only filters (Earnings Dates / Earnings Data / Color Match Only)** affect display + export but NEVER the underlying scan results. `MainWindow._period_results` always holds the unfiltered scan output; `_apply_view_filters(df)` produces a fresh filtered copy on every render and on every export. Toggling a view filter off restores all rows without re-scanning.
27. **View-only "Earnings Data" coverage signal** = at least one non-NaN value across the 6 most-recent-quarter columns (`reported_eps`, `surprise_eps_*`, `reported_rev`, `surprise_rev_*`) OR any of the q-beats data columns (`q{1..20}_reported_eps`, `q{1..20}_surprise_*`, etc.). The q-beats inclusion lets a ticker pass when it has multi-quarter beats data even if its most-recent-quarter cells are NaN. Only columns actually present in the rendered df are checked.
28. **View-only "Earnings Dates" coverage signal** = at least one non-NaN value across calendar columns (`last_report_date`, `next_earnings_date`, `days_since_er`, `days_until_er`) OR any q-beats date column (`q{1..20}_report_date_eps`, `q{1..20}_report_date_rev`) OR any earnings DATA column (data ⇒ date). Always passes a strict superset of what the data view filter passes.
29. **View-only "Color Match Only" coverage signal** = `_earnings_aligned_dates` is a non-empty list. Empty list, NaN, or missing column all evaluate to "no match" → row dropped.

### Earnings source policy

32. **Per-`(ticker, period_ending)` priority dedup** runs at WRITE time inside `save_earnings_history` (gated on `dedup=True` which defaults to the value of `sort`). Canonical (dedup=True) saves leave at most one row per slot on disk; per-flush mid-fill writes (`sort=False, dedup=False`) can transiently leave multi-source slots, which is why read-side consumers (`get_ticker_history`, the scanner lookup) re-dedup. Priority chain: `finviz > zacks > finnhub`. Within the same source, the most-recently-updated row wins.
33. **Gap-fill across periods is preserved.** A single ticker can carry rows from multiple sources covering different fiscal-quarter slots — Finviz for most quarters + Zacks for a quarter Finviz hasn't pulled + Finnhub for a quarter neither covers. Only same-slot multi-source rows trigger the per-slot dedup.
36. **One-time `migrate_to_gap_fill_dedup` on first launch** re-dedups the on-disk parquet under the new per-slot priority. Sentinel at `scanner_data/.gap_fill_dedup_v1.done` prevents re-running. Dropped rows are preserved in `earnings_raw/`.
37. **Reconciler chain for earnings_dates is `nasdaq > yahoo > finviz > zacks > finnhub`.** Live calendar feeds outrank history-derived sources; among the history sources finviz leads (real announcement dates + times) and finnhub stays last.
38. **Auto-blacklisting is gated on definitive permanent misses only.** Transient failures (`rate_limited` / `forbidden` / `server_error` / `network` / `parse_error`) are NEVER auto-blacklisted — a rate-limit storm must not silently orphan thousands of good tickers.
39. **Block-recovery (`fill_framework.run_fill_loop`) rewinds once, then skips.** First block in a failure window rewinds to retry the cluster under fresh state. Second+ block in the same window advances past the cluster instead. Skipped tickers stay un-completed in the checkpoint so a future `gap_fill` picks them up.
40. **Checkpoint preserved on partial halts.** Only natural completion clears a bulk checkpoint. Block-triggered halts, user stops, parse-spike halts, and "stop" callback returns all preserve it so the next launch resumes — fixed after a prior buggy halt cleared the checkpoint and orphaned ~4200 already-processed tickers.
41. **ETF/ADR auto-skip applies to every earnings bulk + gap fill.** Computed dynamically from `universe.csv` flags via `_etf_adr_auto_skip_set()`; layered into the three combined-skip helpers. NOT persisted to per-source `*_blacklist.txt` files (universe refreshes flow through immediately). Spot fill uses a user-only skip check so the user can manually test an ETF / ADR if needed.

### Build / deploy

42. **`scanner_data/` must be moved OUT of the build output path before a rebuild, and back after.** Under `--onedir` it lives inside `dist/Trade_Scanner_FH/`, and `PyInstaller --noconfirm` deletes that directory wholesale — this is now the single most destructive thing a routine rebuild can do. Always verify the file count matches before and after. See [Build & deploy](#build--deploy).
43. **`__pycache__/` MUST be cleared before any rebuild.** Stale bytecode can mask source edits — burned us once with the multi-column-drag and Display-Only regressions.
44. **SEC contact email never lives in source.** `SEC_CONTACT_DEFAULT` in `config.py` is a non-functional placeholder; the SEC universe source stays dormant until a real contact email is supplied via the gitignored `scanner_data/sec_contact.txt` (Settings → Set SEC Contact Email…) or the `SEC_CONTACT_EMAIL` env var. The dev copy and the frozen bundle each need their own `sec_contact.txt` (under `trade_scanner_fh/scanner_data/` and `dist/Trade_Scanner_FH/scanner_data/` respectively). It must never appear in a release archive.

### 2026-06 additions

45. **`version_info.txt` mirrors `trade_scanner_fh.__version__`.** A version bump must update both; `tests/test_version_info.py` pins the sync (string fields AND numeric tuples). The VERSIONINFO resource carries no personal fields.
46. **`user_config.json` can never crash the app.** `config.load_user_config()` clamps int overrides to their declared ranges, validates types, and degrades to compiled defaults on a corrupt / non-object / unreadable file. `_USER_CONFIG_DEFAULTS` snapshots the compiled values BEFORE overrides so a deleted file always has a safe fallback.
47. **Watchlist-diff baselines are never poisoned.** A stopped/crashed scan must not overwrite the per-(preset, period) baseline in `scan_history.json`; one-off period labels are skipped; a diff/persist failure never blocks scan completion; corrupt `scan_history.json` / `schedules.json` degrade to empty state, not a crash.
48. **The parse-failure spike alarm halts loudly, preserves the checkpoint, and never blacklists.** ≥`PARSE_SPIKE_FAIL_PCT`% parse failures over ≥`PARSE_SPIKE_MIN_SAMPLE` attempts means the page format drifted — that's upstream's fault, not the tickers'. `FAIL_PARSE_ERROR` is reserved for genuinely unparseable pages; a readable-but-empty payload stays a coverage miss (FAIL_NOT_FOUND / FAIL_EMPTY).
49. **The launch-time OHLCV prefetch never contends with the startup updater.** It starts only after the update finishes (or is skipped), runs at most once per launch, is stoppable, and a mid-flight stop is safe (per-symbol loads are independent reads).
50. **Scheduled scans degrade gracefully unattended.** A schedule fire routes would-be modal dialogs to the log; it is skipped (and retried on a later tick) when a scan is already running, consumed for the day when the preset no longer exists, and each entry fires at most once per day.

### 2026-08 additions (v5.5.0)

51. **The incremental OHLCV window always re-requests the last cached bar.** The provider's newest daily bar is provisional for hours after the close, and the incremental path is the ONLY thing that would ever revisit it — starting at `last_date + 1` cemented whatever a post-close refill happened to capture. `config.OHLCV_REFETCH_OVERLAP_DAYS` must stay ≥ 0 (0 still re-requests the last day itself); there is deliberately no setting that restores the never-look-back behaviour.
52. **The corporate-action detector only considers bars AFTER `last_date`.** The refetch overlap re-downloads bars already on disk, so an unfiltered check would re-detect a dividend inside the overlap window and re-trigger the full-history re-anchor on every run, for every payer, until it aged out. `_bars_after` also normalises tz — `_last_cached_date` returns an aware timestamp from its full-read fallback and a naive one from the parquet-statistics fast path.
53. **`validate_ticker` checks price sanity, not just statistics.** Non-positive prices are always a defect; OHLC bound violations are compared against `config.OHLC_INVARIANT_TOL_PCT` (0.1%) because the provider's adjusted prices are rounded. Do NOT tighten the bound check to an exact comparison — it fires on ~21% of the store and buries the real defects.
54. **ACL hardening must never leave a file with an empty DACL.** `icacls /inheritance:r` applied to a FILE with `(OI)(CI)` grants produces no valid ACE, and an empty DACL denies everyone including the owner. Harden the directory alone, then `/reset` the children so they inherit. `tests/test_acl_hardening.py` runs the real `icacls` — a mock reproduces the bug happily.
55. **A release archive never contains `scanner_data/`.** It holds cookies, the SEC contact email, presets, scan history, and the local data stores. A fresh unzip is exactly `Trade_Scanner_FH.exe` + `_internal/`.

### 2026-08 additions (v6.0.0)

56. **A source response may only supersede the span it covers.** Stored rows older than the response's oldest `period_ending` are retained; everything from that quarter forward is replaced. This single rule is what lets a *full* response still withdraw a restated quarter while a *short* one cannot delete history it never mentioned — which is why a plain merge-by-key would be wrong. Do not "simplify" it back to replace-by-`(ticker, source)`.
57. **A fill may only retract what it owns.** Because reported values now merge across sources, a row can carry another source's value while its own `source` says otherwise. When a superseded row holds a value whose `*_source` names a different source and the incoming response has none of its own, the value rides across. Without this, every merged value erodes on the winning source's next refresh.
58. **Sources mix per column for reported actuals, never for the estimate cluster.** `estimated_*` and `surprise_*` come from `ESTIMATE_SOURCE` (finviz) alone, because the surprise is derived from that same estimate and actual — mixing providers across the pair asserts a relationship nobody computed. `eps_source` / `rev_source` exist because `source` can no longer answer "where did this number come from".
59. **Ingest requires an ACTUAL, not an EPS specifically.** A revenue-only quarter is real reported data; a scheduled-but-unreported quarter has neither figure and is still rejected. The property that keeps this safe is that `find_smart_refresh_candidates` keys coverage on `reported_eps`, so a revenue-only row is never counted as captured and cannot suppress its own completion. Finviz forward rows are excluded on the **announcement date**, not as a side effect of requiring an EPS.
60. **The session calendar comes from a cached reference ticker, never from `_NYSE_HOLIDAYS`.** That table starts at 2024 while OHLCV history reaches much further back, so a calendar-derived expectation reports ~10 phantom gaps per pre-2024 year. `config.OHLCV_GAP_REFERENCE_TICKER` must stay a liquid name that is always cached (it is a `REFERENCE_TICKERS` member).
61. **Gap repair is bounded and remembers its attempts.** Unbounded, the first sweep of a holed cache queues thousands of full re-downloads at provider pacing. And a hole that survives a rebuild is source-level — a real halt, or bars the provider lacks — so it must not be retried every launch.
62. **A report that finds nothing leaves its file alone.** Applies to `ohlcv_anomalies.csv` exactly as it does to `earnings_disagreements.csv`: rewriting unconditionally lets a two-ticker run erase a full sweep's findings.
63. **Every `DATA_DIR`-derived path used by a test must be redirected by the fixture.** Module-level `Path` constants bake the real `scanner_data/` at import, so patching `DATA_DIR` alone is not enough — tests wrote into the live tree twice during this audit. Prefer a call-time helper (`config.earnings_source_parquet()`) over a new module constant.

### 2026-09 additions (v6.3.0)

64. **A save may only rewrite the disagreement rows it actually compared.** Invariant 62 ("a report that finds nothing leaves its file alone") is necessary but not sufficient: a save with a *handful* of comparable slots passes it and still speaks for the whole file. Two concurrent sources finalize independently, so the write must be scoped to `_comparable_slots(frame)` — not gated on its count. Any future report that runs per-save and persists globally needs the same treatment.
65. **A blacklist intersection is only meaningful over the sources that will run.** `_trim_all_blocked_candidates` drops names *every* source has given up on; including a source the cycle never starts turns the AND into a filter that passes work nobody will do. Pass the real source set, and keep it in step with `config.FINNHUB_IN_AUTO_REFRESH`.
66. **A fill reconciles exactly once, at `_finalize_fill`.** Errored tickers gained no rows, so reconciling them adds nothing; a second pass is pure duplicate I/O. The crash path is the one place that legitimately needs its own reconcile, because `_finalize_fill` never ran there.
67. **A failure kind must distinguish permanent from transient.** A single HTTP bucket cannot, and reporting 404s as "transient" invites re-running work that will fail identically. New kinds belong in `TRANSIENT_FAIL_KINDS` or `PERMANENT_FAIL_KINDS`, and every classification site sets a detail string — the kind is for tallies, the detail is for humans.
68. **`manual` is a claim about intent — never use it as a fallback.** The re-check deliberately leaves curated entries alone, so a default of `manual` silently makes every unlabelled entry permanent. Unknown provenance is `unknown`. Existing labels are not rewritten: relabelling guesses at intent the code does not have.
69. **An attempt ledger stamps BEFORE the work, and degrades to "never tried".** Stamping after would re-queue every permanently-uncoverable name on each run, which is the churn the ledger exists to stop; an unreadable or corrupt ledger must re-offer rather than hide, so losing it costs a repeated fetch and never data. Both ledgers (`.ohlcv_gap_attempts.json`, `.earnings_gap_attempts.json`) follow this.
70. **A diagnostic that offers an action derives the action's targets from the same function that produced the finding.** `find_quarter_gap_tickers` backs both the `missing_quarter` count and the re-fetch button, so what is queued is by construction what was reported.
71. **Unifying filters must not change their defaults.** Beats, growth and acceleration now share one primitive, and each type's defaults are set so the shared implementation reproduces its prior behaviour exactly (beats `backward_only=True` / bridge 0 / strict `>`; the other two `longest` / bridge 1 / inclusive `>=`). A saved preset is a user's committed intent — a refactor may widen what is *possible*, never silently change what an existing configuration selects. `test_series_selectors.py` pins the parity against `compute_consecutive_beats` on real-shaped frames.
72. **Measure a series gap in fiscal order, never in arrival order.** `period_ending` is the right metric, but only over a frame sorted by `period_ending`. Measuring it across a `report_date`-ordered frame — which `compute_consecutive_beats` does — fabricates a hole whenever a late filing puts two quarters out of sequence, silently truncating a real streak.
73. **A diagnostic threshold must be dimensioned like the thing it measures.** An absolute-only EPS tolerance flags rounding on a large EPS and misses an order-of-magnitude error on a small one. Where a vendor's precision is the noise floor (zacks caps at 2 decimals), an absolute gate measures the vendor's formatting, not its data — so the EPS gate is absolute AND relative.
74. **To tell a systematic offset from noise, test its structure over time, not its size.** Magnitude, near-integer clustering and per-ticker variance all conflate the two. The lag-1 autocorrelation of the within-ticker log-ratio does not: noise is independent per quarter, a basis difference is the same multiplier every quarter. Score it over ALL overlapping quarters — scoring the flagged subset measures a selected sample, which is what made the first pass look like a basis story.
75. **Compare against a within-subject control, not a global one.** Seam steps benchmarked against all same-source steps looked alarming (28.1% vs 16.5%); benchmarked against each ticker's own steps the median seam is *below* normal. Any population whose membership is not randomly assigned needs the within-subject comparison.
76. **A destructive bulk action must be grouped by consequence, not by convenience.** "Add every failure to the skip list" treats a 404 and a parse error as the same event. They are opposites: one says the source will never cover this ticker, the other says the source just changed its page. `failure_kinds.classify` is the single place that judgement lives, an unknown kind defaults to the dangerous group, and a drift-guard test fails if any client emits a kind the taxonomy does not know.
77. **Never let the UI undo a safety property the pipeline enforces.** The parse-spike alarm halts a run and blacklists nothing when a format breaks. A one-click "add all failures" would reverse that at scale with no ceremony, so upstream-fault kinds are unchecked by default and take a second confirmation.
78. **"Gap" means one source's own missing coverage — never "no data anywhere".** Sources are deliberately independent; a ticker finviz covers is still a gap for zacks. The any-source question exists as `find_uncovered_tickers` and must never be wired to a per-source Gap Fill again. Two functions in different modules must not share a name when they answer different questions: the collision here differed by one keyword-only argument and silently changed what a fill targeted.
79. **A null metric value is a hole for some filters and a miss for others, and the difference is load-bearing.** `build_quarter_points(keep_valueless=...)` makes it explicit rather than implicit. `surprise_*_pct` is null often enough that reading a null as "quarter absent" would let a dead streak look live on 2.56% of tickers.

### 2026-09/10 additions (v6.4.0 – v8.2.0)

80. **Loading a preset replaces every hide set** (rows, columns, Hide Q types,
    Hide FV categories). It also resets every indicator row, and every row
    setting, that the preset doesn't mention back to its default (v8.0.0). A
    filter switched on for one scan must never ride into the next preset's scan.
81. **Finviz attribute values are current values, not point-in-time.** No
    history is kept; each is the same value in every period of a run,
    left-joined after compute, and only for the fields a panel row asked for. A
    missing or unreadable snapshot store never stops a scan (v7.0.0, v8.0.0).
82. **The colour engine (`gui/coloring.py`) is Qt-free and shared by the table
    and the Excel exporter.** The default rules reproduce the 7.0.2 renderer
    cell for cell (`test_v8_coloring.py` oracle, amended only for the N/A rule).
83. **Rows and columns are hidden, never deleted.** Hiding is applied in
    `_apply_view_filters`, the one path every render and export takes. Only
    Ticker is unhideable (v8.0.0).
84. **Every P/S metric is N/A unless a split falls inside the window it
    measures** (`% Gain P/S`, `P/S Start`, `RS S&P P/S`). `RS S&P P/S` uses the
    RS row's own window: its lookback, or the scan window when Scan Window is
    ticked (v8.2.0).
85. **New output columns join the layout on the right.** Extra Q-X blocks
    extend their own side's run. A scan with no results leaves the saved order
    alone (v8.0.2).
86. **A null re-send never replaces a priced cached bar,** and a flagged
    session is followed per ticker until repaired or dismissed. A partial run
    can never clear it (v8.0.1).

### v9.0.0 additions

87. **A filter family is one registry declaration.** `filters/registry.py`
    generates `ScanParams`, the compute order, the funnel, the Display Only
    flags, the panel rows, the result columns and the header tooltips from
    each `FilterSpec`. One `Check` yields both the funnel stage and the Display
    Only flag, so invariant 7 holds by construction. A new family is a spec,
    a pure function and tests; never a hand edit of those lists.
88. **Every family declares whether it is point-in-time.** It reads only data
    known at the scan's End (reports dated on or before End, bars up to End),
    or it says it doesn't (`point_in_time=False`: the finviz snapshot rows, the
    FCF / NI proxy, Sector / Industry, and the dates of the *next* report).
    The backtest refuses the latter unless `allow_non_pit`, and every report
    lists them.
89. **The command line and the window run the same scan.** `runspec.resolve`
    → `panel_state` → `periods.run_periods` → `run_scan`; the window's
    widgets only hold state. `cli.py` imports no Qt (pinned in a fresh
    process).
90. **A run spec is read-only unless it asks and is allowed.** No launch
    passes, no scan history, no store writes; results are refused inside the
    data folder. The one write, the revisions pre-pass, needs
    `--allow-writes`.
91. **In a backtest only the outcome step reads past the as-of date.** Scans
    run with End = the date through the same resolver; outcomes are measured
    afterwards. The scan cache key is the resolved spec, the store's
    fingerprint and the scan code, with the statistics module excluded, so
    re-scoring never re-scans.
92. **The Scorecard's correction counts every test.** The family is the
    declared primary metrics × the variants (plus Q1 − Q5 for a ranked
    variant), and Holm adds every ledger test on overlapping dates. A variant
    whose signals are its base is never lift-tested.
93. **Estimate revisions merge, never replace.** A fetch supersedes only the
    span of each series it carries; an unreadable file is moved aside, never
    overwritten. `earnings_history.parquet` is untouched by revisions.
94. **The score orders, it never qualifies.** Hard filters decide
    eligibility; the score ranks the survivors, and Keep top N is the only
    stage it adds. A zero-volume ticker is left out of scoring entirely. A
    preset without `score_config` loads with scoring off.
95. **Sector resolution is layered and overrides are the owner's.** Sector
    map < finviz < override. A standard override sector moves the RS ETF; a
    custom one never does. No fill writes `sector_overrides.csv`, and no
    preset carries it.
96. **A page with no sector or industry is a checked marker, and a marker
    never erases known values.** It stops the attribute refresh from asking
    again; it cannot blank a sector an earlier fetch found.
97. **The filter pane is presentation only.** Every row exists from the start
    and owns its value; which category is showing cannot change a scan, a
    preset or a spec.
98. **A test run writes nothing outside its temp folders.** Every
    `DATA_DIR`-derived constant is registered in `config.DATA_DIR_PATHS` and
    redirected by the fixtures; newer paths resolve at call time
    (`config.data_path`), and the sector files are sealed in `conftest.py`.
99. **One engine for every data refresh** (9.4.0). The command line, a
    scheduled job and a refresh handed to the open app all run `refresh.run`;
    the app's own launch chain and menus call the same fill functions, the
    same OHLCV updater (`ohlcv_update`) and the same store passes
    (`startup_passes`). A refresh holds the one-copy guard; with the app open
    it is handed over, never run beside it.
100. **The refresh clock belongs to the data folder** (9.4.0).
    `refresh_state.json` is read with the app's registry value as a fallback
    (the newer wins), and both are written; tests never read the real
    registry (`app_prefs._BACKEND`).
101. **Days Since ER and the current-quarter data describe the same report**
    (9.4.0): the newest real history report known at End overrides the
    calendar when it is the same report (≤ 3 days) or a newer quarter.
102. **A scheduled refresh never waits for a person** (9.4.1). Its start
    window defaults to the background after 60 seconds (closing it or Esc
    is the background too), it never shows with the app open or for a
    typed command, and the tests seal it (`jobs._ASK`, `jobs._LAUNCH`) so
    no test can show it or start the app.
103. **Showing a job's progress can never harm the job** (9.5.0). The
    progress window is another process and only reads; a progress file that
    can't be written is skipped (`job_progress` never raises into the job);
    only Stop ends a job, and it asks first. A run is *running* while it
    holds its mutex, not because a file says so.
104. **A stopped scan writes nothing** (9.5.0). Half a scan would replace the
    last good results file and the baseline of `new`
    (`runspec.Stopped`, exit code 5).
105. **Cookies count when a real request has passed with them** (9.5.0). The
    Zacks Firefox works where nobody sees it, so "the tokens are there" is not
    enough to close it: refused cookies would send it round for ever. Tests
    never start a browser or try cookies (the conftest seals both).
106. **A job that follows another starts from that job's own end** (9.5.0):
    after everything in it, never after a failure or a stop, and only once.
    What the open app takes over, the app finishes (`jobs.follow`).
107. **A failed request is never a result** (10.0.0). Not an update, not "not
    found", not "done": a loop counts it, asks it again, and a step that lost too
    many isn't stamped as finished.
108. **A store that couldn't be read is never replaced by the new rows alone**
    (10.0.0, `safe_store.py`). The save is refused and the file kept.
109. **A refused Zacks page is checked before it counts as a block** (10.0.0): an
    unknown symbol is answered with the same page
    (`zacks_browser.really_blocked`).
110. **A scheduled refresh always has someone watching** (10.0.0). The job hands it
    to the app and stays until the app reports the end; if the app dies or never
    comes up, the job does it (`jobs.hand_to_app`).
111. **The skip lists have more than one writer** (10.0.1). Reading one, changing
    it and writing it back happens inside `skiplists.exclusive()`, and the app
    takes over the file's changes before it uses or saves its copy
    (`gui/skip_sync.py`). Never write a window's set back as it is.
112. **What the user put on a skip list stays** (10.0.1). Its reason is `manual`;
    no refresh, sweep or fill takes it off or asks about it. Only *Re-check
    Stale Skips…* with `manual` ticked does, and the user ticks that.
113. **"Filled" is not "new"** (10.0.1). A source that answers with the quarters
    already on file has filled a ticker; whether a newer one came is
    `fill_framework.take_newer`. Judge a refresh by that.
114. **Who a source is asked about is one rule** (10.0.1): `Run.left_out` in the
    engine, `_auto_skip_set` in the app, both from
    `config.EARNINGS_ADR_SOURCES`.
115. **An empty date means "not learned", never "taken back"** (10.0.1). A source's
    known date is dropped only by naming it: `earnings_cache.record_source_dates(…,
    withdrawn=…)`, which the Nasdaq sweep does for dates that moved on
    (`nasdaq_fill._moved_on`). It needs both: the day was read again without the
    ticker, and a new date is listed within `EARNINGS_MOVED_DATE_DAYS`.
116. **The dates of splits and dividends don't prove the prices are converted**
    (10.0.2). Yahoo sends some late and takes some back, so trap 52's check
    can't see them. `data_engine._basis_moved` compares the prices of the days asked
    again instead: one factor from the oldest of them on (`OHLCV_BASIS_TOL`) means
    another basis. It must keep leaving out the last stored bar and days another
    source filled, or every evening's corrections re-download the store.
117. **A test's made-up Yahoo prices must match the stored ones** (10.0.2). A close
    that is 1% off on every day is another basis now, so the whole history is asked
    for. Use a difference under 0.1%, or put it on the last day only.

---

## Disclaimer

**This software is for informational and educational purposes only and does not constitute financial advice, investment advice, trading advice, or any other kind of advice.** You should not treat any of the software's output as a recommendation to buy, sell, or hold any security or financial instrument.

The developer(s) of this software:

- Make no representations or warranties regarding the accuracy, completeness, or reliability of any data, calculations, or scan results produced by this application.
- Are not responsible for any financial losses, damages, or other consequences arising from the use of this software or reliance on its output.
- Do not guarantee that the data sourced from third-party providers (including but not limited to Yahoo Finance, NASDAQ, SEC EDGAR, Zacks, Finviz, Finnhub, or any future provider) is accurate, timely, or complete.
- Accept no liability whatsoever for any order, trade, or other action accidentally or unintentionally triggered by the automated input features (HOTKEY mode / Send to Watchlist) interacting with your trading or order-entry software.

**Automated-input / hotkey safety — test in a simulator first.** HOTKEY mode and Send to Watchlist send simulated mouse clicks and keystrokes into whatever external application is focused, including order-entry platforms. Those keystrokes can be intercepted by your trading software's own hotkeys and may trigger unintended orders. **You must test all autohotkey functionality with YOUR specific order-entry software in simulated / paper-trading mode before using it for live trading.** Verify the full click-and-type sequence behaves as expected against your exact platform and configuration; you assume all risk for any orders it produces.

**Use at your own risk.** All investment decisions should be made based on your own research and judgment, ideally in consultation with a qualified financial professional. Past performance of any security identified by this scanner is not indicative of future results.

The Zacks scraper is built on a derivation of [TinyEarn](https://github.com/hussien-hussien/TinyEarn) (© 2018–2020 Hussien Hussien, MIT licensed) and uses TLS impersonation to bypass Imperva's bot-detection layer. Users are responsible for ensuring their use of this scraper complies with Zacks' terms of service.
