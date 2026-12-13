"""The earnings-history sources, described once (v9.0.0).

Each `EarningsSource` names everything the GUI used to hand-copy per source:
its Data-menu group, its skip list (file, in-memory set, saver, label), its
fill worker and the window attribute that holds it, its progress-bar colour,
and — for the sources that run on `fill_framework.run_fill_loop` — the text
and hooks the generic Bulk / Gap / Spot / Stop handlers need
(`gui/source_fills.py`).

Qt-free on purpose: the descriptor is data. Everything it names is resolved by
attribute at CALL time (window methods, fill-module functions, worker
classes), so a test that patches any of them keeps working.

Adding a framework-based source is one `EarningsSource` here plus its fill
module (`<key>_fill.py` with `bulk_fill_<key>`, `gap_fill_<key>`,
`spot_fill_<key>`, `find_<key>_gap_tickers`) and a worker subclass of
`gui.workers.SourceFillWorker`. Zacks predates the framework's GUI surface
(Imperva pause, cookie capture) and keeps its own handlers; its descriptor
still drives the menu group, the skip list and the progress panel.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Optional


@dataclass(frozen=True)
class MenuItem:
    text: str
    tooltip: str
    slot: str                      # MainWindow attribute the action triggers
    arg: Optional[str] = None      # passed to the slot (late-bound lambda)
    keep_as: Optional[str] = None  # also store the QAction on the window


@dataclass(frozen=True)
class EarningsSource:
    key: str                # "finviz" — the `source` value in the stores
    name: str               # "Finviz" — capitalised, starts a sentence
    prose: str              # how running text names it: "finviz" / "Finnhub"
    color: str              # progress-panel bar colour
    menu_title: str
    menu: tuple[MenuItem, ...]
    skip_path_attr: str     # MainWindow class attr holding the skip-list path
    skip_attr: str          # MainWindow set attr
    skip_saver: str         # MainWindow method that persists the set
    worker_attr: str        # MainWindow attr holding the running worker
    skip_editor_intro: str = ""   # Edit <Source> Skip List... explanation (rich text)
    skip_placeholder: str = ""    # the editor's empty-box hint
    # ── framework sources only (None for zacks) ──
    worker_class: Optional[str] = None      # in gui.workers
    fill_module: Optional[str] = None       # trade_scanner_fh.<module>
    empty_signal: Optional[str] = None      # worker signal: ticker not covered
    empty_kwarg: Optional[str] = None       # fill kwarg the worker passes it to
    empty_slot: Optional[str] = None        # MainWindow slot growing the skip set
    auto_added_attr: Optional[str] = None   # MainWindow counter of auto-adds
    combined_skip: Optional[str] = None     # MainWindow method → full skip set
    key_check: Optional[str] = None         # MainWindow precheck (finnhub key)
    bulk_prompt: str = ""
    bulk_note: str = ""                     # worker's opening log line suffix
    spot_empty_message: str = ""            # "{norm}" is substituted
    auto_added_message: str = ""            # "{n}", "{total}" substituted

    @property
    def skip_label(self) -> str:
        return f"{self.prose} skip list"

    @property
    def start_method(self) -> str:
        return f"_start_{self.key}_worker"

    @property
    def done_slot(self) -> str:
        return f"_on_{self.key}_done"


_ZACKS = EarningsSource(
    key="zacks", name="Zacks", prose="Zacks", color="#9b6cd6",
    menu_title="— Earnings (Zacks — second priority) —",
    menu=(
        MenuItem(
            "Bulk Fill Earnings (Zacks)",
            "Scrape full per-quarter EPS + revenue history from Zacks for the "
            "entire universe. Multi-hour run — use only on first setup or when "
            "doing a deliberate full refresh.",
            "_bulk_fill_zacks"),
        MenuItem(
            "Gap Fill Earnings (Zacks)",
            "Run Zacks against tickers that have NO Zacks-source rows yet in "
            "earnings_history.parquet. Tickers finviz / Finnhub already cover "
            "ARE included — Zacks coverage is independent.",
            "_gap_fill_zacks"),
        MenuItem(
            "Spot Fill Earnings (Zacks)...",
            "Fetch ONE ticker from Zacks on demand. Bypasses the ETF/ADR "
            "auto-skip (you typed the symbol); only the user-curated skip "
            "lists block it.",
            "_spot_fill_zacks"),
        MenuItem(
            "Stop Zacks Fill",
            "Stop a running Zacks fill operation.",
            "_stop_zacks_fill"),
        MenuItem(
            "Set Zacks Cookies...",
            "Paste a fresh `key=value; key=value; ...` cookie string from a "
            "logged-in browser session. Required to bypass Imperva when the "
            "default impersonated TLS handshake gets flagged.",
            "_set_zacks_cookies_dialog"),
        # Kept on the window so the Imperva auto-pause path can disable the
        # action while a cookie-wait is in flight.
        MenuItem(
            "Refresh Zacks Cookies (Open Browser)...",
            "Get new cookies from Firefox on the Zacks profile (kept under "
            "scanner_data/firefox_zacks_profile/). Firefox works out of sight, "
            "the cookies are tried with one real request, and it closes by "
            "itself. Its window comes up only when that doesn't work: answer "
            "the CAPTCHA or login it shows. Use Settings → Set Cookie "
            "Browser Monitor to pin that window to a specific monitor.",
            "_refresh_zacks_cookies_action",
            keep_as="act_zacks_open_cookie_browser"),
        MenuItem(
            "Show Last Zacks Failures...",
            "Per-ticker breakdown of the most recent Zacks fill's "
            "failures, grouped by cause: Imperva blocks, tickers Zacks "
            "doesn't cover (auto-added to the Zacks skip list), HTTP "
            "errors, parse errors.",
            "_show_source_failures", arg="zacks"),
        MenuItem(
            "Edit Zacks Skip List...",
            "View and edit the Zacks-only skip list — tickers known "
            "not to be on Zacks (ETFs / ADRs / delisted). Auto-populated "
            "by failed Zacks lookups and by the bulk-fill ETF/ADR "
            "pre-skip. Honored ONLY by Zacks fills; OHLCV / sector / "
            "scan / Finn+YH paths still see these tickers normally.",
            "_show_zacks_skip_list_editor"),
    ),
    skip_path_attr="_ZACKS_BLACKLIST_FILE", skip_attr="_zacks_blacklist",
    skip_saver="_save_zacks_blacklist", worker_attr="_zacks_worker",
    skip_editor_intro=(
        "Tickers in this list are <b>skipped only by Zacks earnings "
        "fills</b> (in addition to the universal blacklist). OHLCV "
        "downloads, sector fills, scans, and Finn+YH earnings all "
        "still see these tickers normally.\n\n"
        "Auto-populated by:\n"
        "  • Failed Zacks lookups classified as 'not on Zacks' "
        "(every fill)\n"
        "  • Bulk Fill Earnings (Zacks): pre-skip pass over "
        "universe.csv ETF/ADR flags"
    ),
    skip_placeholder="e.g.\nAAPL\nQQQ\nSPY",
)

_FINVIZ = EarningsSource(
    key="finviz", name="Finviz", prose="finviz", color="#4a90d9",
    menu_title="— Earnings (Finviz — top priority) —",
    menu=(
        MenuItem(
            "Bulk Fill Earnings (Finviz)",
            "Scrape finviz earnings for the entire universe (ex-ETF/ADR "
            "and ex-blacklist). One request per ticker at a deliberately "
            "slow pace — intended to run OVERNIGHT (~11 hrs for a ~10k "
            "universe). Resumable: a killed run picks up from the last "
            "checkpoint on the next launch.",
            "_bulk_fill_finviz"),
        MenuItem(
            "Gap Fill Earnings (Finviz)",
            "Run finviz against tickers that have NO finviz-source rows "
            "yet in earnings_history.parquet. Tickers Zacks / Finnhub "
            "already cover ARE included — finviz coverage is independent.",
            "_gap_fill_finviz"),
        MenuItem(
            "Spot Fill Earnings (Finviz)...",
            "Fetch one ticker's finviz earnings on demand and write its "
            "rows immediately.",
            "_spot_fill_finviz"),
        MenuItem(
            "Stop Finviz Fill",
            "Stop a running finviz fill operation.",
            "_stop_finviz_fill"),
        MenuItem(
            "Show Last Finviz Failures...",
            "Per-ticker breakdown of the most recent Finviz fill's failures, grouped by cause and by whether the cause is a property of the ticker, the moment, or Finviz itself. Tick the kinds you want and add just those to the Finviz skip list. Persisted to scanner_data/finviz_failures.csv, so an overnight fill is still reviewable in the morning.",
            "_show_source_failures", arg="finviz"),
        MenuItem(
            "Edit Finviz Skip List...",
            "View and edit the finviz-only skip list. Auto-populated by "
            "tickers finviz doesn't cover (no earningsData — ETFs, funds, "
            "brand-new listings). Honored ONLY by finviz fills.",
            "_show_finviz_skip_list_editor"),
    ),
    skip_path_attr="_FINVIZ_BLACKLIST_FILE", skip_attr="_finviz_blacklist",
    skip_saver="_save_finviz_blacklist", worker_attr="_finviz_worker",
    skip_editor_intro=(
        "Tickers in this list are <b>skipped only by finviz earnings "
        "fills</b> (in addition to the universal blacklist). OHLCV "
        "downloads, sector fills, scans, and other earnings sources "
        "all still see these tickers normally.\n\n"
        "Auto-populated by tickers finviz doesn't cover (no "
        "<code>earningsData</code> — ETFs, funds, brand-new listings)."
    ),
    skip_placeholder="e.g.\nQQQ\nSPY\nVTI",
    worker_class="FinvizFillWorker", fill_module="finviz_fill",
    empty_signal="empty_identified", empty_kwarg="on_empty_identified",
    empty_slot="_on_finviz_empty_identified",
    auto_added_attr="_auto_added_finviz_skips",
    combined_skip="_combined_finviz_skip_set",
    bulk_prompt=(
        "This scrapes finviz earnings for every ticker in your "
        "universe that isn't an ETF/ADR or on a skip list.\n\n"
        "One request per ticker at a deliberately SLOW pace to stay "
        "under finviz's rate limit — estimated ~11 hours for a ~10k "
        "universe. Intended to run overnight.\n\n"
        "Progress is checkpointed every 25 tickers — a kill mid-run "
        "resumes from the last checkpoint on next launch.\n\n"
        "Continue?"
    ),
    bulk_note="(slow overnight pace — may run many hours)",
    spot_empty_message=(
        "Finviz has no earnings for {norm} (likely an ETF / "
        "fund / uncovered) — added to finviz skip list."
    ),
    auto_added_message=(
        "Finviz fill: added {n} uncovered ticker(s) to finviz skip list "
        "(now {total} total)."
    ),
)

_FINNHUB = EarningsSource(
    key="finnhub", name="Finnhub", prose="Finnhub", color="#3aa676",
    menu_title="— Earnings (Finnhub — deep history) —",
    menu=(
        MenuItem(
            "Bulk Fill Earnings (Finnhub)",
            "Pull /stock/earnings + /calendar/earnings for the entire "
            "universe. Two API calls per ticker @ ~52/min — ~9.5 hours "
            "for a 15k universe. Resumable: a killed run picks up from "
            "the last checkpoint on the next launch.",
            "_bulk_fill_finnhub"),
        MenuItem(
            "Gap Fill Earnings (Finnhub)",
            "Run Finnhub against tickers that have NO Finnhub-source "
            "rows yet in earnings_history.parquet. Tickers Zacks already "
            "covers ARE included — Finnhub coverage is independent.",
            "_gap_fill_finnhub"),
        MenuItem(
            "Spot Fill Earnings (Finnhub)...",
            "Fetch one ticker on demand and write its rows immediately. "
            "Useful when a freshly-listed ticker isn't covered by the "
            "last bulk.",
            "_spot_fill_finnhub"),
        MenuItem(
            "Stop Finnhub Fill",
            "Stop a running Finnhub fill operation.",
            "_stop_finnhub_fill"),
        MenuItem(
            "Show Last Finnhub Failures...",
            "Per-ticker breakdown of the most recent Finnhub fill's failures, grouped by cause and by whether the cause is a property of the ticker, the moment, or Finnhub itself. Tick the kinds you want and add just those to the Finnhub skip list. Persisted to scanner_data/finnhub_failures.csv, so an overnight fill is still reviewable in the morning.",
            "_show_source_failures", arg="finnhub"),
        MenuItem(
            "Edit Finnhub Skip List...",
            "View and edit the Finnhub-only skip list. Auto-populated "
            "by tickers whose /stock/earnings response is empty (ETFs, "
            "funds, recently-IPO'd, delisted). Honored ONLY by Finnhub "
            "fills.",
            "_show_finnhub_skip_list_editor"),
    ),
    skip_path_attr="_FINNHUB_BLACKLIST_FILE", skip_attr="_finnhub_blacklist",
    skip_saver="_save_finnhub_blacklist", worker_attr="_finnhub_worker",
    skip_editor_intro=(
        "Tickers in this list are <b>skipped only by Finnhub earnings "
        "fills</b> (in addition to the universal blacklist). OHLCV "
        "downloads, sector fills, scans, and Zacks earnings all still "
        "see these tickers normally.\n\n"
        "Auto-populated by tickers whose <code>/stock/earnings</code> "
        "response is <code>[]</code> — Finnhub doesn't cover them "
        "(ETFs, funds, recently-IPO'd, delisted)."
    ),
    skip_placeholder="e.g.\nQQQ\nSPY\nVTI",
    worker_class="FinnhubFillWorker", fill_module="finnhub_fill",
    empty_signal="etf_identified", empty_kwarg="on_etf_identified",
    empty_slot="_on_finnhub_etf_identified",
    auto_added_attr="_auto_added_finnhub_skips",
    combined_skip="_combined_finnhub_skip_set",
    key_check="_check_finnhub_key_or_warn",
    bulk_prompt=(
        "This pulls 5 years of EPS + revenue + announcement-date "
        "history for every ticker in your universe that isn't on the "
        "Finnhub skip list.\n\n"
        "Two API calls per ticker @ ~52/min — estimated ~9 hours for "
        "a 15k-ticker universe.\n\n"
        "Progress is checkpointed every 25 tickers — a kill mid-run "
        "resumes from the last checkpoint on next launch.\n\n"
        "Continue?"
    ),
    bulk_note="(may run several hours)",
    spot_empty_message=(
        "Finnhub returned empty for {norm} (likely an ETF / "
        "fund / uncovered) — added to Finnhub skip list."
    ),
    auto_added_message=(
        "Finnhub fill: added {n} ETF / uncovered ticker(s) to Finnhub skip "
        "list (now {total} total)."
    ),
)

#: Dedup priority order (finviz > zacks > finnhub) — also the progress panel's
#: bar order and the smart refresh's launch order.
SOURCES: tuple[EarningsSource, ...] = (_FINVIZ, _ZACKS, _FINNHUB)
#: The Data menu lists the groups in their historical order.
MENU_ORDER: tuple[str, ...] = ("zacks", "finviz", "finnhub")
BY_KEY: dict[str, EarningsSource] = {s.key: s for s in SOURCES}


def get(key: str) -> EarningsSource:
    return BY_KEY[key]
