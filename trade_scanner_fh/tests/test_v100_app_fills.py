"""10.0.0: the app's own fills follow the refresh's rules - Zacks after Finviz,
new cookies only for a real block, one way onto the skip lists - and an
unfinished price update is not taken for a finished one."""
from __future__ import annotations

from types import SimpleNamespace

import pytest

from trade_scanner_fh import asks
from trade_scanner_fh import zacks_browser as zb
from trade_scanner_fh.gui import earnings_coordinator as ec
from trade_scanner_fh.gui import main_window as mw
from trade_scanner_fh.gui import workers


class Worker:
    def __init__(self, on=True, **kw):
        self.on = on
        self.__dict__.update(kw)

    def isRunning(self):
        return self.on


class Win:
    """What the smart refresh needs of the window; `started` says what ran."""

    def __init__(self):
        self.lines, self.started, self.finished = [], [], []
        self.log_panel = SimpleNamespace(write_line=self.lines.append)
        self.status = SimpleNamespace(showMessage=lambda s: None)
        self._finviz_worker = self._zacks_worker = self._finnhub_worker = None
        self._finviz_blacklist, self._auto_added_finviz_skips = set(), 0
        self._app_refresh = SimpleNamespace(running=lambda: False)

    def _get_universe_symbols(self):
        return ["AAA", "BBB", "OWED"]

    def _zacks_skip_set(self):
        return {"ZSKIP"}

    def _combined_finviz_skip_set(self):
        return {"FSKIP"}

    def _combined_finnhub_skip_set(self):
        return set()

    def _start_finviz_worker(self, syms, skip, *, mode, label):
        self.started.append(("finviz", list(syms)))
        self._finviz_worker = Worker()

    def _start_zacks_worker(self, syms, *, mode, label):
        self.started.append(("zacks", list(syms)))
        self._zacks_worker = Worker()

    def _start_finnhub_worker(self, syms, skip, *, mode, label):
        self.started.append(("finnhub", list(syms)))

    def _earn_prog_finish(self, key, filled, errors):
        self.finished.append((key, len(self.started)))

    def _earn_threads_active(self):
        return bool(self._finviz_worker and self._finviz_worker.isRunning())


@pytest.fixture
def coord(_qapp, monkeypatch):
    c = ec.EarningsRefreshCoordinator(Win())
    c._earn_prog_state, c._earn_prog_bars = {k: {} for k in c._EARN_SOURCES}, {}
    c._earn_prog_panel = SimpleNamespace(setVisible=lambda on: None)
    c._earn_stop_btn = SimpleNamespace(setEnabled=lambda on: None, setText=lambda s: None)
    monkeypatch.setattr(asks, "ask_list", lambda source, due, *, skip, universe:
                        [t for t in due if t not in skip] + (["OWED"] if source == "zacks" else []))
    return c


def test_zacks_waits_for_finviz(coord):
    win = coord.win
    coord._launch_smart_refresh_workers(["AAA", "BBB"], include_finnhub=False)
    assert win.started == [("finviz", ["AAA", "BBB"])], "not side by side"
    win._finviz_worker.on = False
    coord._on_finviz_done(2, 0)
    assert win.started[1] == ("zacks", ["AAA", "BBB", "OWED"]), "with what it owes"
    assert win.finished == [("finviz", 2)], "the panel never sees nothing running in between"
    coord._on_finviz_done(1, 0)                       # a later Finviz fill on its own
    assert len(win.started) == 2


def test_finnhub_does_not_wait(coord):
    coord._launch_smart_refresh_workers(["AAA"], include_finnhub=True)
    assert [s for s, _t in coord.win.started] == ["finviz", "finnhub"]


def test_a_sample_run_asks_only_its_sample(coord):
    coord._launch_smart_refresh_workers(["AAA"], due=False, include_finnhub=False)
    coord._on_finviz_done(1, 0)
    assert coord.win.started == [("finviz", ["AAA"]), ("zacks", ["AAA"])]


def test_with_finviz_busy_zacks_starts_now(coord):
    coord.win._finviz_worker = Worker()                # a fill someone started
    coord._launch_smart_refresh_workers(["AAA"], include_finnhub=False)
    assert coord.win.started == [("zacks", ["AAA", "OWED"])]


@pytest.mark.parametrize("why", ["stopped", "refresh", "zacks"])
def test_when_zacks_does_not_start(coord, why):
    win = coord.win
    coord._launch_smart_refresh_workers(["AAA"], include_finnhub=False)
    if why == "stopped":
        win._finviz_worker.request_stop = lambda: None
        coord._stop_all_earnings_fills()
    elif why == "refresh":
        win._app_refresh.running = lambda: True        # it asks Zacks itself
    else:
        win._zacks_worker = Worker()
    coord._on_finviz_done(0, 0)
    assert [s for s, _t in win.started] == ["finviz"]


# ── a refused page in the app ─────────────────────────────────────────────

def test_the_app_asks_a_known_company_first(_qapp, monkeypatch):
    w = workers.ZacksFillWorker(["A"], set(), mode="targeted")
    lines, dialogs = [], []
    w.log_msg.connect(lines.append)
    w.imperva_block_detected.connect(dialogs.append)
    monkeypatch.setattr(zb, "really_blocked", lambda session: False)
    assert w._on_imperva_block(5, object()) == "skip"
    assert dialogs == [] and f"while {zb.TRIAL_TICKER} was answered" in lines[0]
    monkeypatch.setattr(zb, "really_blocked", lambda session: True)

    def answer(count):                                 # what the dialog would do
        w._block_decision = "stop"
        w._block_resume_event.set()
    w.imperva_block_detected.connect(answer)
    assert w._on_imperva_block(5, object()) == "stop" and dialogs == [5]


# ── the skip lists ────────────────────────────────────────────────────────

def test_one_empty_answer_is_not_a_skip_entry(monkeypatch):
    win = mw.MainWindow.__new__(mw.MainWindow)
    win._finviz_blacklist, win._finnhub_blacklist, win._skip_reasons = set(), set(), {}
    win._auto_added_finviz_skips = win._auto_added_finnhub_skips = 0
    win._normalize_ticker = lambda s: s.strip().upper()
    asked, answer = [], [False]
    monkeypatch.setattr(asks, "empty_answer",
                        lambda source, t: asked.append((source, t)) or answer[0])
    win._on_finviz_empty_identified("new")
    win._on_finnhub_etf_identified("new")
    assert asked == [("finviz", "NEW"), ("finnhub", "NEW")]
    assert not win._finviz_blacklist and not win._finnhub_blacklist and not win._skip_reasons
    answer[0] = True
    win._on_finviz_empty_identified("old")
    win._on_finnhub_etf_identified("old")
    assert win._finviz_blacklist == {"OLD"} == win._finnhub_blacklist
    assert win._skip_reasons == {"finviz": {"OLD": "empty"}, "finnhub": {"OLD": "empty"}}


# ── the price update's stamp ──────────────────────────────────────────────

@pytest.mark.parametrize("worker,stamped", [
    ({}, True), ({"incomplete": ""}, True),
    ({"incomplete": "Yahoo didn't answer for 900 of 14,776 tickers"}, False),
    ({"gave_up": True}, False), ({"crashed": True}, False)])
def test_only_a_whole_update_counts_as_done(monkeypatch, worker, stamped):
    win = mw.MainWindow.__new__(mw.MainWindow)
    said, stamps = [], []
    label = SimpleNamespace(setText=lambda s: None, setStyleSheet=lambda s: None)
    for name, value in {
            "_update_worker": Worker(False, _stop=None, **worker), "_update_label": label,
            "log_panel": SimpleNamespace(write_line=said.append),
            "status": SimpleNamespace(showMessage=lambda s: None), "_symbols": [],
            "_mark_update_label_suspects": lambda: None, "_earnings_auto_refresh_ref": [False],
            "_arm_or_run_smart_refresh": lambda want_smart: None,
            "_maybe_start_ohlcv_prefetch": lambda: None,
            "_stamp_ohlcv_run_now": lambda: stamps.append(1)}.items():
        win.__dict__[name] = value

    def no_universe():
        raise FileNotFoundError
    monkeypatch.setattr(mw, "load_universe", no_universe)
    win._on_update_done(10, 0)
    assert bool(stamps) is stamped and bool(said) is not stamped
