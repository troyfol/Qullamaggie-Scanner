"""Per-source Data-menu groups and the generic fill handlers (v9.0.0).

Driven by `trade_scanner_fh.earnings_sources`. MainWindow keeps every
historical per-source method (`_bulk_fill_finviz`, `_load_zacks_blacklist`,
...) as a one-line delegate onto these functions, so menu wiring and tests are
untouched.

Resolution rules, load-bearing for the test suite:

* every window collaborator (`_start_<key>_worker`, the skip sets, the key
  check, `_combined_<key>_skip_set`, ...) is read through `win` at call time —
  tests replace them on instances;
* `QMessageBox` / `QInputDialog` are looked up on the `main_window` module —
  tests patch `trade_scanner_fh.gui.main_window.QInputDialog`;
* fill functions are looked up on their fill module at call time — tests patch
  `finviz_fill.spot_fill_finviz`.
"""
from __future__ import annotations

import importlib

from PyQt6.QtGui import QAction

from .. import earnings_sources
from . import skip_sync
from .ticker_input import FORMAT_NOTE, parse_ticker_list, strip_qualifiers


def _mw():
    from . import main_window
    return main_window


def _fill_module(src):
    return importlib.import_module(f"..{src.fill_module}", __package__)


def _worker(win, src):
    return getattr(win, src.worker_attr)


def _running(win, src) -> bool:
    w = _worker(win, src)
    return bool(w and w.isRunning())


# ── Data menu ─────────────────────────────────────────────────────────────

def build_menu_groups(win, menu) -> None:
    """Add every source's group to the Data menu, in its historical order."""
    for key in earnings_sources.MENU_ORDER:
        build_menu_group(win, menu, earnings_sources.get(key))


def build_menu_group(win, menu, src) -> None:
    menu.addSeparator()
    title = QAction(src.menu_title, win)
    title.setEnabled(False)
    menu.addAction(title)
    for item in src.menu:
        act = QAction(item.text, win)
        act.setToolTip(item.tooltip)
        if item.arg is None:
            act.triggered.connect(getattr(win, item.slot))
        else:
            # Late-bound, like the hand-written lambdas this replaces.
            act.triggered.connect(
                lambda _checked=False, _s=item.slot, _a=item.arg:
                getattr(win, _s)(_a))
        menu.addAction(act)
        if item.keep_as:
            setattr(win, item.keep_as, act)


# ── Skip lists ────────────────────────────────────────────────────────────

def load_skip_list(win, key: str) -> None:
    skip_sync.load(win, key)


def save_skip_list(win, key: str) -> None:
    src = earnings_sources.get(key)
    skip_sync.save(win, key, lambda: win._save_skip_list_with_reasons(
        getattr(win, src.skip_path_attr), src.skip_label,
        getattr(win, src.skip_attr), key,
    ))


def edit_skip_list(win, key: str) -> None:
    """Data → Edit <Source> Skip List… — view / edit one source's skip list,
    one ticker per line (the file format is line-per-ticker too, unlike the
    universal blacklist's CSV). `QDialog` / `QMessageBox` come from the
    main_window module: tests script the dialog by replacing them there."""
    from PyQt6.QtGui import QFont
    from PyQt6.QtWidgets import (
        QHBoxLayout, QLabel, QPushButton, QTextEdit, QVBoxLayout,
    )
    src = earnings_sources.get(key)
    mw = _mw()
    QDialog = mw.QDialog
    skip_sync.take_over(win, key)
    current = getattr(win, src.skip_attr)

    dlg = QDialog(win)
    dlg.setWindowTitle(f"{src.name} Skip List")
    dlg.setModal(True)
    dlg.setMinimumWidth(560)
    dlg.setMinimumHeight(480)
    layout = QVBoxLayout(dlg)

    lbl = QLabel(src.skip_editor_intro + f"\n\nTickers are {FORMAT_NOTE}.")
    lbl.setWordWrap(True)
    layout.addWidget(lbl)

    txt = QTextEdit()
    txt.setFont(QFont("Consolas", 9))
    txt.setPlaceholderText(src.skip_placeholder)
    txt.setPlainText("\n".join(sorted(current)))
    layout.addWidget(txt)

    layout.addWidget(QLabel(f"Currently on {src.skip_label}: {len(current)}"))

    btn_row = QHBoxLayout()
    btn_row.addStretch()
    btn_ok = QPushButton("OK")
    btn_ok.clicked.connect(dlg.accept)
    btn_row.addWidget(btn_ok)
    btn_cancel = QPushButton("Cancel")
    btn_cancel.clicked.connect(dlg.reject)
    btn_row.addWidget(btn_cancel)
    layout.addLayout(btn_row)

    if dlg.exec() != QDialog.DialogCode.Accepted:
        return
    new_set = set(parse_ticker_list(txt.toPlainText()))
    if new_set != getattr(win, src.skip_attr):
        # 10.0.1: what is typed here is the owner's own choice, which no
        # re-check takes off again.
        win._by_hand(key, new_set - current)
        win._not_by_hand(key, current - new_set)
        setattr(win, src.skip_attr, new_set)
        try:
            getattr(win, src.skip_saver)()
            win.log_panel.write_line(
                f"{src.name} skip list updated: {len(new_set)} tickers."
            )
        except Exception as exc:
            mw.QMessageBox.warning(
                win, "Save Failed",
                f"Could not save {src.skip_label}: {exc}",
            )


# ── Generic fill handlers (framework sources) ─────────────────────────────

def bulk_fill(win, key: str) -> None:
    """Menu: full-universe pull for one source."""
    src = earnings_sources.get(key)
    if _running(win, src):
        win.log_panel.write_line(f"{src.name} fill already running.")
        return
    if src.key_check and not getattr(win, src.key_check)():
        return
    skip = getattr(win, src.combined_skip)()
    QMessageBox = _mw().QMessageBox
    if QMessageBox.question(
        win, f"Bulk Fill Earnings ({src.name})", src.bulk_prompt,
    ) != QMessageBox.StandardButton.Yes:
        return
    syms = win._get_universe_symbols()
    win._log_etf_adr_preskip(f"{src.name} bulk fill", syms, key)
    setattr(win, src.auto_added_attr, 0)
    getattr(win, src.start_method)(syms, skip, mode="bulk",
                                   label=f"{src.name} bulk fill")


def gap_fill(win, key: str) -> None:
    """Menu: fill the tickers that have no rows from this source yet."""
    src = earnings_sources.get(key)
    if _running(win, src):
        win.log_panel.write_line(f"{src.name} fill already running.")
        return
    if src.key_check and not getattr(win, src.key_check)():
        return
    find_gaps = getattr(_fill_module(src), f"find_{key}_gap_tickers")
    skip = getattr(win, src.combined_skip)()
    syms = win._get_universe_symbols()
    win._log_etf_adr_preskip(f"{src.name} gap fill", syms, key)
    gaps = find_gaps(syms, skip)
    if not gaps:
        _mw().QMessageBox.information(
            win, "No Gaps",
            f"Every ticker in the universe already has {src.prose} "
            "history. Nothing to do.",
        )
        return
    win.log_panel.write_line(
        f"{src.name} gap fill: {len(gaps)} gap ticker(s) identified."
    )
    setattr(win, src.auto_added_attr, 0)
    getattr(win, src.start_method)(gaps, skip, mode="gap",
                                   label=f"{src.name} gap fill")


def spot_fill(win, key: str) -> None:
    """Menu: single-ticker fetch. Bypasses the ETF/ADR auto-skip (the user
    typed the symbol) — only the user-curated skip lists block it. Short, so
    it runs inline; any exception is logged, never raised into the GUI."""
    src = earnings_sources.get(key)
    if _running(win, src):
        win.log_panel.write_line(f"{src.name} fill already running.")
        return
    if src.key_check and not getattr(win, src.key_check)():
        return
    sym, ok = _mw().QInputDialog.getText(
        win, f"Spot Fill Earnings ({src.name})", "Ticker:",
    )
    # v8.0.2: a pasted finviz tag — AGL(HB) — is dropped.
    norm = win._normalize_ticker(strip_qualifiers(sym)) if ok else ""
    if not norm:
        return
    skip_sync.take_over_all(win)
    user_only_skip = win._blacklist | getattr(win, src.skip_attr)
    if norm in user_only_skip:
        win._info_plain(
            "Skipped",
            f"{norm} is on the {src.prose} skip list — remove it first "
            f"via Edit {src.name} Skip List...",
        )
        return
    fill = getattr(_fill_module(src), f"spot_fill_{key}")
    win.log_panel.write_line(f"{src.name} spot fill: {norm}...")
    try:
        count, status = fill(
            norm, user_only_skip,
            **{src.empty_kwarg: getattr(win, src.empty_slot)},
        )
    except Exception as exc:
        win._log_error(
            f"{key}-spot-fill", f"{src.name} spot fill failed: {exc}", exc,
        )
        return

    if status == "ok":
        win.log_panel.write_line(
            f"{src.name} spot fill done: {norm} → {count} quarter(s) written."
        )
    elif status == "empty":
        if getattr(win, src.auto_added_attr):
            getattr(win, src.skip_saver)()
        win.log_panel.write_line(src.spot_empty_message.format(norm=norm))
    else:
        win.log_panel.write_line(
            f"{src.name} spot fill: {norm} → status='{status}'."
        )


def stop_fill(win, key: str) -> None:
    src = earnings_sources.get(key)
    if _running(win, src):
        _worker(win, src).request_stop()
        win.log_panel.write_line(f"{src.name} fill stop requested.")
    else:
        win.log_panel.write_line(f"No {src.prose} fill running.")
