"""Earnings-store diagnostics dialogs — moved out of MainWindow in v9.0.0.

The Data-menu reports over the earnings stores: the coverage report and its
gap list, the integrity verification (with its quarter-gap refetch row), and
the orphaned-data finder / pruner.

Moved verbatim (`self` -> `win`); MainWindow keeps every method name as a
delegate. Load-bearing for the test suite, as in the other helpers:

- every window collaborator is read and every cross-method call is routed
  through `win`, so tests that seed or override them on bare
  ``MainWindow.__new__`` shells keep working;
- names tests REPLACE on the main_window module (`cached_symbols`,
  `load_universe`, `QDialog`, ...) are looked up there at call time via
  `_mw()`.
"""
from __future__ import annotations

import logging
import pandas as pd
from PyQt6.QtCore import Qt
from PyQt6.QtGui import QFont
from PyQt6.QtWidgets import QHBoxLayout, QLabel, QMessageBox, QPushButton, QTextEdit, QVBoxLayout
from .. import config

# Same channel as main_window, so moved log lines keep their tag.
log = logging.getLogger("scanner.gui")


def _mw():
    """The main_window module: names tests replace there are looked up
    through it at call time."""
    from . import main_window
    return main_window


def _find_orphaned_data(win) -> tuple[list, list]:
    """(orphan OHLCV paths, orphan history tickers) — cached data whose
        ticker is no longer in universe.csv. Pure read."""
    universe = set(win._get_universe_symbols() or [])
    if not universe:
        return ([], [])
    orphan_parquets = [
        p for p in config.PARQUET_DIR.glob("*.parquet")
        if p.stem not in universe
    ]
    orphan_tickers: list[str] = []
    try:
        from .. import earnings_history as eh
        df = eh.load_earnings_history()
        if df is not None and not df.empty:
            have = set(df["ticker"].astype(str).unique())
            orphan_tickers = sorted(have - universe)
    except Exception as exc:
        log.warning("Could not scan earnings history for orphans: %s", exc)
    return (sorted(orphan_parquets), orphan_tickers)


def _prune_orphaned_data(win):
    """Menu: delete cached data for tickers no longer in the universe.

        Strictly opt-in with an itemised confirmation. A ticker absent from
        today's universe.csv is NOT necessarily gone — it can be re-listed,
        or a single bad universe refresh can drop it — so this must never run
        automatically. The live tree carried 593 orphan parquets (~25 MB) and
        236 orphan history tickers at audit time.
        """
    parquets, tickers = win._find_orphaned_data()
    if not parquets and not tickers:
        win._info_plain(
            "Prune Orphaned Data",
            "Nothing to prune — every cached ticker is still in "
            "universe.csv.",
        )
        return
    mb = sum(p.stat().st_size for p in parquets) / (1024 * 1024) if parquets else 0.0
    sample = ", ".join(p.stem for p in parquets[:8])
    box = QMessageBox(win)
    box.setIcon(QMessageBox.Icon.Warning)
    box.setWindowTitle("Prune Orphaned Data?")
    box.setTextFormat(Qt.TextFormat.PlainText)
    box.setText(
        f"These tickers are cached but are NOT in universe.csv:\n\n"
        f"• {len(parquets)} OHLCV parquet file(s) — {mb:.1f} MB\n"
        f"• {len(tickers)} ticker(s) with earnings history rows\n\n"
        f"{('e.g. ' + sample) if sample else ''}\n\n"
        f"A ticker can be absent because it was delisted — or because it "
        f"was re-listed under a new symbol, or because one universe "
        f"refresh came back short. Deleting is not reversible; the data "
        f"would have to be re-downloaded.\n\nDelete them?"
    )
    box.setStandardButtons(
        QMessageBox.StandardButton.Yes | QMessageBox.StandardButton.No)
    box.setDefaultButton(QMessageBox.StandardButton.No)
    if box.exec() != QMessageBox.StandardButton.Yes:
        return

    removed = 0
    for p in parquets:
        try:
            p.unlink()
            removed += 1
        except OSError as exc:
            log.warning("Could not delete %s: %s", p.name, exc)
    rows_dropped = 0
    if tickers:
        try:
            from .. import earnings_history as eh
            with eh.HISTORY_WRITE_LOCK:
                df = eh.load_earnings_history()
                if df is not None and not df.empty:
                    mask = df["ticker"].astype(str).isin(set(tickers))
                    rows_dropped = int(mask.sum())
                    if rows_dropped:
                        eh.save_earnings_history(
                            df.loc[~mask].reset_index(drop=True), sort=True)
        except Exception as exc:
            win._log_error("prune", f"Could not prune history rows: {exc}", exc)
    from ..data_engine import clear_ohlcv_cache
    clear_ohlcv_cache()
    win.log_panel.write_line(
        f"Pruned {removed} orphan parquet(s) and {rows_dropped} orphan "
        f"earnings row(s)."
    )
    win._info_plain(
        "Prune Orphaned Data",
        f"Deleted {removed} parquet file(s) and {rows_dropped} earnings "
        f"row(s).",
    )


def _show_earnings_coverage_report(win):
    """Menu: Data → Earnings → Diagnostics → Earnings Coverage Report.
        Pure read — sub-second compute. Renders as a non-modal dialog
        with counts + per-row drill-down into the actual ticker lists."""
    from ..earnings_history import coverage_report
    syms = win._get_universe_symbols()
    if not syms:
        QMessageBox.information(
            win, "Coverage Report",
            "No universe loaded. Run Refresh Universe first.",
        )
        return
    try:
        rep = coverage_report(syms, win._blacklist)
    except Exception as exc:
        QMessageBox.critical(
            win, "Coverage Report Failed", f"{exc}",
        )
        return
    win._render_coverage_dialog(rep)


def _render_coverage_dialog(win, rep: dict) -> None:
    """Render the coverage report dict as a read-only dialog."""
    dlg = _mw().QDialog(win)
    dlg.setWindowTitle("Earnings Coverage Report")
    dlg.setModal(False)
    dlg.setMinimumWidth(520)
    layout = QVBoxLayout(dlg)

    def _fmt_quarter(ts):
        if ts is None:
            return "—"
        try:
            return pd.Timestamp(ts).strftime("%Y-%m-%d")
        except Exception:
            return str(ts)

    in_scope = max(rep["in_scope"], 1)
    header = QLabel(
        f"<b>Universe:</b> {rep['total_universe']:,} tickers<br>"
        f"&nbsp;&nbsp;blacklisted: {rep['blacklisted']:,}<br>"
        f"&nbsp;&nbsp;in scope:    {rep['in_scope']:,}<br><br>"
        f"<b>Most recent quarter per source:</b><br>"
        f"&nbsp;&nbsp;Finviz:  {_fmt_quarter(rep.get('most_recent_finviz_quarter'))}<br>"
        f"&nbsp;&nbsp;Zacks:   {_fmt_quarter(rep['most_recent_zacks_quarter'])}<br>"
        f"&nbsp;&nbsp;Finnhub: {_fmt_quarter(rep['most_recent_finnhub_quarter'])}"
    )
    header.setTextFormat(Qt.TextFormat.RichText)
    layout.addWidget(header)

    def _make_row(label: str, bucket: dict, color: str):
        row = QHBoxLayout()
        pct = bucket["count"] / in_scope * 100
        lbl = QLabel(
            f"<span style='color:{color}'>● </span>"
            f"<b>{label}:</b> {bucket['count']:,} "
            f"({pct:.1f}% of in-scope)"
        )
        lbl.setTextFormat(Qt.TextFormat.RichText)
        row.addWidget(lbl)
        row.addStretch()
        if bucket["tickers"]:
            btn = QPushButton("Show tickers...")
            btn.clicked.connect(
                lambda _, t=bucket["tickers"], lab=label:
                win._show_ticker_list_dialog(lab, t)
            )
            row.addWidget(btn)
        return row

    # Per-source coverage (overlapping sets — sum > in_scope is normal).
    note = QLabel(
        "<i>Under gap-fill, the same ticker can carry rows from "
        "multiple sources covering different periods — the per-source "
        "totals overlap.</i>"
    )
    note.setTextFormat(Qt.TextFormat.RichText)
    note.setWordWrap(True)
    layout.addWidget(note)

    layout.addLayout(_make_row(
        "Finviz coverage",  rep.get("finviz", {"count": 0, "tickers": []}),                          "#4caf50"))
    layout.addLayout(_make_row(
        "Zacks coverage",   rep.get("zacks", rep.get("zacks_only", {"count": 0, "tickers": []})),   "#2196f3"))
    layout.addLayout(_make_row(
        "Finnhub coverage", rep.get("finnhub", rep.get("finnhub_only", {"count": 0, "tickers": []})), "#ff9800"))
    layout.addLayout(_make_row(
        "No coverage at all", rep.get("no_coverage", rep["neither"]),                              "#f44336"))

    btn_row = QHBoxLayout()
    btn_row.addStretch()
    btn_close = QPushButton("Close")
    btn_close.clicked.connect(dlg.close)
    btn_row.addWidget(btn_close)
    layout.addLayout(btn_row)

    dlg.show()
    # Keep a ref so the non-modal dialog isn't GC'd immediately.
    win._coverage_dialog = dlg


def _quarter_gap_refetch_row(win, dlg, history_df):
    """Action row under the `missing_quarter` finding: re-fetch exactly
        the gapped tickers, then rest them.

        The list is recomputed here from `find_quarter_gap_tickers` +
        `select_quarter_gap_refetches` rather than read off the finding, so
        the tickers queued are by construction the tickers reported.
        """
    from ..earnings_history import (
        find_quarter_gap_tickers, select_quarter_gap_refetches,
        record_earnings_gap_attempts, clear_earnings_gap_attempts,
        load_earnings_gap_attempts,
    )
    row = QHBoxLayout()
    row.addSpacing(18)
    gaps = find_quarter_gap_tickers(history_df)
    targets = select_quarter_gap_refetches(gaps)

    btn = QPushButton(f"Re-fetch these ({len(targets)})...")
    btn.setToolTip(
        "Run a targeted finviz + zacks fill against exactly the gapped "
        "tickers, widest hole first. Each ticker is then rested for "
        f"{config.EARNINGS_GAP_RECHECK_DAYS} days so it drops out of this "
        "finding — a legitimate gap (a company that went dark, a "
        "fiscal-year change) stops re-reporting instead of sitting in the "
        "count forever."
    )
    btn.setEnabled(bool(targets))

    def _do_refetch():
        if win._earn_threads_active():
            QMessageBox.warning(
                dlg, "Fill in progress",
                "An earnings fill is already running — wait for it to "
                "finish, then re-run the integrity check.",
            )
            return
        if QMessageBox.question(
            dlg, "Re-fetch gapped tickers",
            f"Run a targeted <b>finviz + zacks</b> fill against "
            f"<b>{len(targets):,}</b> ticker(s) with a missing quarter?"
            f"<br><br>They are then rested for "
            f"{config.EARNINGS_GAP_RECHECK_DAYS} days, so this finding "
            f"shrinks to the ones you have not tried yet.<br><br>"
            f"Widest holes first: "
            f"{', '.join(targets[:8])}"
            + (" ..." if len(targets) > 8 else ""),
        ) != QMessageBox.StandardButton.Yes:
            return
        # Stamp BEFORE launching. A fill that errors on a ticker still
        # counts as tried — the alternative is re-queueing a permanently
        # uncoverable name every run, which is the churn this exists to
        # stop. "Reset" below is the escape hatch.
        record_earnings_gap_attempts(targets)
        win.log_panel.write_line(
            f"Quarter-gap re-fetch: queued {len(targets):,} ticker(s) "
            f"(finviz + zacks), rested for "
            f"{config.EARNINGS_GAP_RECHECK_DAYS} days."
        )
        win._launch_smart_refresh_workers(
            list(targets), due=False, include_finnhub=False,
        )
        dlg.close()

    btn.clicked.connect(_do_refetch)
    row.addWidget(btn)

    n_rested = len(load_earnings_gap_attempts())
    btn_reset = QPushButton(f"Reset rested ({n_rested})")
    btn_reset.setToolTip(
        "Forget every recorded re-fetch attempt so all gapped tickers "
        "become eligible again immediately."
    )
    btn_reset.setEnabled(bool(n_rested))

    def _do_reset():
        removed = clear_earnings_gap_attempts()
        win.log_panel.write_line(
            f"Quarter-gap ledger: cleared {removed:,} rested ticker(s)."
        )
        QMessageBox.information(
            dlg, "Rested tickers cleared",
            f"{removed:,} ticker(s) are eligible again. Re-run the "
            f"integrity check to see the full list.",
        )
        btn_reset.setEnabled(False)

    btn_reset.clicked.connect(_do_reset)
    row.addWidget(btn_reset)
    row.addStretch()
    return row


def _verify_earnings_history_integrity(win):
    """Menu: Data → Earnings → Diagnostics → Verify Integrity.
        Walks earnings_history.parquet for known issues and renders a
        dialog with per-check results + an auto-fix button for the
        fixable ones."""
    from ..earnings_history import (
        load_earnings_history, verify_integrity, fix_integrity_issues,
        save_earnings_history,
    )
    df = load_earnings_history()
    if df is None or df.empty:
        QMessageBox.information(
            win, "Integrity Check",
            "earnings_history.parquet doesn't exist or is empty. "
            "Nothing to verify.",
        )
        return
    try:
        findings = verify_integrity(history_df=df)
    except Exception as exc:
        QMessageBox.critical(
            win, "Integrity Check Failed", f"{exc}",
        )
        return

    dlg = _mw().QDialog(win)
    dlg.setWindowTitle("earnings_history Integrity Check")
    dlg.setModal(False)
    dlg.setMinimumWidth(620)
    dlg.setMinimumHeight(420)
    layout = QVBoxLayout(dlg)

    if not findings:
        layout.addWidget(QLabel(
            f"<span style='color:#4caf50'>● PASS</span> — "
            f"{len(df):,} rows, no integrity findings."
        ))
    else:
        n_err = sum(1 for f in findings if f.severity == "error")
        n_warn = sum(1 for f in findings if f.severity == "warning")
        summary = QLabel(
            f"<b>{len(findings)} finding(s):</b> "
            f"{n_err} error, {n_warn} warning. "
            f"Total rows scanned: {len(df):,}."
        )
        summary.setTextFormat(Qt.TextFormat.RichText)
        layout.addWidget(summary)

        for f in findings:
            color = "#f44336" if f.severity == "error" else "#ff9800"
            row_lbl = QLabel(
                f"<span style='color:{color}'>● </span>"
                f"<b>{f.check}</b> ({f.severity}, "
                f"{f.affected_rows} affected"
                + (", auto-fixable" if f.auto_fixable
                   else ", NOT auto-fixable") + "):<br>"
                f"&nbsp;&nbsp;{f.description}"
            )
            row_lbl.setTextFormat(Qt.TextFormat.RichText)
            row_lbl.setWordWrap(True)
            layout.addWidget(row_lbl)
            # `missing_quarter` is the one finding whose remedy is a
            # fetch rather than a rewrite, so it gets its own action —
            # otherwise the only way to act on 525 tickers was to read
            # them out of a log and drive a fill by hand.
            if f.check == "missing_quarter":
                layout.addLayout(
                    win._quarter_gap_refetch_row(dlg, df))

    btn_row = QHBoxLayout()
    if any(f.auto_fixable for f in findings):
        btn_fix = QPushButton("Auto-fix all fixable")

        def _do_fix():
            # Refuse while a fill is in flight — its appends would race
            # this whole-file rewrite and one would clobber the other.
            if win._earn_threads_active():
                QMessageBox.warning(
                    dlg, "Fill in progress",
                    "An earnings fill is currently running. Wait for it "
                    "to finish before auto-fixing the parquet.",
                )
                return
            if QMessageBox.question(
                dlg, "Confirm auto-fix",
                f"Apply auto-fix repairs to "
                f"earnings_history.parquet? This rewrites the file.",
            ) != QMessageBox.StandardButton.Yes:
                return
            from ..earnings_history import HISTORY_WRITE_LOCK
            # Re-read inside the write lock so the repair targets the
            # current on-disk state, not the snapshot captured when the
            # dialog opened. fix_integrity_issues derives its repairs from
            # the frame content (not stored row indices) and each repair is
            # idempotent, so driving them with the original `findings` is
            # safe against the freshly-read frame.
            with HISTORY_WRITE_LOCK:
                df_now = load_earnings_history()
                if df_now is None or df_now.empty:
                    QMessageBox.information(
                        win, "Auto-fix",
                        "earnings_history.parquet is now empty — "
                        "nothing to fix.",
                    )
                    return
                fixed, msgs = fix_integrity_issues(df_now, findings)
                save_earnings_history(fixed, sort=True)
            win.log_panel.write_line(
                f"Integrity auto-fix applied "
                f"({len(df_now) - len(fixed)} rows removed):"
            )
            for m in msgs:
                win.log_panel.write_line(f"  {m}")
            dlg.close()
            QMessageBox.information(
                win, "Auto-fix complete",
                f"earnings_history.parquet rewritten. Net row "
                f"change: {len(df_now):,} → {len(fixed):,}.",
            )

        btn_fix.clicked.connect(_do_fix)
        btn_row.addWidget(btn_fix)
    btn_row.addStretch()
    btn_close = QPushButton("Close")
    btn_close.clicked.connect(dlg.close)
    btn_row.addWidget(btn_close)
    layout.addLayout(btn_row)

    dlg.show()
    win._integrity_dialog = dlg


def _show_coverage_gaps(win):
    """Show tickers missing OHLCV, sector, or earnings data."""
    # Two dots — sector_map / earnings_cache live in trade_scanner_fh/,
    # one level above this gui/ subpackage. Single-dot imports here
    # were a leftover from before the Phase 6 gui split and crashed
    # the dialog on click.
    from ..sector_map import load_sector_map
    from ..earnings_cache import load_earnings_cache

    try:
        universe = _mw().load_universe()
    except FileNotFoundError:
        QMessageBox.warning(win, "No Universe",
                            "No universe file found. Download universe first.")
        return

    all_syms = sorted(
        s for s in universe["symbol"].tolist()
        if isinstance(s, str) and s.strip()
    )

    # OHLCV gaps: no parquet file at all (EFF-8: one glob)
    _cached = _mw().cached_symbols()
    ohlcv_missing = [s for s in all_syms if s not in _cached]

    # Sector gaps
    sector_df = load_sector_map()
    if sector_df is not None and not sector_df.empty:
        mapped = set(sector_df["ticker"].tolist())
        sector_missing = [s for s in all_syms if s not in mapped]
    else:
        sector_missing = list(all_syms)

    # Earnings gaps
    earn_df = load_earnings_cache()
    if earn_df is not None and not earn_df.empty:
        mapped = set(earn_df["ticker"].tolist())
        earnings_missing = [s for s in all_syms if s not in mapped]
    else:
        earnings_missing = list(all_syms)

    # Build dialog
    dlg = _mw().QDialog(win)
    dlg.setWindowTitle("Data Coverage Gaps")
    dlg.resize(520, 500)
    layout = QVBoxLayout(dlg)

    summary = QLabel(
        f"Universe: {len(all_syms)} tickers\n"
        f"Missing OHLCV: {len(ohlcv_missing)}  |  "
        f"Missing Sector: {len(sector_missing)}  |  "
        f"Missing Earnings: {len(earnings_missing)}"
    )
    summary.setStyleSheet("font-weight: bold; padding: 4px;")
    layout.addWidget(summary)

    text = QTextEdit()
    text.setReadOnly(True)
    text.setFont(QFont("Consolas", 9))

    lines = []
    if ohlcv_missing:
        lines.append(f"=== MISSING OHLCV ({len(ohlcv_missing)}) ===")
        lines.append(", ".join(ohlcv_missing))
        lines.append("")
    if sector_missing:
        lines.append(f"=== MISSING SECTOR ({len(sector_missing)}) ===")
        lines.append(", ".join(sector_missing))
        lines.append("")
    if earnings_missing:
        lines.append(f"=== MISSING EARNINGS ({len(earnings_missing)}) ===")
        lines.append(", ".join(earnings_missing))
        lines.append("")
    if not lines:
        lines.append("All tickers have complete data coverage.")

    text.setPlainText("\n".join(lines))
    layout.addWidget(text)

    btn_close = QPushButton("Close")
    btn_close.clicked.connect(dlg.accept)
    layout.addWidget(btn_close)

    dlg.exec()
