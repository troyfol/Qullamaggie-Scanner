"""
Excel / CSV export logic — extracted from MainWindow (Step A4).

Owns the Excel-export dialog handoff (ExcelExportDialog in dialogs.py),
multi-sheet XLSX generation, single/multi-period CSV concatenation, the
on-screen-color → workbook-font-color mapping, and the legacy CSV/TXT
quick export.

Design notes (load-bearing for the test suite — do not "simplify"):

- The controller holds a plain back-reference to the window
  (``self.win``) and is NOT parented to it as a QObject: tests build
  bare ``MainWindow.__new__(MainWindow)`` shells whose C++ side is
  uninitialized, and passing one as a QObject parent would raise.
- Every cross-method orchestration call routes through the window's
  delegate (``self.win._build_export_df(...)``, not a direct
  ``self._build_export_df(...)``) — preserving exactly the
  pre-extraction dynamic-dispatch semantics for tests that override
  window methods as instance attributes or call the unbound
  ``MainWindow._build_export_df(shell, ...)`` form.
- Window-owned state (``_period_results``, ``_period_order``,
  ``_active_period``, ``_results_column_order``, ``results_table``,
  status bar, log panel) is read via ``self.win`` so tests that seed
  them on bare window shells keep working.
"""

from __future__ import annotations

import csv
import logging
import re
from datetime import datetime
from typing import Optional

import pandas as pd

from PyQt6.QtCore import Qt
from PyQt6.QtWidgets import QDialog, QFileDialog, QMessageBox

from .. import config
from .dialogs import ExcelExportDialog
from .widgets import _fmt_date, RESULT_COLUMNS, export_header

# Same logger channel as main_window so the extracted log lines keep
# their historical "scanner.gui" tag in the panel / subsystem files.
log = logging.getLogger("scanner.gui")


# ── CSV / XLSX formula-injection neutralisation (audit 2026-08-12, SEC-12) ──
#
# Exports wrote cell values straight through, so a string beginning `= + - @`
# (or a tab / CR) is interpreted as a FORMULA when the file is opened in Excel
# or Sheets — the classic `=cmd|' /C calc'!A0` DDE payload. Impact is low today
# because exported columns are tickers and numerics, but the universe filter
# was the only thing keeping `+ = @` out and SEC-3 showed that gate was
# incomplete, so the mitigation was incidental rather than designed.
_FORMULA_LEAD = ("=", "+", "@", "\t", "\r")
_NUMERIC_RE = re.compile(r"^-?\d[\d,]*\.?\d*\s*%?$")


def _neutralize_formula(value):
    """Prefix a leading ``'`` when a STRING cell would be read as a formula.

    Numeric values are returned untouched — they arrive as floats and must stay
    numeric so Excel formats them as numbers. A leading ``-`` is only escaped
    when the string isn't a plain negative number, so an exported "-3.2%" keeps
    its exact text while "-1+1+cmd|…" does not.
    """
    if not isinstance(value, str) or not value:
        return value
    if value[0] in _FORMULA_LEAD:
        return "'" + value
    if value[0] == "-" and not _NUMERIC_RE.match(value):
        return "'" + value
    return value


def _neutralize_formulas(df: "pd.DataFrame") -> "pd.DataFrame":
    """Apply `_neutralize_formula` to every object-dtype column in place."""
    for col in df.columns:
        if df[col].dtype == object:
            df[col] = [_neutralize_formula(v) for v in df[col]]
    return df


_Q_SIDE_RE = re.compile(r"^q\d+_.+_(eps|rev)$")


def _unique_export_headers(pairs: list) -> list:
    """Make every `(header, key)` header unique, renaming only the clashes.

    The results table shows the EPS and the Rev block's date columns both as
    "Q-k Date" — harmless on screen, fatal in an export built by header. Every
    export used to key its frame by header text, so the Rev date overwrote the
    EPS date and one column per quarter vanished; each later column shifted
    left while the colour pass, which places by position, still counted the
    lost one — so from v8.0.0 every colour after the first clash landed one
    cell over. A clashing Q-X column gains its side ("Q-1 Date (EPS)" /
    "Q-1 Date (Rev)"); anything else that still clashes gains its key. A
    header that was already unique is left exactly as it was.
    """
    counts: dict = {}
    for header, _key in pairs:
        counts[header] = counts.get(header, 0) + 1
    out, used = [], set()
    for header, key in pairs:
        name = header
        if counts[header] > 1:
            m = _Q_SIDE_RE.match(key or "")
            if m:
                name = f"{header} ({'EPS' if m.group(1) == 'eps' else 'Rev'})"
            else:
                name = f"{header} [{key}]"
        base, n = name, 2
        while name in used:
            name = f"{base} ({n})"
            n += 1
        used.add(name)
        out.append((name, key))
    return out


class ExportsController:
    """Excel / CSV export pipeline for MainWindow.

    MainWindow keeps every historical method name as a thin delegate onto
    this object, so button wiring and tests are untouched.
    """

    def __init__(self, window):
        self.win = window

    def _ordered_active_columns_for_export(self) -> list[tuple]:
        """Return the active columns reordered per the user's saved
        layout. Columns whose key is in `_results_column_order` come
        first in that order; any remaining columns keep their
        canonical position at the end."""
        active = list(self.win.results_table.active_columns)
        if not self.win._results_column_order:
            return active
        by_key = {c[1]: c for c in active}
        ordered: list = []
        seen: set[str] = set()
        for key in self.win._results_column_order:
            entry = by_key.get(key)
            if entry is not None:
                ordered.append(entry)
                seen.add(key)
        for entry in active:
            if entry[1] not in seen:
                ordered.append(entry)
        return ordered

    def _build_export_df(
        self, df: "pd.DataFrame", keys: list[str], wants_news: bool,
        prepend_period: Optional[str] = None,
    ) -> "pd.DataFrame":
        """Apply column selection + News injection to a single period df.
        When prepend_period is provided, prepend a `Period` column of that
        constant value (used for multi-period CSV concatenation).

        Iterates `keys` IN THE ORDER PROVIDED so the user's manual
        column drag (and any preset-saved layout) flows through to the
        export. The dialog hands back keys in the visual order they were
        passed in (`_ordered_active_columns_for_export()` already encodes
        the drag order); we just need to honor that ordering instead of
        falling back to canonical iteration. The lookup table below
        carries header text + format info so per-quarter dynamic
        columns still round-trip correctly.
        """
        # Build a key → (header, fmt_func) lookup from the live active
        # columns so dynamic q-i blocks resolve. Falls back to canonical
        # RESULT_COLUMNS when no scan has populated the table yet (so
        # CSV export from a fresh shell still works).
        try:
            active = list(self.win.results_table.active_columns)
        except (AttributeError, RuntimeError):
            active = []
        layout = active if active else list(RESULT_COLUMNS)
        by_key: dict[str, tuple[str, object]] = {
            k: (h, f) for h, k, f in layout
        }

        data_cols: list[tuple[str, str]] = []
        if prepend_period is not None:
            data_cols.append(("Period", "_period_synthetic"))
        for key in keys:
            entry = by_key.get(key)
            if entry is None:
                continue
            # v9.0.0: a column may export under a longer header (the FCF/NI
            # proxy's "current values, not point-in-time").
            data_cols.append((export_header(entry[0], key), key))
        # Unique headers BEFORE the frame is built — it is keyed by header.
        out_cols: list[tuple[str, Optional[str]]] = []
        for header, key in _unique_export_headers(data_cols):
            out_cols.append((header, key))
            entry = by_key.get(key)
            if wants_news and entry is not None and entry[1] is _fmt_date:
                out_cols.append((f"News_{header}", None))

        out: dict[str, object] = {}
        n = len(df) if df is not None else 0
        for display_header, source_key in out_cols:
            if source_key == "_period_synthetic":
                out[display_header] = [prepend_period] * n
            elif source_key is None:
                out[display_header] = [""] * n
            elif df is not None and source_key in df.columns:
                out[display_header] = df[source_key].values
            else:
                out[display_header] = [""] * n
        return _neutralize_formulas(pd.DataFrame(out))

    @staticmethod
    def _sanitize_sheet_name(label: str, used: set[str]) -> str:
        """Excel sheet names: max 31 chars, no \\ / ? * [ ]. Also enforce
        uniqueness within `used` by appending _N when a collision occurs."""
        safe = label
        for ch in r'\/?*[]:':
            safe = safe.replace(ch, "_")
        safe = safe[:31] or "Sheet"
        base = safe
        i = 2
        while safe in used:
            tail = f"_{i}"
            safe = (base[:31 - len(tail)] + tail)
            i += 1
        used.add(safe)
        return safe

    @staticmethod
    def _safe_filename_component(name: str) -> str:
        """Strip Windows-illegal / control characters from a preset
        name so it can be embedded in the quick-export filename.
        Falls back to 'adhoc' when nothing usable remains."""
        safe = re.sub(r'[<>:"/\\|?*\x00-\x1f]', "_", (name or "").strip())
        safe = safe.strip(" .")
        return safe or "adhoc"

    def quick_export(self, now: Optional[datetime] = None) -> Optional[str]:
        """F3 (a): one-click XLSX snapshot of the current results — NO
        dialog. Writes ALL periods of the cached scan with the current
        visible columns (the table's active layout in the user's drag
        order, view filters applied — same pipeline as the Excel
        dialog) to::

            scanner_data/exports/scan_<presetOrAdhoc>_<YYYYMMDD-HHMMSS>.xlsx

        with defaults (no News columns, no colors). The exports dir is
        created lazily. Returns the written path (str), or None when
        there was nothing to export or the write failed. ``now`` is
        injectable for tests; production callers use the wall clock.
        """
        win = self.win
        if not getattr(win, "_period_results", None):
            win.log_panel.write_line(
                "Quick Export: no results to export — run a scan first."
            )
            return None
        when = now if now is not None else datetime.now()

        try:
            preset = win._scan_history_key()
        except (AttributeError, RuntimeError):
            preset = "adhoc"
        safe = self._safe_filename_component(preset)

        # Current visible columns: the table's active layout already
        # excludes user-hidden columns; the export helper reorders per
        # the user's saved drag order. Falls back to the canonical set
        # for shells without a populated table.
        try:
            keys = [
                k for _h, k, _f in win._ordered_active_columns_for_export()
            ]
        except (AttributeError, RuntimeError):
            keys = [k for _h, k, _f in RESULT_COLUMNS]

        periods = list(getattr(win, "_period_order", []) or [])
        if not periods:
            periods = list(win._period_results.keys())

        # The exports-dir mkdir lives INSIDE the OSError guard: this
        # method runs in a Qt-slot path (Scans → Quick Export), and an
        # OSError escaping a slot aborts the whole exe under PyInstaller
        # windowed mode (see the _on_scan_done docstring). A full disk /
        # readonly DATA_DIR / an 'exports' FILE squatting on the dir
        # name must degrade to a logged failure, not a crash.
        try:
            exports_dir = config.DATA_DIR / "exports"
            exports_dir.mkdir(parents=True, exist_ok=True)
            path = exports_dir / (
                f"scan_{safe}_{when.strftime('%Y%m%d-%H%M%S')}.xlsx"
            )
            win._write_xlsx_multi_sheet(
                str(path), periods, keys, False, apply_colors=False,
            )
        except OSError as exc:
            win.log_panel.write_line(f"Quick Export failed: {exc}")
            return None
        except ImportError as exc:
            win.log_panel.write_line(
                f"Quick Export failed — XLSX export requires the "
                f"openpyxl package: {exc}"
            )
            return None

        win.log_panel.write_line(
            f"Quick Export: XLSX → {path} "
            f"({len(periods)} period(s), {len(keys)} columns)"
        )
        try:
            win.status.showMessage(f"Quick Export → {path}")
        except (AttributeError, RuntimeError):
            pass
        return str(path)

    def _excel_export_dialog(self):
        """Open column / period / format / News dialog, then write the
        selected periods of the cached scan to disk. XLSX with multiple
        periods → multi-sheet workbook (one sheet per period). CSV with
        multiple periods → single concatenated file with a Period column
        prepended at the front."""
        win = self.win
        if not win._period_results:
            QMessageBox.information(
                win, "Excel Export", "No results to export — run a scan first.",
            )
            return

        # Phase 8 §8.4 + 2026-05 update: pass the table's CURRENTLY
        # ORDERED column set (after any user drag / right-click
        # reorder), not just the canonical RESULT_COLUMNS. The
        # exporter will write columns in this order so saved sheets
        # match the on-screen layout for all selected periods.
        # Auto-data-presence preselection was dropped 2026-05 — the
        # dialog opens with everything checked and the user uses
        # Select-None / individual unchecks to refine.
        export_columns = win._ordered_active_columns_for_export()

        # Type-hidden columns are absent from the table's active layout but
        # their DATA is still in the frame (hiding filters the rendered
        # column list, never the DataFrame). Append them here so the dialog
        # defaults to exactly what is on screen while still letting the user
        # tick a hidden type back into the output.
        # Both dropdown families count (v8.0.0: Hide FV Columns joined Hide Q
        # Columns); their type ids never collide, so one set covers both.
        # Individually hidden columns (right-click / Columns dialog) are
        # re-offered the same way from v8.0.0: unticked, so the default
        # export is exactly what is on screen, but one tick away.
        prechecked = {k for _h, k, _f in export_columns}
        hidden_types: set = set()
        # v8.0.2: the EFFECTIVE earnings set, so a default-hidden date column
        # is re-offered unticked like any other hidden type.
        try:
            hidden_types |= set(win._effective_hidden_earnings_types())
        except (AttributeError, RuntimeError, TypeError):
            try:
                hidden_types |= set(win._hidden_earnings_col_types)
            except (AttributeError, RuntimeError, TypeError):
                pass
        try:
            hidden_types |= set(win._hidden_fv_col_types)
        except (AttributeError, RuntimeError, TypeError):
            pass
        try:
            hidden_keys = set(win._deleted_column_keys)
        except (AttributeError, RuntimeError, TypeError):
            hidden_keys = set()
        offered_hidden = False
        if hidden_types or hidden_keys:
            from .widgets import is_type_hidden
            for col in win._hide_types_source_columns():
                key = col[1]
                if key in prechecked:
                    continue
                if key in hidden_keys or is_type_hidden(key, hidden_types):
                    export_columns.append(col)
                    offered_hidden = True

        dlg = ExcelExportDialog(
            export_columns,
            periods=win._period_order, parent=win,
            prechecked=prechecked if offered_hidden else None,
        )
        if dlg.exec() != QDialog.DialogCode.Accepted:
            return

        keys = dlg.selected_keys()
        selected_periods = dlg.selected_periods()
        fmt = dlg.format_choice()
        wants_news = dlg.wants_news()
        wants_colors = dlg.wants_colors()

        if not keys:
            QMessageBox.information(
                win, "Excel Export", "No columns selected — nothing to export.",
            )
            return
        if not selected_periods:
            QMessageBox.information(
                win, "Excel Export", "No time periods selected — nothing to export.",
            )
            return

        suffix = ".xlsx" if fmt == "xlsx" else ".csv"
        filt = ("Excel Workbook (*.xlsx)" if fmt == "xlsx"
                else "CSV Files (*.csv)")
        path, _ = QFileDialog.getSaveFileName(
            win, "Export Results", f"trading_scanner_results{suffix}", filt,
        )
        if not path:
            return

        try:
            if fmt == "xlsx":
                win._write_xlsx_multi_sheet(
                    path, selected_periods, keys, wants_news,
                    apply_colors=wants_colors,
                )
            else:
                win._write_csv_export(
                    path, selected_periods, keys, wants_news,
                )
        except OSError as exc:
            QMessageBox.warning(win, "Export Error", f"Could not write file:\n{exc}")
            return
        except ImportError as exc:
            QMessageBox.warning(
                win, "Export Error",
                f"XLSX export requires the openpyxl package.\n{exc}",
            )
            return

        news_note = " (with News columns)" if wants_news else ""
        win.status.showMessage(
            f"Exported {len(selected_periods)} period(s) to {path}{news_note}"
        )
        win.log_panel.write_line(
            f"Excel export: {fmt.upper()} → {path} "
            f"({len(selected_periods)} period(s), {len(keys)} columns{news_note})"
        )

    def _write_xlsx_multi_sheet(
        self, path: str, periods: list[str], keys: list[str], wants_news: bool,
        *, apply_colors: bool = False,
    ):
        """Write each selected period as its own sheet. Applies the
        active view filters (Earnings Only / Color Match Only) so the
        export matches what the user sees in the table.

        When `apply_colors=True`, every sheet is coloured by the colour
        rules (v8.0.0): text colour, background fill and bold, exactly as
        the rules paint the table. Before v8.0.0 colours were read back off
        the live table model, which only ever holds the period on screen,
        so only that one sheet was coloured."""
        win = self.win
        used_names: set[str] = set()
        sheet_frames: dict[str, "pd.DataFrame"] = {}
        with pd.ExcelWriter(path, engine="openpyxl") as writer:
            for label in periods:
                raw = win._period_results.get(label, pd.DataFrame())
                df = win._apply_view_filters(raw)
                export_df = win._build_export_df(df, keys, wants_news)
                sheet = win._sanitize_sheet_name(label, used_names)
                sheet_frames[sheet] = df
                export_df.to_excel(writer, sheet_name=sheet, index=False)

            if apply_colors:
                for sheet, df in sheet_frames.items():
                    win._apply_xlsx_cell_colors(
                        writer.book[sheet], keys, wants_news, df=df,
                    )

    def _apply_xlsx_cell_colors(self, ws, keys: list[str], wants_news: bool,
                                df=None):
        """Stamp the colour rules' verdict onto `ws` — font colour, solid
        fill and bold per cell.

        `df` is the view-filtered frame the sheet was written from (rows in
        the same order: `_build_export_df` never re-sorts). Omitted, it is
        the active period's, for callers that predate multi-sheet colour.
        The rules are evaluated against the SHEET's columns, so a rule
        whose target or anchor is not exported simply has no cell here.
        """
        from openpyxl.styles import Font, PatternFill
        from . import coloring

        win = self.win
        if df is None:
            raw = win._period_results.get(win._active_period or "",
                                          pd.DataFrame())
            df = win._apply_view_filters(raw)
        if df is None or df.empty:
            return
        try:
            rules = win.results_table.color_rules
        except (AttributeError, RuntimeError):
            rules = coloring.default_rules()
        export_cols = win._ordered_export_columns_with_news(keys, wants_news)
        layout = [k for _h, k, news in export_cols if k and not news]
        try:
            styles = coloring.evaluate(df, rules, layout)
        except Exception as exc:
            log.warning("Excel export: colour rules skipped: %s", exc)
            return

        for r, rs in enumerate(styles):
            if rs is None:
                continue
            for c_excel, (_header, key, is_news) in enumerate(
                export_cols, start=1,
            ):
                if is_news or key is None:
                    continue
                text, background, bold = rs.resolve(key)
                if text is None and background is None and not bold:
                    continue
                cell = ws.cell(row=r + 2, column=c_excel)  # row 1 = header
                old = cell.font
                cell.font = Font(
                    name=old.name, size=old.size, italic=old.italic,
                    bold=bool(bold) or old.bold,
                    color=(f"FF{text[1:].upper()}" if text else old.color),
                )
                if background:
                    argb = f"FF{background[1:].upper()}"
                    cell.fill = PatternFill(fill_type="solid",
                                            start_color=argb, end_color=argb)

    def _ordered_export_columns_with_news(
        self, keys: list[str], wants_news: bool,
    ) -> list[tuple[str, "str | None", bool]]:
        """Return [(header, source_key|None, is_news), ...] in EXACTLY the
        column order `_build_export_df` writes: `keys` order (the user's
        drag order), with a News placeholder after each date column.

        v8.0.0 fix: this used to walk the live layout in its canonical
        order instead, so once columns had been dragged the colour of one
        column could be stamped onto its neighbour in the sheet."""
        try:
            active = list(self.win.results_table.active_columns)
        except (AttributeError, RuntimeError):
            active = []
        layout = active if active else list(RESULT_COLUMNS)
        by_key = {k: (h, f) for h, k, f in layout}
        data = [(export_header(by_key[k][0], k), k) for k in keys if k in by_key]
        out: list[tuple[str, "str | None", bool]] = []
        # Same header de-duplication as `_build_export_df`, so the two lists
        # agree cell for cell — see `_unique_export_headers`.
        for header, key in _unique_export_headers(data):
            out.append((header, key, False))
            if wants_news and by_key[key][1] is _fmt_date:
                out.append((f"News_{header}", None, True))
        return out

    def _write_csv_export(
        self, path: str, periods: list[str], keys: list[str], wants_news: bool,
    ):
        """Single-period: just dump that period's selected columns. Multi-
        period: concatenate, prepending a `Period` column to identify rows.
        Both paths run the active view filters so the CSV matches the
        on-screen table."""
        win = self.win
        if len(periods) == 1:
            raw = win._period_results.get(periods[0], pd.DataFrame())
            df = win._apply_view_filters(raw)
            win._build_export_df(df, keys, wants_news).to_csv(path, index=False)
            return
        pieces = []
        for label in periods:
            raw = win._period_results.get(label, pd.DataFrame())
            df = win._apply_view_filters(raw)
            if df is None or df.empty:
                continue
            pieces.append(
                win._build_export_df(df, keys, wants_news, prepend_period=label)
            )
        if not pieces:
            # All selected periods empty (after view filters) — write a
            # header-only CSV
            win._build_export_df(
                pd.DataFrame(), keys, wants_news, prepend_period="",
            ).to_csv(path, index=False)
            return
        pd.concat(pieces, ignore_index=True).to_csv(path, index=False)

    def _export_results(self):
        """Export results table to CSV (full data) or TXT (tickers only).

        Phase 4 R13: CSV writing uses the stdlib csv.writer so embedded
        commas, quotes, and newlines are correctly escaped (QUOTE_MINIMAL).
        """
        win = self.win
        path, _ = QFileDialog.getSaveFileName(
            win, "Export Results", "",
            "CSV Files (*.csv);;Text Files (*.txt)"
        )
        if not path:
            return

        proxy = win.results_table.proxy
        rows = proxy.rowCount()
        cols = proxy.columnCount()

        try:
            if path.lower().endswith(".txt"):
                # TXT: comma-separated tickers only
                tickers = []
                for r in range(rows):
                    val = proxy.index(r, 0).data(Qt.ItemDataRole.DisplayRole)
                    if val:
                        tickers.append(val)
                with open(path, "w", encoding="utf-8") as f:
                    f.write(",".join(tickers))
            else:
                # CSV: full table with headers — csv.writer handles quoting.
                # Build headers from the LIVE model layout (active_columns),
                # not the static RESULT_COLUMNS: the model drops unpopulated
                # columns and appends dynamic q-i beats columns, so a static,
                # positional header list mislabels the data beneath it (and
                # loses headers entirely once beats columns push past
                # len(RESULT_COLUMNS)). active_columns is the exact list the
                # model was built from, so one header maps to each data column.
                try:
                    active = list(win.results_table.active_columns)
                except (AttributeError, RuntimeError):
                    active = list(RESULT_COLUMNS)
                headers = [export_header(h, key) for (h, key, _fmt) in active][:cols]
                with open(path, "w", encoding="utf-8", newline="") as f:
                    w = csv.writer(f, quoting=csv.QUOTE_MINIMAL)
                    w.writerow(headers)
                    for r in range(rows):
                        # SEC-12: this path writes DisplayRole strings straight
                        # out, bypassing _build_export_df's neutralisation.
                        row_data = [
                            _neutralize_formula(
                                proxy.index(r, c).data(
                                    Qt.ItemDataRole.DisplayRole) or "")
                            for c in range(cols)
                        ]
                        w.writerow(row_data)

            win.status.showMessage(f"Exported {rows} tickers to {path}")
        except OSError as exc:
            QMessageBox.warning(win, "Export Error", f"Could not write file:\n{exc}")
