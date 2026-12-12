"""The Command tab beside the Log (9.2.0): the command line, inside the app.

Type the same commands as `Trade_Scanner_CLI` (without the exe name):

* `scan` (a spec or `--preset`, incl. lookups) runs through the WINDOW's own
  scan engine — the Run From Spec path — so the filter pane, the dates and the
  results table show exactly what ran, Chg and the scan history update, and
  the run is saved for the Runs tab. `--out`, `--styled`, `--toast` and
  `--label` behave as on the command line.
* `validate` runs in-process (read-only; the window does not change).
* `backtest`, `describe` and `schedule …` run as a separate command-line
  process with its progress streamed here: a long backtest never freezes the
  window, and Stop ends it.
* `help`, `presets`, `history`, `clear`, `version` are the panel's own.

Up / Down walk the command history (kept across sessions); Tab completes
commands, options and preset names.
"""
from __future__ import annotations

import json
import logging
import os
import shlex
import sys
import time
import types
from pathlib import Path
from typing import Optional

from PyQt6.QtCore import QProcess, QProcessEnvironment, QStringListModel, Qt
from PyQt6.QtGui import QFont, QKeySequence, QTextCursor
from PyQt6.QtWidgets import (
    QCompleter, QHBoxLayout, QLabel, QLineEdit, QPlainTextEdit, QPushButton,
    QVBoxLayout, QWidget,
)

from .. import config

log = logging.getLogger("scanner.gui")

HISTORY_KEY = "command/history"
HISTORY_MAX = 200
EXE_NAMES = ("trade_scanner_cli", "trade_scanner_cli.exe")
BUILTINS = ("help", "presets", "history", "clear", "version")
WINDOW_COMMANDS = ("scan", "validate")
PROCESS_COMMANDS = ("backtest", "describe", "schedule")
WORDS = ["scan", "validate", "describe", "backtest", "schedule", "refresh", "help", "presets",
         "history", "clear", "version", "--spec", "--preset", "--out", "--styled",
         "--toast", "--label", "--allow-writes", "--quiet", "--config", "add", "list",
         "remove", "enable", "disable", "run", "runs", "sync", "--at", "--days", "--all",
         "--last", "--replace", "--disabled",
         # 9.4.0: refresh
         "daily", "universe", "ohlcv", "splits", "nasdaq", "yahoo-dates", "earnings", "zacks",
         "finviz", "finnhub", "reconcile", "sector-map", "attributes", "revisions", "status",
         "stop", "daily-refresh", "--force", "--mode", "--tickers", "--deep", "--missing-only",
         "--allow-bulk", "--with-finnhub", "--no-sweeps", "--no-overwrite", "--name"]

HELP = """Commands (the same as Trade_Scanner_CLI, without the exe name):
  scan --preset NAME | --spec FILE [--out FILE] [--styled] [--toast] [--label TEXT] [--allow-writes]
      Runs in this window: the filters, dates and results show what ran.
  validate --spec FILE        check a spec and show what it would scan
  backtest --config FILE [--out DIR]
  describe [--out FILE]
  schedule add|list|remove|enable|disable|run|runs|sync|daily-refresh ...
  refresh daily|universe|ohlcv|nasdaq|earnings|attributes|revisions|... [options] | status | stop
      Runs in this app (the data refreshes; `refresh daily` = what the app does at launch).
Panel: help, presets, history, clear, version.   Up/Down: history.   Tab: complete.
Quote names with spaces: scan --preset "breakout 1d-6m"."""


def split_command(text: str) -> list:
    """Split a typed line like a Windows command line, dropping a leading exe
    name (people paste `Trade_Scanner_CLI scan …`)."""
    try:
        parts = [t[1:-1] if len(t) >= 2 and t[0] == t[-1] == '"' else t
                 for t in shlex.split(text, posix=False)]
    except ValueError:
        parts = text.split()
    if parts and Path(parts[0]).name.lower() in EXE_NAMES:
        parts = parts[1:]
    return parts


def cli_process(argv: list) -> tuple:
    """(program, arguments, working folder, extra environment) for running a
    command-line command as a separate process."""
    if getattr(sys, "frozen", False):
        exe = Path(sys.executable).resolve().with_name("Trade_Scanner_CLI.exe")
        return str(exe), list(argv), str(exe.parent), {}
    root = Path(__file__).resolve().parent.parent.parent
    return (sys.executable, ["-X", "utf8", "-m", "trade_scanner_fh.cli", *argv], str(root),
            {"TRADE_SCANNER_FH_DATA_DIR": str(Path(config.DATA_DIR).resolve())})


class HistoryLineEdit(QLineEdit):
    def __init__(self, history: list, parent=None):
        super().__init__(parent)
        self.history = history
        self._pos = len(history)

    def keyPressEvent(self, ev):
        if ev.key() == Qt.Key.Key_Up and self.history:
            self._pos = max(0, self._pos - 1)
            self.setText(self.history[self._pos])
            return
        if ev.key() == Qt.Key.Key_Down and self.history:
            self._pos = min(len(self.history), self._pos + 1)
            self.setText(self.history[self._pos] if self._pos < len(self.history) else "")
            return
        if ev.key() == Qt.Key.Key_Escape:
            self.clear()
            return
        super().keyPressEvent(ev)

    def reset_position(self):
        self._pos = len(self.history)


class CommandPanel(QWidget):
    def __init__(self, win, parent=None):
        super().__init__(parent)
        self.win = win
        self._proc: Optional[QProcess] = None
        self._proc_out = b""
        self._proc_argv: list = []
        self._window_run: Optional[dict] = None
        lay = QVBoxLayout(self)
        lay.setContentsMargins(4, 4, 4, 4)
        self.output = QPlainTextEdit()
        self.output.setReadOnly(True)
        self.output.setMaximumBlockCount(5000)
        mono = QFont("Consolas")
        mono.setStyleHint(QFont.StyleHint.Monospace)
        self.output.setFont(mono)
        lay.addWidget(self.output, 1)
        row = QHBoxLayout()
        row.addWidget(QLabel("tsfh>"))
        self.input = HistoryLineEdit(self._load_history())
        self.input.setFont(mono)
        self.input.setPlaceholderText('scan --preset "breakout 1d-6m" --toast   (help for the list)')
        self.input.returnPressed.connect(self._on_return)
        self._completer_model = QStringListModel(WORDS)
        comp = QCompleter(self._completer_model, self)
        comp.setCaseSensitivity(Qt.CaseSensitivity.CaseInsensitive)
        comp.setCompletionMode(QCompleter.CompletionMode.InlineCompletion)
        self.input.setCompleter(comp)
        row.addWidget(self.input, 1)
        self.btn_run = QPushButton("Run")
        self.btn_run.clicked.connect(self._on_return)
        self.btn_stop = QPushButton("Stop")
        self.btn_stop.setEnabled(False)
        self.btn_stop.clicked.connect(self.stop)
        btn_clear = QPushButton("Clear")
        btn_clear.clicked.connect(self.output.clear)
        for b in (self.btn_run, self.btn_stop, btn_clear):
            row.addWidget(b)
        lay.addLayout(row)
        self.echo("Trade Scanner command line. Type help for the commands.", "info")

    # ── output ───────────────────────────────────────────────────────────

    def echo(self, text: str, kind: str = "out") -> None:
        prefix = {"cmd": "tsfh> ", "err": "! ", "info": ""}.get(kind, "")
        for line in str(text).splitlines() or [""]:
            self.output.appendPlainText(prefix + line)
        self.output.moveCursor(QTextCursor.MoveOperation.End)

    # ── history ──────────────────────────────────────────────────────────

    def _load_history(self) -> list:
        try:
            v = self.win._qsettings().value(HISTORY_KEY, [])
            return [str(x) for x in (v if isinstance(v, list) else [v] if v else [])]
        except Exception:                                # noqa: BLE001
            return []

    def _remember(self, text: str) -> None:
        h = self.input.history
        if not h or h[-1] != text:
            h.append(text)
        del h[:-HISTORY_MAX]
        self.input.reset_position()
        try:
            self.win._qsettings().setValue(HISTORY_KEY, list(h))
        except Exception:                                # noqa: BLE001
            pass

    def refresh_completions(self) -> None:
        """Add the saved presets' names (quoted when they have spaces)."""
        names = []
        try:
            names = sorted(p.stem for p in (Path(config.DATA_DIR) / "presets").glob("*.json"))
        except OSError:
            pass
        self._completer_model.setStringList(
            WORDS + [f'"{n}"' if " " in n else n for n in names])

    # ── running ──────────────────────────────────────────────────────────

    def busy(self) -> bool:
        return (self._proc is not None or self._window_run is not None
                or getattr(self, "_refreshing", False))

    def _set_busy(self, busy: bool) -> None:
        self.btn_stop.setEnabled(busy)
        self.btn_run.setEnabled(not busy)

    def _on_return(self) -> None:
        text = self.input.text().strip()
        if not text:
            return
        self.input.clear()
        self.submit(text)

    def submit(self, text: str) -> None:
        """Run one typed command line."""
        self.echo(text, "cmd")
        self._remember(text)
        argv = split_command(text)
        if not argv:
            return
        cmd = argv[0].lower()
        if cmd in BUILTINS:
            return self._builtin(cmd)
        if self.busy():
            return self.echo("A command is still running: wait for it, or press Stop.", "err")
        if cmd == "scan":
            return self._scan_in_window(argv)
        if cmd == "validate":
            return self._validate(argv)
        if cmd == "refresh":
            return self._refresh(argv)
        if cmd in PROCESS_COMMANDS:
            return self._run_process(argv)
        self.echo(f"Unknown command {argv[0]!r}. Type help.", "err")

    def _builtin(self, cmd: str) -> None:
        if cmd == "help":
            self.echo(HELP, "info")
        elif cmd == "clear":
            self.output.clear()
        elif cmd == "history":
            for i, h in enumerate(self.input.history[-20:], 1):
                self.echo(f"{i:3}  {h}", "info")
        elif cmd == "version":
            from .. import __version__
            self.echo(f"Trade Scanner FH {__version__}", "info")
        elif cmd == "presets":
            self.refresh_completions()
            names = sorted(p.stem for p in (Path(config.DATA_DIR) / "presets").glob("*.json"))
            self.echo("\n".join(f"  {n}" for n in names) or "  (no saved presets)", "info")

    def _parse(self, argv: list):
        import contextlib
        import io
        from .. import cli
        err = io.StringIO()
        try:
            with contextlib.redirect_stderr(err):
                return cli.build_parser().parse_args(argv)
        except SystemExit:
            lines = [ln for ln in err.getvalue().splitlines() if ln.strip()]
            self.echo(lines[-1] if lines else "That command is not valid. Type help.", "err")
            return None

    def _spec_of(self, args) -> tuple:
        """(spec, spec_path, name) for a scan / validate command."""
        from .. import runspec
        if getattr(args, "preset", None):
            return ({"spec_version": runspec.SPEC_VERSION, "base": {"preset": args.preset}},
                    None, args.preset)
        path = Path(args.spec).expanduser()
        return runspec.read_spec_file(path), path, path.stem

    # ── scan: through the window ─────────────────────────────────────────

    def _scan_in_window(self, argv: list) -> None:
        from .. import runspec
        from . import run_spec_actions
        args = self._parse(argv)
        if args is None:
            return
        win = self.win
        if getattr(win, "_worker", None) is not None:
            return self.echo("The window is already scanning: wait, or press Stop.", "err")
        try:
            spec, spec_path, name = self._spec_of(args)
            errors = runspec.validate(spec)
            if errors:
                raise runspec.SpecError(errors)
            resolved = runspec.resolve(spec, latest=win._latest_data_date())
            runspec.check_writes(resolved, args.allow_writes)
            out_cfg = runspec.output_settings(
                spec, out_path=args.out,
                base_dir=spec_path.parent if spec_path is not None else None)
            if out_cfg["path"] is not None:
                runspec._check_output_path(out_cfg["path"])
        except runspec.SpecError as exc:
            return self.echo("\n".join(f"invalid spec: {e}" for e in exc.errors), "err")
        except runspec.WritesRefused as exc:
            return self.echo(f"writes refused: {exc}", "err")
        if args.styled and out_cfg["path"] is None:
            return self.echo("--styled needs --out (or the spec's output.path). Every run "
                             "made here is saved for the Runs tab anyway.", "err")
        label = args.label or name
        win._scheduled_fire_active = True           # problems go to the Log, not pop-ups
        try:
            applied = run_spec_actions.apply_spec(win, spec, name=label)
            if applied is None:
                return self.echo("The spec could not be applied (see the Log tab).", "err")
            st = applied.settings
            # 9.3.0 (BUG-9.2.0-01): the resolved spec and spec file go into the
            # window's run record (`MainWindow._begin_run_meta`), so --out
            # writes the command line's full report.
            self._window_run = {"name": label, "out_cfg": out_cfg, "styled": args.styled,
                                "toast": args.toast, "lookup": bool(applied.lookup),
                                "t0": time.time(), "resolved": applied,
                                "spec_path": spec_path}
            win.__dict__["_run_origin"] = ("command", label)
            self._set_busy(True)
            if applied.lookup:
                win._start_lookup(list(st.tickers), display_only=st.lookup_display_only)
            else:
                win._run_scan()
        finally:
            win._scheduled_fire_active = False
        if getattr(win, "_worker", None) is None and getattr(win, "_lookup_refresh", None) is None:
            self._window_run = None
            win.__dict__.pop("_run_origin", None)
            self._set_busy(False)
            return self.echo("The scan did not start: see the Log tab.", "err")
        self.echo(f"Running in the window: {label} (the filters and results show it).", "info")

    def on_window_run_done(self, *, stopped: bool, crashed: bool) -> None:
        """Called by the window when a scan or lookup ends (any origin).
        Reports the Command tab's own run and writes its outputs."""
        job = self._window_run
        if job is None:
            return
        self._window_run = None
        self._set_busy(False)
        win = self.win
        secs = time.time() - job["t0"]
        if stopped or crashed:
            return self.echo(f"{job['name']}: {'stopped' if stopped else 'failed'} after "
                             f"{secs:.0f}s - nothing written.", "err")
        order = list(getattr(win, "_period_order", []) or [])
        parts = []
        for lbl in order:
            df = win._period_results.get(lbl)
            n = 0 if df is None else len(df)
            new = int((df["chg"] == "NEW").sum()) if df is not None and "chg" in df.columns else 0
            parts.append(f"{lbl} {n}" + (f" ({new} new)" if new else ""))
        summary = f"{job['name']}: " + (", ".join(parts) or "no periods") + f"  [{secs:.0f}s]"
        self.echo(summary)
        cfg = job["out_cfg"]
        if cfg["path"] is not None:
            try:
                for line in self._write_outputs(job, order):
                    self.echo(line, "info")
            except Exception as exc:                     # noqa: BLE001
                self.echo(f"could not write the outputs: {exc}", "err")
        if job["toast"]:
            sched = win.__dict__.get("_scan_scheduler") or getattr(win, "_scheduler", None)
            try:
                sched.show_toast("Trading Scanner", summary)
            except Exception as exc:                     # noqa: BLE001
                log.debug("command toast failed: %s", exc)

    def _write_outputs(self, job: dict, order: list) -> list:
        """The command line's outputs for a run made in the window."""
        from .. import runfile, runspec
        from . import app_runs
        win, cfg = self.win, job["out_cfg"]
        report = app_runs.window_report(win, lookup=job["lookup"], name=job["name"],
                                        source="command")
        if cfg["report"] is not None:
            runspec.mark_new(report, runspec.previous_symbols(cfg["report"]))
        out = types.SimpleNamespace(
            frames={lbl: win._period_results[lbl] for lbl in order
                    if win._period_results.get(lbl) is not None},
            period_order=order, report=report)
        rules = list(getattr(win, "_color_rules", None) or []) or None   # what painted it
        files = runspec.write_outputs(out, cfg, color_rules=rules)
        if job["styled"]:
            files["styled"] = runspec.write_styled(
                out, runfile.styled_path_for(cfg["path"]), name=job["name"], source="command",
                color_rules=rules)
        report["outputs"] = {k: str(v) for k, v in files.items() if v}
        if cfg["report"] is not None:
            runspec._atomic_text(cfg["report"], json.dumps(report, indent=2, default=str))
        return [f"wrote {k}: {v}" for k, v in files.items() if v]

    # ── validate: in-process ─────────────────────────────────────────────

    def _validate(self, argv: list) -> None:
        from .. import runspec
        args = self._parse(argv)
        if args is None:
            return
        try:
            spec, _path, name = self._spec_of(args)
            errors = runspec.validate(spec)
            if errors:
                raise runspec.SpecError(errors)
            res = runspec.resolve(spec, latest=self.win._latest_data_date())
        except runspec.SpecError as exc:
            return self.echo("\n".join(f"invalid spec: {e}" for e in exc.errors), "err")
        lines = [f"{name}: valid ({'lookup' if res.lookup else 'scan'}"
                 + (f", base preset {res.base_preset!r}" if res.base_preset else "") + ")"]
        lines += [f"  {lbl}: {s} .. {e}" for lbl, s, e in res.labeled_tfs]
        if res.settings.refresh_revisions_passers:
            lines.append("  writes estimate revisions: needs --allow-writes")
        lines += [f"  warning: {w}" for w in res.warnings]
        self.echo("\n".join(lines))

    # ── backtest / describe / schedule: a separate process ───────────────

    def _run_process(self, argv: list) -> None:
        program, args, cwd, extra = cli_process(argv)
        proc = QProcess(self)
        env = QProcessEnvironment.systemEnvironment()
        for k, v in extra.items():
            env.insert(k, v)
        proc.setProcessEnvironment(env)
        proc.setWorkingDirectory(cwd)
        proc.readyReadStandardError.connect(self._on_stderr)
        proc.readyReadStandardOutput.connect(self._on_stdout)
        proc.finished.connect(self._on_finished)
        self._proc, self._proc_out, self._proc_argv = proc, b"", list(argv)
        self._set_busy(True)
        proc.start(program, args)
        if not proc.waitForStarted(10000):
            self.echo(f"could not start the command line ({program})", "err")
            self._proc = None
            self._set_busy(False)

    def _on_stderr(self) -> None:
        if self._proc is not None:
            data = bytes(self._proc.readAllStandardError()).decode("utf-8", "replace")
            for line in data.splitlines():
                if line.strip():
                    self.echo(line)

    def _on_stdout(self) -> None:
        if self._proc is not None:
            self._proc_out += bytes(self._proc.readAllStandardOutput())

    def _on_finished(self, code: int, _status=None) -> None:
        if self._proc is None:
            return
        self._on_stdout()
        self._on_stderr()
        text = self._proc_out.decode("utf-8", "replace")
        argv, self._proc = self._proc_argv, None
        self._set_busy(False)
        try:
            payload = json.loads(text) if text.strip() else None
        except ValueError:
            payload = None
        from .. import notify
        if isinstance(payload, dict) and argv and argv[0] in ("backtest",):
            summary, warn = notify.summary_for(argv[0], Path(argv[argv.index("--config") + 1]).stem
                                               if "--config" in argv else argv[0], payload, code)
            self.echo(summary, "err" if warn else "out")
            for k, v in (payload.get("files") or {}).items():
                self.echo(f"  {k}: {v}", "info")
        elif isinstance(payload, dict) and argv and argv[0] == "describe":
            n = len(payload.get("families", []))
            self.echo(f"describe: {n} filter families" if n else "describe: done", "info")
        elif isinstance(payload, dict) and payload.get("ok") is False:
            errs = payload.get("errors") or []
            self.echo(f"{payload.get('error', 'error')}: " + "; ".join(map(str, errs)), "err")
        elif text.strip() and payload is None:
            lines = text.splitlines()
            self.echo("\n".join(lines[:40]) + (f"\n… ({len(lines)} lines)" if len(lines) > 40 else ""))
        self.echo(f"[exit {code}]", "info" if code == 0 else "err")
        refresh = getattr(self.win, "_refresh_runs_tab", None)
        if callable(refresh) and argv and argv[0] in ("backtest",):
            refresh()

    # ── refresh: in this app (9.4.0) ─────────────────────────────────────

    def _refresh(self, argv: list) -> None:
        """`refresh ...` runs the data refresh inside the app, on a thread (a
        command-line process would be refused: the app holds the store)."""
        from .. import cli, refresh_state
        args = self._parse(argv)
        if args is None:
            return
        ar = getattr(self.win, "_app_refresh", None)
        if ar is None:
            return self.echo("Data refreshes are not available in this window.", "err")
        if args.target == "status":
            if ar.running():
                return self.echo(refresh_state.describe(refresh_state.read_status()), "info")
            return self.echo("No data refresh is running in the app.", "info")
        if args.target == "stop":
            if ar.stop():
                return self.echo("Asked the data refresh to stop at the next ticker.", "info")
            return self.echo("No data refresh is running in the app.", "info")
        problems = cli._refresh_problems(args)
        if problems:
            return self.echo("; ".join(problems), "err")
        why = ar.start(args.target, cli._refresh_options(args), origin="command",
                       on_line=lambda ln: self.echo(ln), on_done=self._on_refresh_done)
        if why:
            return self.echo(f"Not started: {why}.", "err")
        self._refreshing = True
        self._set_busy(True)
        self.echo("Running in the app; Stop stops it at the next ticker.", "info")

    def _on_refresh_done(self, report: dict) -> None:
        from .. import refresh
        self._refreshing = False
        self._set_busy(False)
        self.echo(refresh.summary_line(report), "info" if report.get("ok") else "err")

    def stop(self) -> None:
        ar = getattr(self.win, "_app_refresh", None)
        if getattr(self, "_refreshing", False) and ar is not None and ar.stop():
            self.echo("Stopping the data refresh at the next ticker…", "info")
            return
        if self._proc is not None:
            self.echo("Stopping…", "info")
            self._proc.kill()
        elif self._window_run is not None:
            win = self.win
            if getattr(win, "_worker", None) is None and                     getattr(win, "_lookup_refresh", None) is None:
                # Nothing is running for it any more (a cancelled pre-lookup
                # refresh never starts the lookup): release the panel.
                self._window_run = None
                win.__dict__.pop("_run_origin", None)
                self._set_busy(False)
                self.echo("Stopped.", "info")
            else:
                win._stop_scan()
