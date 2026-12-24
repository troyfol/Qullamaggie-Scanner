"""Trade Scanner command line (v9.0.0, Phase 8) — scans with no window.

    Trade_Scanner_CLI scan (--spec FILE | --preset NAME) [--out PATH] [--allow-writes]
                           [--quiet] [--styled] [--toast] [--label TEXT]
    Trade_Scanner_CLI validate --spec FILE
    Trade_Scanner_CLI describe [--out FILE]
    Trade_Scanner_CLI backtest --config FILE [--out DIR] [--quiet] [--toast] [--label TEXT]
    Trade_Scanner_CLI schedule add|list|remove|enable|disable|run|runs|progress|sync ...  (9.1.0)
    Trade_Scanner_CLI refresh daily|universe|ohlcv|...|stop|status [options]  (9.4.0)

9.4.0: `refresh` runs the app's data refreshes without its window (refresh.py;
a SCHEDULED one runs in the app, opened minimized for it: 10.0.0, jobs.py)
- `refresh daily` is what the app does when you open it. It writes the data
folder, holds the app's one-copy guard while it runs, and hands itself to the
app when the app is open (`--no-handoff` refuses instead, exit 3).

9.1.0: `--toast` shows a Windows notification with the result (notify.py, no
Qt); `scan --preset` runs a saved preset with no spec file; `schedule` runs
any of the other commands at set times through Windows Task Scheduler
(jobs.py) - the only command here that writes to the data folder (its job
list), apart from `scan --allow-writes`.

From source: ``python -m trade_scanner_fh.cli ...`` (with
TRADE_SCANNER_FH_DATA_DIR pointing at a scanner_data folder). The frozen
``Trade_Scanner_CLI.exe`` sits beside ``Trade_Scanner_FH.exe`` and reads the
same ``scanner_data/``.

stdout carries JSON only (the run report, the validation result, or the
registry); progress and log lines go to stderr. Read-only: see `runspec`.
Exit codes: 0 success, 1 unexpected error, 2 invalid spec, 3 writes refused
(pass --allow-writes), 4 the store cannot serve the run, 5 stopped from the
progress window (a background job, 9.5.0). No Qt is imported.

9.5.0: a command run as a background job also reports to its progress file
(job_progress.py) and can be stopped through it; `schedule progress` prints
what is running, `--window` opens the progress window.
"""
from __future__ import annotations

import argparse
import json
import logging
import sys
import time
import traceback
from pathlib import Path

from . import __version__, job_progress

PROG = "Trade_Scanner_CLI"


def _streams() -> None:
    """UTF-8 on both streams where possible; a console that cannot show a
    character gets a replacement, never a crash."""
    for stream in (sys.stdout, sys.stderr):
        try:
            stream.reconfigure(encoding="utf-8", errors="replace")
        except (AttributeError, ValueError, OSError):
            pass


def _logging(quiet: bool) -> None:
    handler = logging.StreamHandler(sys.stderr)
    handler.setFormatter(logging.Formatter("%(message)s"))
    root = logging.getLogger("scanner")
    root.handlers[:] = [handler]
    root.setLevel(logging.WARNING if quiet else logging.INFO)
    root.propagate = False


_LAST: dict = {}          # the last JSON written to stdout (for --toast)


def _emit(obj) -> None:
    _LAST["payload"] = obj
    sys.stdout.write(json.dumps(obj, indent=2, default=str) + "\n")
    sys.stdout.flush()


def _err(msg: str) -> None:
    sys.stderr.write(msg + "\n")
    sys.stderr.flush()


class _Progress:
    """One stderr line per period every ~10% (not one per ticker)."""

    def __init__(self, quiet: bool):
        self.quiet = quiet
        self.last = {}
        self.tracker = job_progress.current()    # 9.5.0: a background job's file
        self.period = None

    def plan(self, labels) -> None:
        if self.tracker:
            self.period = None
            self.tracker.plan([f"Scan {lbl}" for lbl in labels])

    def __call__(self, done: int, total: int, text: str) -> None:
        label = text.rsplit("  ", 1)[0]
        if self.tracker and total > 0:
            if label != self.period:
                self.period = label
                self.tracker.begin(f"Scan {label}")
            self.tracker.count(done, total)
        if self.quiet or total <= 0:
            return
        step = int(done * 10 / total)
        if self.last.get(label) == step and done != total:
            return
        self.last[label] = step
        _err(f"  {label}: {done:,} / {total:,}")


class _BacktestProgress:
    """A backtest's stages and scan count, for a background job's progress file
    (9.5.0). On a terminal the backtest's own lines already say it."""

    def __init__(self, tracker):
        self.plan, self.begin, self._count = tracker.plan, tracker.begin, tracker.count

    def __call__(self, done: int, total: int, text: str) -> None:
        self._count(done, total, text)


def _say(quiet: bool):
    """The engine's lines: to stderr (unless --quiet) and to the progress file
    of the background job this process runs, if any."""
    tracker = job_progress.current()

    def say(line):
        if not quiet:
            _err(line)
        if tracker:
            tracker.line(line)
    return say


def _should_stop():
    tracker = job_progress.current()
    return tracker.stop_requested if tracker else None


def _failure(code: int, kind: str, errors) -> int:
    from . import runspec
    _emit({"ok": False, "exit_code": code, "error": kind, "errors": list(errors),
           "spec_version": runspec.SPEC_VERSION, "version": __version__})
    for e in errors:
        _err(f"{kind}: {e}")
    return code


def _preset_spec(name: str) -> dict:
    """`scan --preset NAME` (9.1.0): a saved preset as it stands, no spec file."""
    from . import runspec
    return {"spec_version": runspec.SPEC_VERSION, "base": {"preset": name}}


def _preset_out(name: str) -> Path:
    import re
    stem = re.sub(r"[^A-Za-z0-9._-]+", "_", name).strip("._") or "preset"
    return Path.cwd() / f"{stem}_results.csv"


def cmd_scan(args) -> int:
    from . import runspec
    spec_path = Path(args.spec) if args.spec else None
    try:
        if spec_path is None:
            spec = _preset_spec(args.preset)
            out_path = Path(args.out) if args.out else _preset_out(args.preset)
            out = runspec.run_spec(spec, allow_writes=args.allow_writes,
                                   out_path=out_path, progress=_Progress(args.quiet),
                                   say=_say(args.quiet), styled=args.styled,
                                   should_stop=_should_stop())
            return _scan_done(args, out)
        spec = runspec.read_spec_file(spec_path)
        out_path = Path(args.out) if args.out else None
        if out_path is None and isinstance(spec, dict):
            o = spec.get("output") if isinstance(spec.get("output"), dict) else {}
            if o.get("path"):
                p = Path(o["path"])
                out_path = p if p.is_absolute() else spec_path.parent / p
            else:
                out_path = spec_path.with_name(spec_path.stem + "_results.csv")
        out = runspec.run_spec(spec, allow_writes=args.allow_writes,
                               out_path=out_path, spec_path=spec_path,
                               progress=_Progress(args.quiet), say=_say(args.quiet),
                               styled=args.styled, should_stop=_should_stop())
    except runspec.SpecError as exc:
        return _failure(runspec.EXIT_INVALID, "invalid spec", exc.errors)
    except runspec.WritesRefused as exc:
        return _failure(runspec.EXIT_REFUSED, "writes refused", [str(exc)])
    except runspec.Stopped as exc:
        return _failure(runspec.EXIT_STOPPED, "stopped", [str(exc)])
    except runspec.StoreError as exc:
        return _failure(runspec.EXIT_STORE, "store", [str(exc)])
    except Exception as exc:                      # noqa: BLE001
        _err(traceback.format_exc())
        return _failure(runspec.EXIT_ERROR, "error", [f"{type(exc).__name__}: {exc}"])
    return _scan_done(args, out)


def _scan_done(args, out) -> int:
    if not args.quiet:
        for lbl in out.period_order:
            _err(f"{lbl}: {len(out.frames.get(lbl, ())):,} result(s)")
        for k, v in out.files.items():
            _err(f"wrote {k}: {v}")
    _emit(out.report)
    return out.exit_code


def cmd_validate(args) -> int:
    from . import periods, runspec
    try:
        spec = runspec.read_spec_file(Path(args.spec))
        errors = runspec.validate(spec)
        if errors:
            raise runspec.SpecError(errors)
        universe, syms, _cached = runspec.load_store()
        latest = periods.latest_data_date(syms)
        res = runspec.resolve(spec, latest=latest)
    except runspec.SpecError as exc:
        return _failure(runspec.EXIT_INVALID, "invalid spec", exc.errors)
    except runspec.StoreError as exc:
        return _failure(runspec.EXIT_STORE, "store", [str(exc)])
    except Exception as exc:                      # noqa: BLE001
        _err(traceback.format_exc())
        return _failure(runspec.EXIT_ERROR, "error", [f"{type(exc).__name__}: {exc}"])
    st = res.settings
    writes = bool(st.refresh_revisions_passers)
    # 9.1.0: would a writing run be refused right now? (probe only)
    from . import config, single_instance
    blocked = writes and single_instance.held_elsewhere(config.DATA_DIR)
    _emit({
        "ok": True, "exit_code": runspec.EXIT_OK, "version": __version__,
        "spec_version": runspec.SPEC_VERSION,
        "kind": "lookup" if res.lookup else "scan",
        "base_preset": res.base_preset,
        "newest_ohlcv_date": latest.isoformat(),
        "periods": [{"label": lbl, "start": s.isoformat(), "end": e.isoformat()}
                    for lbl, s, e in res.labeled_tfs],
        "sequenced": res.sequenced,
        "writes": writes,
        "needs_allow_writes": writes,
        "writes_blocked_by_open_app": bool(blocked),
        "warnings": list(res.warnings),
        "resolved": runspec.spec_from_state(st, res.rows),
    })
    return runspec.EXIT_OK


def cmd_describe(args) -> int:
    from . import runspec
    data = runspec.describe()
    if args.out:
        Path(args.out).write_text(json.dumps(data, indent=2, default=str),
                                  encoding="utf-8")
        _err(f"wrote {args.out}")
    else:
        _emit(data)
    return 0


def cmd_backtest(args) -> int:
    """v9.0.0 (Phase 9): run a backtest config; writes only its output folder."""
    from . import backtest, runspec
    cfg_path = Path(args.config)
    tracker = job_progress.current()
    try:
        res = backtest.run_backtest(cfg_path, out_dir=Path(args.out) if args.out else None,
                                    say=_say(args.quiet), should_stop=_should_stop(),
                                    progress=_BacktestProgress(tracker) if tracker else None)
    except backtest.ConfigError as exc:
        return _failure(runspec.EXIT_INVALID, "invalid backtest config", exc.errors)
    except backtest.Stopped as exc:
        return _failure(runspec.EXIT_STOPPED, "stopped", [str(exc)])
    except runspec.StoreError as exc:
        return _failure(runspec.EXIT_STORE, "store", [str(exc)])
    except Exception as exc:                      # noqa: BLE001
        _err(traceback.format_exc())
        return _failure(runspec.EXIT_ERROR, "error", [f"{type(exc).__name__}: {exc}"])
    counts = res.signals.groupby("variant").size().to_dict() if len(res.signals) else {}
    sc = res.scorecard
    sig = sc[sc["holm_pass"] & sc["rw_pass"]] if len(sc) else sc
    card = {"tests": int(len(sc)),
            "significant": [{"variant": r["variant"], "test": r["test"], "metric": r["metric"],
                             "direction": "higher" if r["theta"] > 0 else "lower"}
                            for _i, r in sig.iterrows()] if len(sc) else []}
    _emit({"ok": True, "exit_code": runspec.EXIT_OK, "version": __version__,
           "dates": len(res.dates), "signals": counts, "scorecard": card,
           "files": {k: str(v) for k, v in res.files.items()},
           "seconds": res.run.get("seconds"),
           "peak_memory_mb": res.run.get("peak_memory_mb")})
    return runspec.EXIT_OK


def _job_line(row: dict) -> str:
    last = row.get("last_run") or {}
    when = (last.get("started") or "").replace("T", " ")
    tail = f"last {when}: {last.get('summary')}" if last else "not run yet"
    state = "on" if row["enabled"] else "off"
    if row.get("running"):
        tail = f"RUNNING NOW: {row['running']}; {tail}"
    if row.get("registered") is False:
        state += ", task missing (run: schedule sync)"
    from .jobs import next_text
    when = f"after '{row['after']}'" if row.get("after") else f"{row['window']} {row['days']}"
    return (f"  {row['name']}  [{when}, {state}]\n"
            f"      {row['command']}\n      next {next_text(row)}; {tail}")


def cmd_schedule(args) -> int:
    """9.1.0: scheduled jobs through Windows Task Scheduler (see jobs.py)."""
    from . import jobs, runspec
    act = args.action
    try:
        if act in ("add", "daily-refresh"):
            if act == "daily-refresh":
                # 9.4.0: the shortcut for the app's launch sequence on a timetable.
                name, cmd = args.name, ["refresh", "daily"]
                if args.no_sweeps:
                    cmd.append("--no-sweeps")
                if args.allow_bulk:
                    cmd.append("--allow-bulk")
                if args.no_prompt:
                    cmd.append("--no-prompt")
            else:
                name, cmd = args.name, list(args.cmd)
            after = getattr(args, "after", None) or ""
            if after and args.days:
                raise jobs.JobError("--days goes with --at: a job that runs after another "
                                    "runs whenever that one does")
            if after and args.within is not None:
                raise jobs.JobError("--within goes with --at: a job that runs after another "
                                    "starts when that one has finished")
            job = jobs.add_job(name, cmd, at=args.at or "", days=args.days or "mon-fri",
                               enabled=not args.disabled, after=after, within=args.within,
                               replace=name if args.replace else None)
            _err(f"scheduled '{job.name}': {job.when_text()} -> "
                 f"Trade_Scanner_CLI {job.command_line()}")
            spread = jobs.spread_minutes(job)
            if spread:
                a, b = jobs.window_text(job.time, spread).split("-")
                _err(f"  It starts at a random moment between {a} and {b}, a different one "
                     f"each time (--within).")
            warnings = [] if job.after else jobs.timing_warnings(
                job.time, job.days, job.argv, within=spread)
            for w in warnings:
                _err(f"  note: {w}")
            if job.argv[:2] == ["refresh", "daily"]:
                _err("  It runs in the app, which it opens minimized (or finds open) and "
                     "leaves open. The first run after a market close updates every "
                     "ticker's prices: about 2 hours. The app can be used meanwhile.")
            _emit({"ok": True, "exit_code": 0, "job": job.to_dict(),
                   "task": jobs.task_path(job.name), "warnings": warnings})
        elif act == "list":
            rows = jobs.status()
            if not args.quiet:
                _err(f"{len(rows)} scheduled job(s) for {jobs._config().DATA_DIR}")
                for r in rows:
                    _err(_job_line(r))
            _emit({"ok": True, "exit_code": 0, "task_folder": jobs.task_folder(),
                   "jobs": rows})
        elif act == "remove":
            if args.all:
                gone = jobs.remove_all()
                _err(f"removed {len(gone)} job(s)/task(s)")
                _emit({"ok": True, "exit_code": 0, "removed": gone})
            else:
                if not args.name:
                    raise jobs.JobError("give the job's name, or --all")
                job = jobs.remove_job(args.name)
                _err(f"removed '{job.name}' (its run records stay in "
                     f"{jobs.runs_dir(job.name)})")
                _emit({"ok": True, "exit_code": 0, "removed": [job.name]})
        elif act in ("enable", "disable"):
            job = jobs.set_enabled(args.name, act == "enable")
            _emit({"ok": True, "exit_code": 0, "job": job.to_dict()})
        elif act == "run":
            job = jobs.run_now(args.name)
            _err(f"started '{job.name}' through Task Scheduler; its toast and "
                 f"record (schedule runs) follow when it finishes")
            _emit({"ok": True, "exit_code": 0, "started": job.name})
        elif act == "runs":
            if jobs.find(jobs.load_jobs(), args.name) is None:
                raise jobs.JobError(f"no job named {args.name!r}")
            recs = jobs.recent_runs(args.name, args.last)
            if not args.quiet:
                for r in recs:
                    how = ("skipped" if r.get("skipped") else "cancelled"
                           if r.get("cancelled") else f"exit {r.get('exit_code')}")
                    _err(f"  {r.get('started')}  {how}  {r.get('summary')}")
            _emit({"ok": True, "exit_code": 0, "runs": recs})
        elif act == "progress":
            live = job_progress.running()
            if not args.quiet:
                for e in live:
                    _err(f"{e['job']}: {job_progress.describe(e)}")
                if not live:
                    _err("no background job is running on this data folder")
            if args.window:
                jobs.launch_progress_window(show=True)
            _emit({"ok": True, "exit_code": 0, "running": live})
        elif act == "sync":
            res = jobs.sync()
            _err(f"registered {len(res['registered'])} job(s); removed "
                 f"{len(res['removed_orphans'])} task(s) no job owns")
            _emit({"ok": True, "exit_code": 0, **res})
    except jobs.JobError as exc:
        return _failure(runspec.EXIT_INVALID, "schedule", exc.errors)
    except Exception as exc:                      # noqa: BLE001
        _err(traceback.format_exc())
        return _failure(runspec.EXIT_ERROR, "error", [f"{type(exc).__name__}: {exc}"])
    return 0


# ── refresh (9.4.0) ───────────────────────────────────────────────────────

_TICKER_TARGETS = ("ohlcv", "zacks", "finviz", "finnhub")


def _refresh_problems(args) -> list:
    from . import refresh
    t = args.target
    if t in ("stop", "status"):
        return []
    tgt = refresh.TARGETS[t]
    out = []
    if args.mode and args.mode not in tgt.modes:
        out.append(f"--mode {args.mode}: {t} takes " + (" | ".join(tgt.modes) or "no mode"))
    if args.deep is not None:
        if t != "ohlcv":
            out.append("--deep is for `refresh ohlcv`")
        elif not 1 <= args.deep <= 400:
            out.append("--deep N: 1 to 400 market days")
    if args.missing_only and t != "ohlcv":
        out.append("--missing-only is for `refresh ohlcv`")
    if args.no_overwrite and args.deep is None:
        out.append("--no-overwrite goes with --deep N")
    if args.tickers and t not in _TICKER_TARGETS:
        out.append("--tickers is for " + ", ".join(_TICKER_TARGETS))
    if sum(bool(x) for x in (args.deep is not None, args.missing_only, args.tickers)) > 1:
        out.append("pick one of --deep, --missing-only, --tickers")
    if args.allow_bulk and t not in ("daily", "earnings", "zacks", "finviz", "finnhub"):
        out.append("--allow-bulk is for the earnings smart refresh (daily, earnings)")
    if args.with_finnhub and t not in ("daily", "earnings"):
        out.append("--with-finnhub is for daily / earnings")
    if args.no_sweeps and t != "daily":
        out.append("--no-sweeps is for `refresh daily`")
    return out


def _refresh_options(args):
    from . import refresh
    from .tickers import parse_ticker_list
    return refresh.Options(
        force=bool(args.force), mode=args.mode or "",
        tickers=tuple(parse_ticker_list(args.tickers)) if args.tickers else (),
        deep_days=int(args.deep or 0), overwrite=not args.no_overwrite,
        missing_only=bool(args.missing_only), allow_bulk=bool(args.allow_bulk),
        with_finnhub=bool(args.with_finnhub), sweeps=not args.no_sweeps)


def refresh_argv(args) -> list:
    """The command line of this refresh, for a hand-off request."""
    out = ["refresh", args.target]
    for flag, on in (("--force", args.force), ("--missing-only", args.missing_only),
                     ("--no-overwrite", args.no_overwrite), ("--allow-bulk", args.allow_bulk),
                     ("--with-finnhub", args.with_finnhub), ("--no-sweeps", args.no_sweeps)):
        if on:
            out.append(flag)
    if args.mode:
        out += ["--mode", args.mode]
    if args.deep is not None:
        out += ["--deep", str(args.deep)]
    if args.tickers:
        out += ["--tickers", args.tickers]
    return out


def cmd_refresh(args) -> int:
    """9.4.0: the app's data refreshes without its window (see refresh.py)."""
    import os
    from . import config, refresh, refresh_state, single_instance
    from .runspec import JOB_ENV
    t = args.target
    if t == "status":
        st = refresh_state.running_status()
        if st and not args.quiet:
            _err(refresh_state.describe(st))
        elif not args.quiet:
            _err("no refresh is running on this data folder")
        _emit({"ok": True, "exit_code": 0, "running": bool(st), "status": st or {},
               "data_dir": str(config.DATA_DIR)})
        return 0
    if t == "stop":
        st = refresh_state.running_status()
        if st:
            refresh_state.request_stop()
            _err(f"asked it to stop: {refresh_state.describe(st)} - it stops at the next ticker")
        else:
            refresh_state.clear_stop()
            _err("no refresh is running on this data folder")
        _emit({"ok": True, "exit_code": 0, "stop_requested": bool(st)})
        return 0
    problems = _refresh_problems(args)
    if problems:
        return _failure(2, "invalid refresh", problems)
    job = os.environ.get(JOB_ENV) or None
    with single_instance.hold(config.DATA_DIR) as ok:
        if not ok:
            running = refresh_state.running_status()
            if running:
                return _failure(3, "refused", [
                    f"a refresh is already running: {refresh_state.describe(running)}"])
            if args.no_handoff:
                return _failure(3, "refused", [
                    "the app (or another writing run) is open on this data folder; "
                    "close it, or leave out --no-handoff and the app runs the refresh"])
            req = refresh_state.write_request(refresh_argv(args), job=job)
            _err("The app is open on this data folder: the refresh was handed to it. "
                 "It runs it within a minute and shows a toast when done.")
            _emit({"ok": True, "exit_code": 0, "command": "refresh", "target": t,
                   "title": refresh.TARGETS[t].title, "handed_off": True,
                   "request": req.name, "job": job, "data_dir": str(config.DATA_DIR)})
            return 0
        config.ensure_dirs()
        # The OHLCV update both emits its lines (printed through the refresh's
        # own logger) and logs some of them; only the emitted copy is shown.
        logging.getLogger("scanner.gui").setLevel(logging.WARNING)
        try:
            report = refresh.run(t, _refresh_options(args), job=job)
        except refresh.RefreshError as exc:
            return _failure(exc.code, "refused", [str(exc)])
        finally:
            logging.getLogger("scanner.gui").setLevel(logging.NOTSET)
    if not args.quiet:
        _err(refresh.summary_line(report))
    _emit(report)
    return int(report["exit_code"])


def _toast_label(args) -> str:
    if getattr(args, "label", None):
        return args.label
    if args.command == "refresh":
        from .refresh import TARGETS
        tgt = TARGETS.get(args.target)
        if tgt is not None:
            return tgt.title
    for attr in ("preset", "spec", "config"):
        v = getattr(args, attr, None)
        if v:
            return v if attr == "preset" else Path(v).stem
    return args.command


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        prog=PROG,
        description="Trade Scanner FH without the window: run a scan from a "
                    "JSON run spec. Read-only unless --allow-writes.",
        epilog="Exit codes: 0 ok, 1 error, 2 invalid spec, 3 writes refused, "
               "4 store cannot serve the run, 5 stopped. See docs/run_spec.md.")
    p.add_argument("--version", action="version", version=f"%(prog)s {__version__}")
    sub = p.add_subparsers(dest="command", required=True)
    s = sub.add_parser("scan", help="run a spec (or a saved preset) and write its "
                                    "results + report")
    which = s.add_mutually_exclusive_group(required=True)
    which.add_argument("--spec", help="the run spec (JSON)")
    which.add_argument("--preset", help="a saved preset, run as it stands (no spec "
                                        "file needed)")
    s.add_argument("--out", help="results file (.csv .xlsx .parquet .json); "
                                 "overrides output.path")
    s.add_argument("--allow-writes", action="store_true",
                   help='allow refresh.revisions = "passers" (fetches and '
                        "writes estimate revisions; refused while the app is open)")
    s.add_argument("--quiet", action="store_true",
                   help="no progress; the report still goes to stdout")
    s.add_argument("--styled", action="store_true",
                   help="also write the in-app file <results>.tsfh.parquet beside the "
                        "results: every column, so the app's Runs tab opens it styled")
    _toast_args(s)
    s.set_defaults(func=cmd_scan)
    v = sub.add_parser("validate", help="resolve and check a spec without scanning")
    v.add_argument("--spec", required=True)
    v.set_defaults(func=cmd_validate)
    d = sub.add_parser("describe", help="every family, setting, range, default "
                                        "and column, as JSON")
    d.add_argument("--out", help="write to this file instead of stdout")
    d.set_defaults(func=cmd_describe)
    b = sub.add_parser("backtest", help="run a backtest config: point-in-time scans "
                                        "at past dates, then what followed")
    b.add_argument("--config", required=True, help="the backtest config (JSON)")
    b.add_argument("--out", help="output folder; overrides the config's output")
    b.add_argument("--quiet", action="store_true", help="no progress lines")
    _toast_args(b)
    b.set_defaults(func=cmd_backtest)

    from .refresh import TARGETS
    rf = sub.add_parser(
        "refresh", help="the app's data refreshes, without the app (9.4.0)",
        description="Refresh the data stores the way the app's Data menu does. "
                    "`refresh daily` is what the app does when you open it (plus the "
                    "weekly finviz sweeps when due). Writes the data folder; while the "
                    "app is open the refresh is handed to the app.",
        epilog="targets: " + "; ".join(f"{t.name} - {t.help}" for t in TARGETS.values())
               + "; stop - ask a running refresh to stop; status - what is running")
    rf.add_argument("target", choices=list(TARGETS) + ["stop", "status"])
    rf.add_argument("--force", action="store_true",
                    help="run even when not due (the OHLCV gate, the daily Nasdaq "
                         "sweep, the weekly sweeps; a universe download)")
    rf.add_argument("--mode", help="bulk | gap | smart (zacks/finviz/finnhub), bulk | gap "
                                   "(sector-map), stale | gap (attributes)")
    rf.add_argument("--tickers", help="these tickers only, e.g. AAPL,MSFT (ohlcv and the "
                                      "earnings sources: a spot fill)")
    rf.add_argument("--deep", type=int, metavar="N",
                    help="ohlcv: re-pull the last N market days for every cached ticker")
    rf.add_argument("--no-overwrite", action="store_true",
                    help="with --deep: keep cached bars that disagree (default overwrites)")
    rf.add_argument("--missing-only", action="store_true",
                    help="ohlcv: only tickers with no cached prices")
    rf.add_argument("--allow-bulk", action="store_true",
                    help="run an earnings smart refresh even when over the bulk limit")
    rf.add_argument("--with-finnhub", action="store_true",
                    help="include Finnhub in the earnings smart refresh")
    rf.add_argument("--no-sweeps", action="store_true",
                    help="daily: leave out the weekly finviz sweep (attributes, estimate revisions, quarters)")
    rf.add_argument("--no-handoff", action="store_true",
                    help="refuse (exit 3) instead of handing the refresh to an open app; "
                         "a scheduled refresh runs without the app")
    rf.add_argument("--no-prompt", action="store_true",
                    help="scheduled runs: don't ask at the start, run it minimized at once "
                         "(9.4.1; a typed command never asks)")
    rf.add_argument("--quiet", action="store_true", help="no progress lines")
    _toast_args(rf)
    rf.set_defaults(func=cmd_refresh)

    sc = sub.add_parser(
        "schedule", help="run any of the commands above at set times, through "
                         "Windows Task Scheduler (with a toast)",
        description="Scheduled jobs run through Windows Task Scheduler whether or "
                    "not the app is open, while you are logged on. Each run shows "
                    "a toast and keeps a record (schedule runs NAME).")
    ss = sc.add_subparsers(dest="action", required=True)
    a = ss.add_parser("add", help="add (or with --replace, change) a job",
                      usage="%(prog)s NAME (--at HH:MM [--within MIN] [--days DAYS] | --after JOB) "
                            "[--disabled] [--replace] COMMAND ...",
                      epilog='examples: schedule add "Momo sweep" --at 17:30 '
                             '--days mon-fri scan --preset "breakout"; '
                             'schedule add "Morning scan" --after "Daily refresh" '
                             'scan --preset "breakout"')
    a.add_argument("name", help="the job's name (shown in the toast)")
    when = a.add_mutually_exclusive_group(required=True)
    when.add_argument("--at", help="local time, 24-hour HH:MM")
    when.add_argument("--after", metavar="JOB",
                      help="run when this job has finished, instead of at a time; "
                           "skipped when it failed or was stopped (9.5.0)")
    a.add_argument("--days", default=None,
                   help="mon-fri (default), daily, weekdays, weekends, "
                        "mon,wed,fri, ...")
    _within_arg(a)
    a.add_argument("--disabled", action="store_true", help="add it switched off")
    a.add_argument("--replace", action="store_true",
                   help="change the existing job of this name")
    a.set_defaults(cmd=[])     # COMMAND ... is split off by `split_job_command`
    dr = ss.add_parser(
        "daily-refresh", help="schedule the daily data refresh (what the app does at "
                              "launch) - a shortcut for: schedule add \"Daily refresh\" "
                              "--at HH:MM refresh daily",
        epilog="examples: schedule daily-refresh --at 17:05; "
               "schedule daily-refresh --at 23:30 --within 90 --days daily")
    dr.add_argument("--at", required=True, help="local time, 24-hour HH:MM")
    dr.add_argument("--days", default="mon-fri", help="mon-fri (default), daily, ...")
    _within_arg(dr)
    dr.add_argument("--name", default="Daily refresh", help='the job\'s name (default '
                                                            '"Daily refresh")')
    dr.add_argument("--no-sweeps", action="store_true",
                    help="leave out the weekly finviz sweep (attributes, estimate revisions, quarters)")
    dr.add_argument("--allow-bulk", action="store_true",
                    help="run a bulk-sized earnings smart refresh instead of skipping it")
    dr.add_argument("--no-prompt", action="store_true",
                    help="don't ask at the start, run it minimized at once")
    dr.add_argument("--disabled", action="store_true", help="add it switched off")
    dr.add_argument("--replace", action="store_true",
                    help="change the existing job of this name")
    lst = ss.add_parser("list", help="every job, its next start and last result")
    lst.add_argument("--quiet", action="store_true", help="JSON only")
    rm = ss.add_parser("remove", help="remove a job and its task (or --all)")
    rm.add_argument("name", nargs="?")
    rm.add_argument("--all", action="store_true",
                    help="every job and task of this data folder")
    for act, text in (("enable", "switch a job on"), ("disable", "switch a job off"),
                      ("run", "start a job now, through Task Scheduler")):
        x = ss.add_parser(act, help=text)
        x.add_argument("name")
    rr = ss.add_parser("runs", help="a job's recent runs")
    rr.add_argument("name")
    rr.add_argument("--last", type=int, default=10)
    rr.add_argument("--quiet", action="store_true", help="JSON only")
    pg = ss.add_parser("progress", help="what every running background job is doing (9.5.0)")
    pg.add_argument("--window", action="store_true",
                    help="open the progress window (a tray icon while jobs run)")
    pg.add_argument("--quiet", action="store_true", help="JSON only")
    ss.add_parser("sync", help="re-register every job (e.g. after moving the app "
                               "folder) and remove tasks no job owns")
    sc.set_defaults(func=cmd_schedule)
    return p


def _within_arg(p) -> None:
    from .jobs import MAX_START_WINDOW_MIN, REFRESH_START_SPREAD_MIN
    p.add_argument("--within", type=int, default=None, metavar="MIN",
                   help="start at a random moment in the MIN minutes after --at, a different "
                        "one each time, so no site is asked at the same minute every night "
                        f"(10.0.1; 0 to {MAX_START_WINDOW_MIN}; 0 = exactly on time; default "
                        f"{REFRESH_START_SPREAD_MIN} for a refresh, 0 for anything else)")


_ADD_VALUE_OPTS = ("--at", "--after", "--days", "--within")


def split_job_command(argv: list) -> tuple:
    """`schedule add NAME [options] COMMAND ...`: return (argv without the
    job's command, the job's command or None). The command starts at `--`,
    else at the first plain word after the job's name, so its own options
    (--out, --quiet...) never reach the `add` parser. argparse's REMAINDER
    cannot do this: it swallows `--at` whenever it follows the name."""
    if argv[:2] != ["schedule", "add"]:
        return list(argv), None
    head, seen_name, i = argv[:2], False, 2
    while i < len(argv):
        tok = argv[i]
        if tok == "--":
            return head, argv[i + 1:]
        if tok in _ADD_VALUE_OPTS:
            head += argv[i:i + 2]
            i += 2
            continue
        if tok.startswith("-"):
            head.append(tok)
        elif not seen_name:
            head.append(tok)
            seen_name = True
        else:
            return head, argv[i:]
        i += 1
    return head, []


def _toast_args(p) -> None:
    p.add_argument("--toast", action="store_true",
                   help="show a Windows notification with the result when done "
                        "(keeps the command open a few seconds while it shows)")
    p.add_argument("--label", help="the name the notification uses (default: the "
                                   "spec, preset or config name)")


def main(argv=None) -> int:
    _streams()
    argv, job_cmd = split_job_command(list(sys.argv[1:] if argv is None else argv))
    args = build_parser().parse_args(argv)
    if job_cmd is not None:
        args.cmd = job_cmd
    # A backtest runs hundreds of scans: their per-scan INFO lines would bury
    # its own progress, so it logs warnings only.
    _logging(getattr(args, "quiet", False) or args.command == "backtest")
    t0 = time.time()
    _LAST.clear()
    code = args.func(args)
    if not getattr(args, "quiet", False) and args.command == "scan":
        _err(f"done in {time.time() - t0:.1f}s (exit {code})")
    if getattr(args, "toast", False):
        from . import notify
        text, warning = notify.summary_for(args.command, _toast_label(args),
                                           _LAST.get("payload"), code)
        notify.toast(text, warning=warning)
    return code


if __name__ == "__main__":
    sys.exit(main())
