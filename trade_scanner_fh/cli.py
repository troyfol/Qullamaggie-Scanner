"""Trade Scanner command line (v9.0.0, Phase 8) — scans with no window.

    Trade_Scanner_CLI scan --spec FILE [--out PATH] [--allow-writes] [--quiet]
    Trade_Scanner_CLI validate --spec FILE
    Trade_Scanner_CLI describe [--out FILE]
    Trade_Scanner_CLI backtest --config FILE [--out DIR] [--quiet]   (v9.0.0, Phase 9)

From source: ``python -m trade_scanner_fh.cli ...`` (with
TRADE_SCANNER_FH_DATA_DIR pointing at a scanner_data folder). The frozen
``Trade_Scanner_CLI.exe`` sits beside ``Trade_Scanner_FH.exe`` and reads the
same ``scanner_data/``.

stdout carries JSON only (the run report, the validation result, or the
registry); progress and log lines go to stderr. Read-only: see `runspec`.
Exit codes: 0 success, 1 unexpected error, 2 invalid spec, 3 writes refused
(pass --allow-writes), 4 the store cannot serve the run. No Qt is imported.
"""
from __future__ import annotations

import argparse
import json
import logging
import sys
import time
import traceback
from pathlib import Path

from . import __version__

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


def _emit(obj) -> None:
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

    def __call__(self, done: int, total: int, text: str) -> None:
        if self.quiet or total <= 0:
            return
        label = text.rsplit("  ", 1)[0]
        step = int(done * 10 / total)
        if self.last.get(label) == step and done != total:
            return
        self.last[label] = step
        _err(f"  {label}: {done:,} / {total:,}")


def _failure(code: int, kind: str, errors) -> int:
    from . import runspec
    _emit({"ok": False, "exit_code": code, "error": kind, "errors": list(errors),
           "spec_version": runspec.SPEC_VERSION, "version": __version__})
    for e in errors:
        _err(f"{kind}: {e}")
    return code


def cmd_scan(args) -> int:
    from . import runspec
    spec_path = Path(args.spec)
    try:
        spec = runspec.read_spec_file(spec_path)
        out_path = Path(args.out) if args.out else None
        if out_path is None and isinstance(spec, dict):
            o = spec.get("output") if isinstance(spec.get("output"), dict) else {}
            if o.get("path"):
                p = Path(o["path"])
                out_path = p if p.is_absolute() else spec_path.parent / p
            else:
                out_path = spec_path.with_name(spec_path.stem + "_results.csv")
        say = (lambda _l: None) if args.quiet else _err
        out = runspec.run_spec(spec, allow_writes=args.allow_writes,
                               out_path=out_path, spec_path=spec_path,
                               progress=_Progress(args.quiet), say=say)
    except runspec.SpecError as exc:
        return _failure(runspec.EXIT_INVALID, "invalid spec", exc.errors)
    except runspec.WritesRefused as exc:
        return _failure(runspec.EXIT_REFUSED, "writes refused", [str(exc)])
    except runspec.StoreError as exc:
        return _failure(runspec.EXIT_STORE, "store", [str(exc)])
    except Exception as exc:                      # noqa: BLE001
        _err(traceback.format_exc())
        return _failure(runspec.EXIT_ERROR, "error", [f"{type(exc).__name__}: {exc}"])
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
    say = (lambda _l: None) if args.quiet else _err
    try:
        res = backtest.run_backtest(cfg_path, out_dir=Path(args.out) if args.out else None,
                                    say=say)
    except backtest.ConfigError as exc:
        return _failure(runspec.EXIT_INVALID, "invalid backtest config", exc.errors)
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


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        prog=PROG,
        description="Trade Scanner FH without the window: run a scan from a "
                    "JSON run spec. Read-only unless --allow-writes.",
        epilog="Exit codes: 0 ok, 1 error, 2 invalid spec, 3 writes refused, "
               "4 store cannot serve the run. See docs/run_spec.md.")
    p.add_argument("--version", action="version", version=f"%(prog)s {__version__}")
    sub = p.add_subparsers(dest="command", required=True)
    s = sub.add_parser("scan", help="run a spec and write its results + report")
    s.add_argument("--spec", required=True, help="the run spec (JSON)")
    s.add_argument("--out", help="results file (.csv .xlsx .parquet .json); "
                                 "overrides output.path")
    s.add_argument("--allow-writes", action="store_true",
                   help='allow refresh.revisions = "passers" (fetches and '
                        "writes estimate revisions)")
    s.add_argument("--quiet", action="store_true",
                   help="no progress; the report still goes to stdout")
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
    b.set_defaults(func=cmd_backtest)
    return p


def main(argv=None) -> int:
    _streams()
    args = build_parser().parse_args(argv)
    # A backtest runs hundreds of scans: their per-scan INFO lines would bury
    # its own progress, so it logs warnings only.
    _logging(getattr(args, "quiet", False) or args.command == "backtest")
    t0 = time.time()
    code = args.func(args)
    if not getattr(args, "quiet", False) and args.command == "scan":
        _err(f"done in {time.time() - t0:.1f}s (exit {code})")
    return code


if __name__ == "__main__":
    sys.exit(main())
