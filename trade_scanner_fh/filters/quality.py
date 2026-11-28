"""Earnings-quality proxy (v9.0.0, Phase 6): free cash flow ÷ net income,
estimated from the finviz snapshot as P/E ÷ P/FCF.

    (Price / EPS) ÷ (Market cap / FCF) = FCF ÷ (EPS × shares) ≈ FCF ÷ net income

both trailing twelve months, as finviz prints them. Above 1 the reported
earnings are backed by at least as much free cash flow; well below 1 they are
not. N/A unless both ratios are positive — finviz prints no P/E for a loss and
no P/FCF for negative free cash flow, so "both positive" is close to "both
printed".

CURRENT values, not point-in-time: the snapshot keeps no history (invariant
81), so every period of a run sees the same value and a backdated scan sees
today's. The registry says so (`point_in_time=False`, like every snapshot
field) and the panel, the header and cell tooltips and the export header say
so in words.

Computed LATE, like the estimate revisions: the scanner's finviz join carries
only the fields a finviz row asked for, so this family reads its two inputs
itself — one cached read of two columns per store version — and only for the
rows still alive when its stage is reached (or the final rows when Display
Only). Leaves the join, and every scan without this row, untouched.
"""
from __future__ import annotations

import logging
import math
import threading

import pandas as pd

from .. import config
from .spec import HIGHER, NEEDS_SNAPSHOT, Check, Column, FilterSpec, Param

log = logging.getLogger("scanner.quality")

KEY = "fcf_ni_proxy"
GROUP = "quality"
SECTION = "Finviz Additional"
SUBSECTION = "Valuation"
MIN_DEFAULT = 0.8

PE_FIELD = "pe"
PFCF_FIELD = "pfcf"
_SYMBOL = "symbol"
_FETCHED = "fetched_at"

BASIS_COL = f"_{KEY}_basis"     # (pe, pfcf, fetched date ISO, N/A reason)

NOT_PIT = "current values, not point-in-time"

# N/A reasons (the cell tooltip words them).
NA_NO_STORE = "no snapshot store"
NA_NO_ROW = "no snapshot row"
NA_NO_PE = "no P/E"
NA_NO_PFCF = "no P/FCF"
NA_PE = "P/E not positive"
NA_PFCF = "P/FCF not positive"

HEADER = "FCF/NI Proxy"
EXPORT_HEADER = f"{HEADER} ({NOT_PIT})"
HEADER_TIP = (
    "Free cash flow ÷ net income, estimated as finviz P/E ÷ P/FCF "
    "(trailing twelve months). Above 1: the earnings are backed by cash. "
    "N/A unless both are positive (finviz prints no P/E for a loss and no "
    "P/FCF for negative free cash flow).\n"
    "Current values, not point-in-time: the latest finviz snapshot — the same "
    "in every period of a run, and a backdated scan sees today's value."
)
ROW_TIP = (
    "FCF ÷ net income, estimated as finviz P/E ÷ P/FCF (both from the finviz "
    "snapshot). Passes when the ratio is at least Min; N/A (either missing or "
    "not positive, or no snapshot) fails.\n"
    "Current values, not point-in-time: the snapshot keeps no history, so "
    "every period of a run — and a backdated scan — uses today's values."
)


def _num(x):
    """A finite float, or None."""
    if x is None:
        return None
    try:
        v = float(x)
    except (TypeError, ValueError):
        return None
    return v if math.isfinite(v) else None


def fcf_ni_proxy(pe, pfcf) -> tuple:
    """`(value, reason)`: P/E ÷ P/FCF when both are positive, else
    `(NaN, why)`. Pure: the whole family's arithmetic."""
    a, b = _num(pe), _num(pfcf)
    if a is None:
        return math.nan, NA_NO_PE
    if b is None:
        return math.nan, NA_NO_PFCF
    if a <= 0:
        return math.nan, NA_PE
    if b <= 0:
        return math.nan, NA_PFCF
    return a / b, None


# ── the two inputs, read once per store version ──────────────────────────

_LOCK = threading.Lock()
_CACHE: dict = {"key": None, "inputs": None}


def clear_cache() -> None:
    with _LOCK:
        _CACHE["key"] = None
        _CACHE["inputs"] = None


def _iso(ts):
    try:
        if ts is None or pd.isna(ts):
            return None
        return pd.Timestamp(ts).date().isoformat()
    except (TypeError, ValueError):
        return None


def _read(path):
    """`{SYMBOL: (pe, pfcf, fetched ISO date)}`, or None (no usable store).
    Never raises: like the join, a missing or unreadable store costs this
    family its values, never the scan."""
    cols = [_SYMBOL, _FETCHED, PE_FIELD, PFCF_FIELD]
    try:
        df = pd.read_parquet(path, columns=cols)
    except Exception:
        # An older store without one of the columns, or a damaged file:
        # the snapshot module's own reader logs and returns what it can.
        from .. import finviz_snapshot as _fvs
        df = _fvs.load_store()
    if df is None or df.empty or _SYMBOL not in df.columns:
        return None
    df = df.copy()
    for c in (PE_FIELD, PFCF_FIELD):
        df[c] = (pd.to_numeric(df[c], errors="coerce") if c in df.columns
                 else math.nan)
    if _FETCHED not in df.columns:
        df[_FETCHED] = pd.NaT
    df[_SYMBOL] = df[_SYMBOL].astype(str).str.upper()
    # One row per ticker is the store's rule; if two ever appear, the newest
    # fetch wins (`merge_rows`' own rule).
    df = df.sort_values(_FETCHED, kind="stable", na_position="first")
    df = df.drop_duplicates(_SYMBOL, keep="last")
    return {s: (_num(pe), _num(pf), _iso(f)) for s, pe, pf, f in zip(
        df[_SYMBOL], df[PE_FIELD], df[PFCF_FIELD], df[_FETCHED])}


def snapshot_inputs():
    """The cached `{SYMBOL: (pe, pfcf, fetched)}` for the current store file,
    or None when there is no usable store. Re-read when the file changes."""
    path = config.FINVIZ_SNAPSHOT_PARQUET
    try:
        st = path.stat()
        key = (str(path), st.st_mtime_ns, st.st_size)
    except OSError:
        key = (str(path), None, None)
    with _LOCK:
        if _CACHE["key"] == key:
            return _CACHE["inputs"]
        inputs = _read(path) if key[1] is not None else None
        if inputs is None and key[1] is not None:
            log.warning("FCF/NI proxy: the finviz snapshot store has no usable "
                        "rows — the proxy is N/A for every ticker.")
        _CACHE["key"] = key
        _CACHE["inputs"] = inputs
        return inputs


# ── the family ───────────────────────────────────────────────────────────

def _fmt(x) -> str:
    return f"{x:.2f}"


def _label(p) -> str:
    return f"FCF/NI Proxy (current) >= {getattr(p, f'{KEY}_min'):g}"


FCF_NI_PROXY = FilterSpec(
    key=KEY, prefix=KEY, section=SECTION, subsection=SUBSECTION, group=GROUP,
    label=f"FCF / Net Income Proxy — {NOT_PIT}",
    params=(Param("min", "Min", "float", MIN_DEFAULT, field=f"{KEY}_min",
                  min=0.0, max=100.0, step=0.1, decimals=2,
                  tooltip="Minimum P/E ÷ P/FCF (≈ FCF ÷ net income). 1 = "
                          "earnings fully backed by free cash flow."),),
    columns=(Column(KEY, HEADER, _fmt, tooltip=HEADER_TIP,
                    export_header=EXPORT_HEADER),),
    checks=(Check(KEY, "ge", _label, lo=f"{KEY}_min", missing="fail",
                  numeric=True),),
    compute_group=GROUP, needs=frozenset({NEEDS_SNAPSHOT}),
    point_in_time=False, panel_hook="_quality_proxy_row", score=HIGHER,
    notes=f"{NOT_PIT}: the latest finviz snapshot (invariant 81)",
)

SPECS = (FCF_NI_PROXY,)


def compute_group(ctx) -> None:
    """The proxy and its basis for one ticker (a late group: survivors only)."""
    if not FCF_NI_PROXY.is_live(ctx.params):
        return
    row = ctx.row
    inputs = snapshot_inputs()
    if inputs is None:
        row[KEY] = math.nan
        row[BASIS_COL] = (None, None, None, NA_NO_STORE)
        return
    rec = inputs.get(str(ctx.symbol).upper())
    if rec is None:
        row[KEY] = math.nan
        row[BASIS_COL] = (None, None, None, NA_NO_ROW)
        return
    pe, pfcf, fetched = rec
    value, why = fcf_ni_proxy(pe, pfcf)
    row[KEY] = value
    row[BASIS_COL] = (pe, pfcf, fetched, why)
