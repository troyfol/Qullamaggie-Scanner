"""9.3.0: a spec's `window.lookback_days` in the window. The window has no
N-day box, so applying the spec ticks the Custom range with the same dates
(start = the lookback's first day) and the scan returns the same rows as the
command line's "ND" window."""
from __future__ import annotations

import pandas as pd

from trade_scanner_fh import periods, runspec as R
from trade_scanner_fh.gui import run_spec_actions as RSA
from .test_v9_runspec import _gui_scan, store, window  # noqa: F401  (fixtures)

SPEC = {"spec_version": 1, "base": {"preset": "gain 1m3m"},
        "window": {"timeframes": [], "lookback_days": 45, "end": "2026-11-06"}}


def test_a_lookback_becomes_the_custom_range_of_the_same_dates(window, store):
    res = RSA.apply_spec(window, SPEC, name="lb")
    assert res is not None
    assert window.chk_custom_range.isChecked()
    assert not any(c.isChecked() for c in window.tf_checks.values())
    labeled, _seq = window._scan_timeframes()
    ((_lbl, s, e),) = labeled
    assert (s, e) == (periods.window_start(e, 45), res.settings.end)
    # Same rows as the command line's 45D window.
    cli = R.run_spec(SPEC)
    gui = _gui_scan(window)
    a = gui.period_results[gui.period_order[0]].reset_index(drop=True)
    b = cli.frames[cli.period_order[0]].reset_index(drop=True)
    assert cli.period_order == ["45D"]
    pd.testing.assert_frame_equal(a, b, check_exact=True)
