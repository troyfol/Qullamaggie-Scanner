"""The colour-rule engine moved to `trade_scanner_fh/coloring.py` in 9.3.0,
so the command line (whose exe leaves the `gui` package out) can apply colour
rules from a run spec too. This name stays an alias of that module: both
import paths give the SAME module object (one set of rules, one place to
patch), so existing imports keep working."""
import sys

from .. import coloring as _engine

sys.modules[__name__] = _engine
