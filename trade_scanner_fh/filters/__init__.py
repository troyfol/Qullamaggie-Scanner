"""Declarative filter registry (v9.0.0). See `filters.registry`.

Qt-free. `scanner.py` builds `ScanParams`, the per-ticker compute, the funnel
and the display-only flags from it; `gui/widgets.py` builds the indicator
panel, `build_scan_params`, `RESULT_COLUMNS`, the header tooltips and the
Hide Q Columns types from it.
"""
from .spec import (  # noqa: F401
    HIGHER, LOWER, NOT_SCORABLE, BuildContext, Check, Column, ComputeContext,
    ExtraField, FilterSpec, Param,
)
from .registry import (  # noqa: F401
    ALL_SPECS, FINVIZ_SPECS, REGISTRY, STANDARD_SPECS, build_kwargs,
    build_stages, compute_family, describe, display_only_fails, family_flags,
    family_kwargs, family_stages, get, max_trailing_bars, panel_layout,
    result_columns, scanparams_fields, specs,
)
