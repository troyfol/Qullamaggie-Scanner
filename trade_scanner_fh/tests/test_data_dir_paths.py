"""Invariant 63 (v9.0.0): every scanner_data path is either a registered
`config.DATA_DIR_PATHS` constant (which the fixtures redirect) or resolved at
call time. Nothing else may bake `DATA_DIR` at import.
"""
from __future__ import annotations

import ast
import json
import subprocess
import sys
from pathlib import Path

import pytest

_PKG = Path(__file__).resolve().parent.parent
_PROJECT_ROOT = _PKG.parent
if str(_PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(_PROJECT_ROOT))

from trade_scanner_fh import config  # noqa: E402

_DIR_NAMES = {"DATA_DIR", "PARQUET_DIR", "LOG_DIR", "RAW_EARNINGS_DIR", "APP_ROOT"}


def test_registry_lists_every_import_time_data_dir_path():
    """Import config in a CLEAN process (no fixture has patched anything) and
    collect every module-level Path under DATA_DIR: the set must equal the
    registry, and each value must be DATA_DIR / its registered path."""
    code = (
        "import json, sys; sys.path.insert(0, sys.argv[1]);"
        "from pathlib import Path;"
        "from trade_scanner_fh import config as c;"
        "root = Path(c.DATA_DIR);"
        "out = {k: str(Path(v).relative_to(root)).replace(chr(92), '/') "
        "for k, v in vars(c).items() if isinstance(v, Path) and k.isupper() "
        "and k != 'DATA_DIR' and Path(v).is_relative_to(root)};"
        "print(json.dumps(out))"
    )
    res = subprocess.run([sys.executable, "-I", "-c", code, str(_PROJECT_ROOT)],
                         capture_output=True, text=True, check=True)
    found = json.loads(res.stdout.strip().splitlines()[-1])
    assert found == dict(config.DATA_DIR_PATHS), (
        "a DATA_DIR-derived constant is missing from config.DATA_DIR_PATHS "
        "(or the registry names one that no longer exists)"
    )


def _import_time_assignments(tree):
    """Module- and class-level assignments (not function bodies)."""
    for node in tree.body:
        if isinstance(node, (ast.Assign, ast.AnnAssign)):
            yield node
        elif isinstance(node, ast.ClassDef):
            yield from _import_time_assignments(node)


def test_no_module_or_class_constant_bakes_data_dir_outside_config():
    offenders = []
    for path in sorted(_PKG.rglob("*.py")):
        rel = path.relative_to(_PKG).as_posix()
        if rel == "config.py" or rel.startswith("tests/"):
            continue
        tree = ast.parse(path.read_text(encoding="utf-8-sig"))
        for node in _import_time_assignments(tree):
            value = node.value
            if value is None:
                continue
            names = {n.attr for n in ast.walk(value) if isinstance(n, ast.Attribute)} | \
                    {n.id for n in ast.walk(value) if isinstance(n, ast.Name)}
            if names & _DIR_NAMES:
                offenders.append(f"{rel}:{node.lineno}")
    assert not offenders, (
        "import-time path baked from DATA_DIR (use config.data_path / a "
        f"DataDirPath / a call-time helper): {offenders}"
    )


def test_fixture_redirects_every_registered_path(tmp_path, monkeypatch):
    from tests.conftest import _redirect_data_dir_derived_paths
    _redirect_data_dir_derived_paths(config, tmp_path, monkeypatch)
    for name, rel in config.DATA_DIR_PATHS.items():
        assert getattr(config, name) == tmp_path / rel, name


def test_window_paths_follow_data_dir_at_call_time(tmp_path, monkeypatch):
    from trade_scanner_fh.gui import main_window as mw
    monkeypatch.setattr(config, "DATA_DIR", tmp_path)
    W = mw.MainWindow
    assert W._GREYLIST_FILE == tmp_path / "greylist.txt"
    assert W._BLACKLIST_FILE == tmp_path / "blacklist.txt"
    assert W._ZACKS_BLACKLIST_FILE == tmp_path / "zacks_blacklist.txt"
    monkeypatch.setattr(config, "FINVIZ_BLACKLIST_FILE", tmp_path / "fv.txt")
    assert W._FINVIZ_BLACKLIST_FILE == tmp_path / "fv.txt"
    assert mw._presets_dir() == tmp_path / "presets"
    monkeypatch.setattr(mw, "PRESETS_DIR", tmp_path / "elsewhere")
    assert mw._presets_dir() == tmp_path / "elsewhere"


def test_instance_assignment_still_shadows_a_window_path(_qapp, tmp_path):
    from trade_scanner_fh.gui.main_window import MainWindow
    w = MainWindow.__new__(MainWindow)
    w._GREYLIST_FILE = tmp_path / "mine.txt"
    assert w._GREYLIST_FILE == tmp_path / "mine.txt"
    assert MainWindow._GREYLIST_FILE != tmp_path / "mine.txt"


def test_autouse_fixture_keeps_session_logs_out_of_the_store():
    """The suite used to write ~24 session logs per run into the package's
    dev scanner_data/logs/: the autouse fixture redirected everything a
    MainWindow touches except config.LOG_DIR."""
    real = Path(config.APP_ROOT) / "scanner_data"
    assert not Path(config.LOG_DIR).resolve().is_relative_to(real.resolve())


@pytest.mark.parametrize("name", sorted(config.DATA_DIR_PATHS))
def test_data_path_helper_matches_each_registered_path(name, tmp_path, monkeypatch):
    monkeypatch.setattr(config, "DATA_DIR", tmp_path)
    assert config.data_path(config.DATA_DIR_PATHS[name]) == tmp_path / config.DATA_DIR_PATHS[name]
