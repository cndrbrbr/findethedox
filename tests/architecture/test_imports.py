"""ADR-001: findethedox reads allmydox databases but never imports the
indexer or the exporters (spaCy, COM automation, allmydox modules)."""
import ast
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
FORBIDDEN = {"spacy", "win32com", "pythoncom", "processor", "extractor", "db"}
SOURCES = sorted(p for p in ROOT.glob("*.py"))


def imported_modules(path: Path) -> set[str]:
    tree = ast.parse(path.read_text(encoding="utf-8"))
    mods = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            mods |= {a.name.split(".")[0] for a in node.names}
        elif isinstance(node, ast.ImportFrom) and node.module and node.level == 0:
            mods.add(node.module.split(".")[0])
    return mods


@pytest.mark.parametrize("path", SOURCES, ids=lambda p: p.name)
def test_no_indexer_or_exporter_imports(path):
    assert not imported_modules(path) & FORBIDDEN


def test_core_modules_do_not_need_qt():
    for name in ("query.py", "cache.py", "config.py"):
        assert not any(m.startswith("PyQt") for m in imported_modules(ROOT / name)), name
