import os

import pytest

os.environ.setdefault("QT_QPA_PLATFORM", "offscreen")
app = pytest.importorskip("app", reason="PyQt6 cannot be loaded", exc_type=ImportError)

pytestmark = pytest.mark.gui


@pytest.mark.parametrize("text, expected", [
    ("server", ["server"]),
    ("  server   fehler ", ["server", "fehler"]),
    ("Server server", ["Server"]),
    ("", []),
])
def test_search_words(text, expected):
    assert app.search_words(text) == expected
