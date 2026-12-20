"""Tests for text_extract and the non-PDF paths of doc_viewer.

Regression for: DOC, XLS(X) and HTML files were read as raw UTF-8 bytes and
showed as garbage in the viewer and sentence panel.

Run:  python3 -m pytest tests
"""
from __future__ import annotations

import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from text_extract import extract_text  # noqa: E402


def test_txt(tmp_path):
    f = tmp_path / "a.txt"
    f.write_text("Der Motor läuft. Die Pumpe steht.", encoding="utf-8")
    assert extract_text(f) == "Der Motor läuft. Die Pumpe steht."


def test_unknown_extension_read_as_text(tmp_path):
    f = tmp_path / "notes.md"
    f.write_text("# Titel\nMotor", encoding="utf-8")
    assert "Motor" in extract_text(f)


def test_html_strips_tags_script_and_style(tmp_path):
    f = tmp_path / "a.html"
    f.write_text(
        "<html><head><title>T</title><style>p{color:red}</style></head>"
        "<body><script>var x = 1;</script><p>Der <b>Motor</b> läuft.</p></body></html>",
        encoding="utf-8",
    )
    text = extract_text(f)
    assert "Der Motor läuft." in text
    assert "<" not in text and "color" not in text and "var x" not in text


def test_htm_extension(tmp_path):
    f = tmp_path / "a.HTM"
    f.write_text("<p>Pumpe</p>", encoding="utf-8")
    assert extract_text(f) == "Pumpe"


def test_docx_paragraphs(tmp_path):
    docx = pytest.importorskip("docx")
    d = docx.Document()
    d.add_paragraph("Erster Absatz mit Motor.")
    d.add_paragraph("Zweiter Absatz.")
    f = tmp_path / "a.docx"
    d.save(f)
    text = extract_text(f)
    assert "Erster Absatz mit Motor." in text
    assert "Zweiter Absatz." in text


def test_xlsx_cells_and_sheets(tmp_path):
    openpyxl = pytest.importorskip("openpyxl")
    wb = openpyxl.Workbook()
    ws = wb.active
    ws.append(["Motor", "M393", None])
    ws2 = wb.create_sheet("Zwei")
    ws2.append(["Pumpe"])
    f = tmp_path / "a.xlsx"
    wb.save(f)
    text = extract_text(f)
    assert "Motor  M393" in text
    # sheets are separated by a blank line (paragraph boundary)
    assert "\n\nPumpe" in text
    assert "PK" not in text  # not the raw zip bytes


def test_xls_cells(tmp_path):
    xlwt = pytest.importorskip("xlwt")  # only needed to write the fixture
    wb = xlwt.Workbook()
    ws = wb.add_sheet("Eins")
    ws.write(0, 0, "Motor")
    ws.write(0, 1, "Pumpe")
    f = tmp_path / "a.xls"
    wb.save(str(f))
    assert extract_text(f) == "Motor  Pumpe"


def test_doc_without_libreoffice_raises(tmp_path, monkeypatch):
    import text_extract
    monkeypatch.setattr(text_extract, "_find_soffice", lambda: None)
    f = tmp_path / "a.doc"
    f.write_bytes(b"\xd0\xcf\x11\xe0binary")
    with pytest.raises(RuntimeError, match="LibreOffice"):
        extract_text(f)


def test_sentence_panel_uses_extracted_text(tmp_path):
    pytest.importorskip("PyQt6.QtWidgets")
    from doc_viewer import contexts_containing, sentences_containing

    f = tmp_path / "a.html"
    # Paragraphs on separate lines, as in typical HTML.  (Like allmydox, the
    # reader adds no break between block tags on the same line.)
    f.write_text("<p>Der Motor läuft heiß. Nichts sonst.</p>\n\n"
                 "<p>Motor und Pumpe sind neu.</p>", encoding="utf-8")
    sents = sentences_containing(str(f), "motor")
    assert ("Der Motor läuft heiß.", 0) in sents
    assert all("<" not in s for s, _ in sents)
    ctx = contexts_containing(str(f), ["motor", "pumpe"])
    assert ("Motor und Pumpe sind neu.", 0, "sentence") in ctx


def test_sentence_panel_splits_xlsx_by_row(tmp_path):
    """F1 regression: an Excel sheet showed as one sentence."""
    pytest.importorskip("PyQt6.QtWidgets")
    openpyxl = pytest.importorskip("openpyxl")
    from doc_viewer import contexts_containing, sentences_containing

    wb = openpyxl.Workbook()
    for row in (("Motor", "Typ A", 450), ("Pumpe", "Typ B", 120), ("Motor", "Pumpe", "neu")):
        wb.active.append(row)
    f = tmp_path / "a.xlsx"
    wb.save(f)
    assert sentences_containing(str(f), "motor") == [
        ("Motor  Typ A  450", 0), ("Motor  Pumpe  neu", 0)]
    ctx = contexts_containing(str(f), ["motor", "pumpe"])
    assert ("Motor  Pumpe  neu", 0, "sentence") in ctx
    # the sheet is the paragraph: rows with either word, joined
    assert ("Motor  Typ A  450 … Pumpe  Typ B  120 … Motor  Pumpe  neu", 0, "paragraph") in ctx
