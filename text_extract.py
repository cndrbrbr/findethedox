"""Plain-text extraction for the document viewer and sentence panel.

The readers below are copied from allmydox ``extractor.py`` so that
findethedox shows exactly the text allmydox indexed.  Keep them in step
with allmydox when its extraction changes.

PDF is not handled here: the viewer renders PDF pages with pymupdf.
"""
from __future__ import annotations

import html.parser
import os
import re
import shutil
import subprocess
import tempfile
from pathlib import Path


SPREADSHEET_EXTENSIONS = (".xlsx", ".xls")

# A sentence ends after . ! ? followed by whitespace
_SENT_END_RE = re.compile(r"(?<=[.!?])\s+")
# Spreadsheets: in addition every line (table row) is a sentence of its own.
# Same rule as allmydox processor._ROW_SENT_RE (ADR-A002 there).
_ROW_SENT_RE = re.compile(r"\n\s*|(?<=[.!?])\s+")


def is_spreadsheet(filepath: str | Path) -> bool:
    """True for formats whose lines are table rows (XLSX, XLS)."""
    return Path(filepath).suffix.lower() in SPREADSHEET_EXTENSIONS


def split_sentences(text: str, rows: bool = False) -> list[str]:
    """Split text into sentences for the sentence panel.

    rows=False: whitespace is collapsed, sentences end after . ! ?
    rows=True (spreadsheets): each line is a sentence, and a cell text is
    split further after . ! ?  The cells keep their separating blanks, so
    the viewer finds the row text unchanged.
    """
    if rows:
        pieces = _ROW_SENT_RE.split(text)
    else:
        pieces = _SENT_END_RE.split(re.sub(r"\s+", " ", text))
    return [p.strip() for p in pieces if p.strip()]


def extract_text(filepath: str | Path) -> str:
    """Return the readable text of a non-PDF document.

    DOCX, DOC, XLSX, XLS and HTML/HTM have their own readers; anything else
    is read as UTF-8 text.  Pages (DOCX page breaks, spreadsheet sheets) are
    separated by a blank line, so paragraph splitting in the sentence panel
    stays correct.  Raises on unreadable files; callers show the error.
    """
    path = Path(filepath)
    ext = path.suffix.lower()
    if ext == ".docx":
        pages = _extract_docx(path)
    elif ext == ".doc":
        pages = _extract_doc(path)
    elif ext == ".xlsx":
        pages = _extract_xlsx(path)
    elif ext == ".xls":
        pages = _extract_xls(path)
    elif ext in (".html", ".htm"):
        pages = _extract_html(path)
    else:
        pages = _extract_txt(path)
    return "\n\n".join(text for _, text in pages)


# ---------------------------------------------------------------------------
# Word — DOCX
# ---------------------------------------------------------------------------

def _extract_docx(filepath: Path) -> list[tuple[int, str]]:
    from docx import Document

    doc = Document(str(filepath))
    pages: list[tuple[int, str]] = []
    current_page = 1
    current_lines: list[str] = []

    for para in doc.paragraphs:
        if para.contains_page_break:
            if current_lines:
                pages.append((current_page, "\n".join(current_lines)))
                current_lines = []
            current_page += 1
        current_lines.append(para.text)

    if current_lines:
        pages.append((current_page, "\n".join(current_lines)))

    return pages


# ---------------------------------------------------------------------------
# Word — DOC  (requires LibreOffice)
# ---------------------------------------------------------------------------

def _find_soffice() -> str | None:
    """Return path to the LibreOffice soffice executable, or None."""
    for name in ("libreoffice", "soffice"):
        path = shutil.which(name)
        if path:
            return path
    # Windows common install locations
    for root in (
        os.environ.get("PROGRAMFILES", ""),
        os.environ.get("PROGRAMFILES(X86)", ""),
        r"C:\Program Files",
        r"C:\Program Files (x86)",
    ):
        candidate = Path(root) / "LibreOffice" / "program" / "soffice.exe"
        if candidate.exists():
            return str(candidate)
    return None


def _extract_doc(filepath: Path) -> list[tuple[int, str]]:
    soffice = _find_soffice()
    if not soffice:
        raise RuntimeError(
            "LibreOffice not found. Install it to view .doc files "
            "(https://www.libreoffice.org)."
        )
    with tempfile.TemporaryDirectory() as tmpdir:
        subprocess.run(
            [soffice, "--headless", "--convert-to", "txt:Text",
             "--outdir", tmpdir, str(filepath)],
            capture_output=True, timeout=120,
        )
        txt_file = Path(tmpdir) / (filepath.stem + ".txt")
        if not txt_file.exists():
            return []
        text = txt_file.read_text(encoding="utf-8", errors="replace")
    return [(1, text)] if text.strip() else []


# ---------------------------------------------------------------------------
# Excel — XLSX
# ---------------------------------------------------------------------------

def _extract_xlsx(filepath: Path) -> list[tuple[int, str]]:
    from openpyxl import load_workbook

    wb = load_workbook(str(filepath), read_only=True, data_only=True)
    pages = []
    for page_num, sheet in enumerate(wb.worksheets, start=1):
        lines = []
        for row in sheet.iter_rows(values_only=True):
            parts = [str(cell) for cell in row if cell is not None and str(cell).strip()]
            if parts:
                lines.append("  ".join(parts))
        if lines:
            pages.append((page_num, "\n".join(lines)))
    wb.close()
    return pages


# ---------------------------------------------------------------------------
# Excel — XLS
# ---------------------------------------------------------------------------

def _extract_xls(filepath: Path) -> list[tuple[int, str]]:
    import xlrd

    wb = xlrd.open_workbook(str(filepath))
    pages = []
    for page_num, sheet in enumerate(wb.sheets(), start=1):
        lines = []
        for row_idx in range(sheet.nrows):
            parts = [
                str(sheet.cell_value(row_idx, col))
                for col in range(sheet.ncols)
                if str(sheet.cell_value(row_idx, col)).strip()
            ]
            if parts:
                lines.append("  ".join(parts))
        if lines:
            pages.append((page_num, "\n".join(lines)))
    return pages


# ---------------------------------------------------------------------------
# Plain text
# ---------------------------------------------------------------------------

def _extract_txt(filepath: Path) -> list[tuple[int, str]]:
    text = filepath.read_text(encoding="utf-8", errors="replace")
    return [(1, text)] if text.strip() else []


# ---------------------------------------------------------------------------
# HTML / HTM
# ---------------------------------------------------------------------------

class _TextExtractor(html.parser.HTMLParser):
    _SKIP_TAGS = {"script", "style", "head", "noscript", "template"}

    def __init__(self):
        super().__init__()
        self._parts: list[str] = []
        self._skip_depth = 0

    def handle_starttag(self, tag, attrs):
        if tag in self._SKIP_TAGS:
            self._skip_depth += 1

    def handle_endtag(self, tag):
        if tag in self._SKIP_TAGS and self._skip_depth:
            self._skip_depth -= 1

    def handle_data(self, data):
        if not self._skip_depth:
            self._parts.append(data)

    def get_text(self) -> str:
        raw = "".join(self._parts)
        lines = [line.strip() for line in raw.splitlines()]
        return "\n".join(line for line in lines if line)


def _extract_html(filepath: Path) -> list[tuple[int, str]]:
    raw = filepath.read_text(encoding="utf-8", errors="replace")
    parser = _TextExtractor()
    parser.feed(raw)
    text = parser.get_text()
    return [(1, text)] if text.strip() else []
