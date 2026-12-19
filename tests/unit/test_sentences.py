"""F1: sentence splitting for the sentence panel (Qt-free part).

Regression: a whole Excel sheet appeared as one "sentence", because cells
have no punctuation and line breaks were collapsed to blanks."""
import pytest

from text_extract import is_spreadsheet, split_sentences


SHEET = "Artikel  Menge  Preis\nServer Wartung  2  450\nKunde Müller  Vertrag  2024-08-23"


def test_spreadsheet_row_is_a_sentence():
    assert split_sentences(SHEET, rows=True) == [
        "Artikel  Menge  Preis", "Server Wartung  2  450", "Kunde Müller  Vertrag  2024-08-23"]


def test_spreadsheet_cell_with_full_stop_is_split():
    text = "Notiz  Bitte prüfen. Danach freigeben\nEnde"
    assert split_sentences(text, rows=True) == ["Notiz  Bitte prüfen.", "Danach freigeben", "Ende"]


def test_text_lines_are_joined_as_before():
    """Ordinary text: a line break inside a sentence does not end it."""
    text = "Der Motor\nläuft heiß.  Die Pumpe\n\nsteht."
    assert split_sentences(text) == ["Der Motor läuft heiß.", "Die Pumpe steht."]


def test_empty_rows_are_dropped():
    assert split_sentences("a\n\n  \nb", rows=True) == ["a", "b"]


@pytest.mark.parametrize("name, expected", [
    ("a.xlsx", True), ("A.XLS", True), ("a.csv", False), ("a.docx", False), ("a.txt", False),
])
def test_is_spreadsheet(name, expected):
    assert is_spreadsheet(name) is expected
