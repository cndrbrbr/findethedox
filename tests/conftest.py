"""Shared fixtures: the sample allmydox database and per-test copies of it.

tests/fixtures/sample_allmydox.db was produced by allmydox from the four
texts in tests/fixtures/sample_docs/ (see make_sample_db.py).  Tests never
open the committed file for writing: every test works on its own copy.
"""
import shutil
import sqlite3
from pathlib import Path

import pytest

FIXTURES = Path(__file__).parent / "fixtures"
SAMPLE_DB = FIXTURES / "sample_allmydox.db"


@pytest.fixture
def sample_db(tmp_path) -> str:
    """Path to a private copy of the sample allmydox database."""
    dst = tmp_path / "allmydox.db"
    shutil.copy(SAMPLE_DB, dst)
    return str(dst)


@pytest.fixture
def sample_conn(sample_db):
    import query
    conn = query.connect(sample_db)
    yield conn
    conn.close()


def truncate_to(db_path: str, max_file_id: int):
    """Remove every document with fileID > max_file_id and all rows that
    refer to it, as if those documents had not been indexed yet."""
    conn = sqlite3.connect(db_path)
    occ = {
        "noun": ("noun_occurrences", "nounOccurrenceID"),
        "name": ("name_occurrences", "nameOccurrenceID"),
        "verb": ("verb_occurrences", "verbOccurrenceID"),
        "code": ("code_occurrences", "codeOccurrenceID"),
    }

    def gone(kind: str) -> str:
        tbl, pk = occ[kind]
        return f"(SELECT {pk} FROM {tbl} WHERE fileID > {max_file_id})"

    for t in ("noun_sentence", "noun_paragraph"):
        for side in ("occ1", "occ2"):
            for kind in ("noun", "name"):
                conn.execute(f"DELETE FROM {t} WHERE {side}_type='{kind}' "
                             f"AND {side}_id IN {gone(kind)}")
    conn.execute(f"DELETE FROM noun_verb_sentence WHERE verb_occ_id IN {gone('verb')}")
    for kind in ("noun", "name"):
        conn.execute(f"DELETE FROM noun_verb_sentence WHERE noun_occ_type='{kind}' "
                     f"AND noun_occ_id IN {gone(kind)}")
    for t in ("code_sentence", "code_paragraph"):
        conn.execute(f"DELETE FROM {t} WHERE code_occ_id IN {gone('code')}")
        for kind in ("noun", "name", "code"):
            conn.execute(f"DELETE FROM {t} WHERE occ_type='{kind}' "
                         f"AND occ_id IN {gone(kind)}")
    for tbl, _ in occ.values():
        conn.execute(f"DELETE FROM {tbl} WHERE fileID > ?", (max_file_id,))
    conn.execute("DELETE FROM documents WHERE fileID > ?", (max_file_id,))
    conn.commit()
    conn.close()
