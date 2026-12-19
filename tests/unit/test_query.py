"""query.py against the sample DB: what the search panels show.

Expected values follow from the texts in tests/fixtures/sample_docs/.
"""
import pytest

import query


def scores(rows):
    return {(w.word, w.kind): w.score for w in rows}


def files(occs):
    return [o.filename for o in occs]


# --- global frequencies (start screen) -------------------------------------

def test_global_frequencies_counts_occurrences(sample_conn):
    s = scores(query.global_frequencies(sample_conn))
    assert s[("server", "noun")] == 5      # 2x alpha, 2x wartung, 1x notizen
    assert s[("projekt", "noun")] == 4
    assert s[("Peter", "name")] == 3
    assert ("leiten", "verb") in s


# --- co-occurrence search (word cloud after a search) ----------------------

def test_cooccurrences_of_server(sample_conn):
    s = scores(query.cooccurrences(sample_conn, "server"))
    top = max(s, key=s.get)
    assert top == ("projekt", "noun")
    assert s[("fehler", "noun")] > s[("schulung", "noun")]
    assert ("Peter", "name") in s
    assert ("melden", "verb") in s


def test_cooccurrences_exclude_search_word(sample_conn):
    s = scores(query.cooccurrences(sample_conn, "server"))
    assert all(w.lower() != "server" for w, _ in s)


def test_cooccurrences_case_insensitive(sample_conn):
    assert scores(query.cooccurrences(sample_conn, "SERVER")) == \
        scores(query.cooccurrences(sample_conn, "server"))


def test_cooccurrences_of_verb(sample_conn):
    s = scores(query.cooccurrences(sample_conn, "unterschreiben"))
    assert ("vertrag", "noun") in s
    assert ("Anna", "name") in s


def test_cooccurrences_unknown_word(sample_conn):
    assert query.cooccurrences(sample_conn, "gibtesnicht") == []


# --- documents of one word (right-click panel) -----------------------------

def test_document_occurrences_noun(sample_conn):
    occs = query.document_occurrences(sample_conn, "Server")
    assert files(occs) == ["notizen.txt", "projekt_alpha.txt", "wartung_server.txt"]
    assert all(o.pagenumber == 1 for o in occs)


def test_document_occurrences_code(sample_conn):
    assert files(query.document_occurrences(sample_conn, "err-0042")) == \
        ["projekt_alpha.txt", "wartung_server.txt"]
    assert files(query.document_occurrences(sample_conn, "0600997")) == ["vertrag_kunde.txt"]


def test_document_occurrences_unknown(sample_conn):
    assert query.document_occurrences(sample_conn, "gibtesnicht") == []


# --- two-word search -------------------------------------------------------

@pytest.mark.parametrize("w1, w2, expected", [
    ("Anna", "Berlin",
     [("projekt_alpha.txt", 1, 0), ("vertrag_kunde.txt", 1, 0)]),
    ("server", "fehler",
     [("projekt_alpha.txt", 1, 1), ("wartung_server.txt", 1, 1)]),
    ("server", "ERR-0042", [("projekt_alpha.txt", 1, 1)]),          # code pair
    ("Peter", "dokumentieren", [("wartung_server.txt", 1, 0)]),   # verb pair
])
def test_pair_occurrences(sample_conn, w1, w2, expected):
    got = [(o.filename, o.sentence_hits, o.paragraph_hits)
           for o in query.pair_occurrences(sample_conn, w1, w2)]
    assert got == expected


def test_pair_occurrences_is_symmetric(sample_conn):
    a = query.pair_occurrences(sample_conn, "server", "fehler")
    b = query.pair_occurrences(sample_conn, "fehler", "server")
    assert files(a) == files(b)


def test_pair_occurrences_no_common_document(sample_conn):
    assert query.pair_occurrences(sample_conn, "Hamburg", "Rechenzentrum") == []


# --- database capabilities and paths ---------------------------------------

def test_has_codes(sample_conn):
    assert query.has_codes(sample_conn)


def test_ensure_indexes_is_idempotent(sample_conn):
    query.ensure_indexes(sample_conn)
    query.ensure_indexes(sample_conn)


def test_share_root(sample_db):
    assert query.share_root(sample_db) == r"\\fileserver\projekte"


@pytest.mark.parametrize("stored, drive, expected", [
    (r"\\fileserver\projekte\sample_docs", "S:", r"S:\sample_docs"),
    (r"C:\daten\docs", "S:", r"S:\daten\docs"),
    ("/home/user/docs", "S:", "/home/user/docs"),    # no drive: unchanged
])
def test_map_to_drive(stored, drive, expected):
    assert query.map_to_drive(stored, drive) == expected
