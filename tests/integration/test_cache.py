"""cache.py: build, status, incremental update and cached search results."""
import shutil
import sqlite3
from pathlib import Path

import cache
import query
from tests.conftest import SAMPLE_DB, truncate_to


def table(cache_path, sql):
    conn = sqlite3.connect(cache_path)
    rows = sorted(conn.execute(sql).fetchall())
    conn.close()
    return rows


# update() appends delta rows instead of merging them; searches sum the
# scores per word pair, so compare the sums
COOC = ("SELECT src_word, src_kind, tgt_word, tgt_kind, round(SUM(score), 6) "
        "FROM cooccurrence GROUP BY 1, 2, 3, 4")
FREQ = "SELECT word, kind, freq FROM word_freq"


def test_status_lifecycle(sample_db, tmp_path):
    cp = cache.cache_path_for(sample_db, str(tmp_path))
    assert cache.status(cp, sample_db) == "no_cache"
    cache.build(sample_db, cp)
    assert cache.status(cp, sample_db) == "current"
    assert not cache.needs_update(cp, sample_db)


def test_build_reports_progress(sample_db, tmp_path):
    calls = []
    cache.build(sample_db, str(tmp_path / "c.cache.db"),
                progress=lambda label, cur, total: calls.append((label, cur, total)))
    assert calls[-1][0] == "Done"
    assert calls[-1][1] == calls[-1][2]


def test_incremental_update_equals_full_build(tmp_path):
    """Index two documents, build the cache, add the other two, update:
    the cache must hold the same rows as a fresh build over all four."""
    db = str(tmp_path / "allmydox.db")
    shutil.copy(SAMPLE_DB, db)
    truncate_to(db, 2)
    cp = str(tmp_path / "allmydox.cache.db")
    cache.build(db, cp)

    shutil.copy(SAMPLE_DB, db)          # documents 3 and 4 are "new"
    assert cache.status(cp, db) == "outdated"
    cache.update(db, cp)
    assert cache.status(cp, db) == "current"

    full = str(tmp_path / "full.cache.db")
    cache.build(db, full)
    assert table(cp, COOC) == table(full, COOC)
    assert table(cp, FREQ) == table(full, FREQ)


def test_update_when_current_does_nothing(sample_db, tmp_path):
    cp = str(tmp_path / "c.cache.db")
    cache.build(sample_db, cp)
    before = table(cp, COOC)
    calls = []
    cache.update(sample_db, cp, progress=lambda *a: calls.append(a))
    assert calls == [("Already up to date", 1, 1)]
    assert table(cp, COOC) == before


def test_cached_search_matches_direct_query(sample_db, tmp_path):
    """The cache is a pre-computed copy of query.cooccurrences().
    Codes and the search word itself are only in the cache."""
    cp = str(tmp_path / "c.cache.db")
    cache.build(sample_db, cp)
    cc = cache.connect(cp)
    sc = query.connect(sample_db)
    for word in ("server", "Anna", "vertrag", "prüfen"):
        direct = {(w.word, w.kind): round(w.score, 6)
                  for w in query.cooccurrences(sc, word)}
        cached = {(r["tgt_word"], r["tgt_kind"]): round(r["score"], 6)
                  for r in cache.cooccurrences([cc], word)
                  if r["tgt_kind"] != "code" and r["tgt_word"].lower() != word.lower()}
        assert cached == direct, word
    cc.close()
    sc.close()


def test_cached_global_frequencies(sample_db, tmp_path):
    cp = str(tmp_path / "c.cache.db")
    cache.build(sample_db, cp)
    cc = cache.connect(cp)
    freq = {(r["word"], r["kind"]): r["freq"] for r in cache.global_frequencies([cc])}
    assert freq[("server", "noun")] == 5
    assert freq[("ERR-0042", "code")] == 2
    assert cache.has_codes([cc])
    cc.close()


def test_two_databases_are_merged(tmp_path):
    caches = []
    for name in ("a", "b"):
        db = str(tmp_path / f"{name}.db")
        shutil.copy(SAMPLE_DB, db)
        cp = cache.cache_path_for(db, str(tmp_path))
        cache.build(db, cp)
        caches.append(cache.connect(cp))
    one = {(r["word"], r["kind"]): r["freq"] for r in cache.global_frequencies(caches[:1])}
    two = {(r["word"], r["kind"]): r["freq"] for r in cache.global_frequencies(caches)}
    assert two[("server", "noun")] == 2 * one[("server", "noun")]
    for c in caches:
        c.close()


def test_pair_cooccurrences_leave_out_search_words(sample_db, tmp_path):
    cp = str(tmp_path / "c.cache.db")
    cache.build(sample_db, cp)
    cc = cache.connect(cp)
    rows = cache.pair_cooccurrences([cc], "server", "fehler")
    words = {r["tgt_word"].lower() for r in rows}
    assert "server" not in words and "fehler" not in words
    assert "projekt" in words
    cc.close()


def test_rebuild_keeps_docs_folder_and_drive(sample_db, tmp_path):
    cp = str(tmp_path / "c.cache.db")
    cache.build(sample_db, cp)
    cache.set_docs_folder(cp, r"D:\dokumente")
    cache.set_docs_drive(cp, "S:")
    cache.build(sample_db, cp)
    assert cache.get_docs_folder(cp, sample_db) == r"D:\dokumente"
    assert cache.get_docs_drive(cp) == "S:"
    cache.set_docs_drive(cp, "")
    assert cache.get_docs_drive(cp) == ""


def test_find_databases_skips_caches_and_foreign_dbs(tmp_path):
    shutil.copy(SAMPLE_DB, tmp_path / "projekte.db")
    sqlite3.connect(tmp_path / "fremd.db").execute("CREATE TABLE x (a)").connection.close()
    cache.build(str(tmp_path / "projekte.db"), str(tmp_path / "projekte.cache.db"))
    (tmp_path / "kaputt.db").write_bytes(b"not a database")
    found = [Path(p).name for p in cache.find_databases(str(tmp_path))]
    assert found == ["projekte.db"]


def test_db_has_codes(sample_db, tmp_path):
    assert cache.db_has_codes(sample_db)
    assert not cache.db_has_codes(str(tmp_path / "missing.db"))


def test_cache_paths(tmp_path):
    assert cache.cache_path_for("/x/projekte.db", "/data") == str(Path("/data/projekte.cache.db"))
    assert cache.cache_path_for("/x/projekte.db") == str(Path("/x/projekte.cache.db"))
    assert cache.is_cache_file("a/projekte.cache.db")
    assert not cache.is_cache_file("a/projekte.db")
