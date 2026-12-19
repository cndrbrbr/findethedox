# Test strategy (findethedox)

| Item | Rule |
|---|---|
| Framework | pytest (Q5), `pytest.ini`, run with `python -m pytest` from the repository root |
| CI | GitHub Actions, `ubuntu-latest` + `windows-latest`, Python 3.12, `QT_QPA_PLATFORM=offscreen` |
| Test data | `tests/fixtures/sample_allmydox.db`, produced by allmydox from `tests/fixtures/sample_docs/`; every test works on its own copy in `tmp_path`; never production data |
| GUI | widgets are not tested; pure functions in `app.py` are tested when PyQt6 can be loaded, otherwise *skipped* |
| Independence | findethedox tests need neither allmydox nor spaCy (ADR-001) |

## Test levels

| Level | Folder | Content |
|---|---|---|
| Unit | `tests/unit/` | `query.py` searches on the sample DB, drive mapping, `config.py`, `app.search_words` |
| Integration | `tests/integration/` | `cache.py`: build, status, incremental update, merged caches, meta values |
| Architecture | `tests/architecture/` | ADR-001 import rules |

## Sample database

The texts mention *Anna Schmidt* and *Peter Wagner*, servers, projects, a
contract and the codes *ERR-0042, M393, 0600997, 2024-08-23*. Expected values
in the tests follow from these texts; see allmydox `doxs/testing/` for how the
file is rebuilt.
