# T0 – Test foundation: pytest, sample database, CI (findethedox)

**Status:** Approved for implementation by the developer on 2026-12-19 (PR #7, comment on b2d9b57); implemented on the same branch.
Belongs to: I1 change 6 ([I1-cache-cli.md](I1-cache-cli.md)), done first as its own step so that
I1–I3 start from a green regression suite (plan, section 3: "existing search
results on a fixture DB unchanged after I2/I3").
Companion proposal in allmydox, which produces the same sample database.
Decision basis: Q5 pytest + GitHub Actions (accepted 2026-12-19), ADR-001, ADR-005. Addresses T7 (arc42 chapter 11).

## A. Goal and acceptance criteria

| AC | Criterion |
|---|---|
| AC-T1 | `python -m pytest` runs all automated tests from the repository root without production data, network or a display. |
| AC-T2 | The tests read `tests/fixtures/sample_allmydox.db`, a real allmydox output for four sample texts (allmydox checks that it stays reproducible). |
| AC-T3 | The search results shown by findethedox (start cloud, one-word search, document list, two-word search, codes) are pinned on that database. |
| AC-T4 | Cache build, status and incremental update are tested; an incremental update gives the same scores as a full build. |
| AC-T5 | An architecture test enforces ADR-001 (no import of spaCy, COM or allmydox modules). |
| AC-T6 | GitHub Actions runs the suite on Linux and Windows for every pull request and push to `main`. |

## B. Starting point

No automated tests (T7). The I1 proposal planned a fixture "created in the
test with allmydox' schema, few rows".

## C. Target

```mermaid
flowchart LR
    S[tests/fixtures/sample_docs/*.txt] -->|allmydox main.py process| DB[(tests/fixtures/<br/>sample_allmydox.db)]
    DB -->|copied per test into tmp_path| Q[query.py tests]
    DB --> C[cache.py tests<br/>build / status / update]
    C --> R[cached results = direct query results]
```

## D. Architecture decisions

* No new ADR. ADR-001 is checked by `tests/architecture/test_imports.py`.
* **Deviation from the approved I1 text:** a committed database produced by
  allmydox from committed texts instead of rows written by the test. Reason:
  real allmydox output (lemmas, pair tables, codes) catches schema or content
  drift between the two applications; hand-written rows would only repeat
  findethedox's own assumptions. The generator `tests/fixtures/make_sample_db.py`
  and the allmydox regression test keep the file reproducible (byte-identical
  rebuild verified).

## E. Implementation plan (files)

| File | Change |
|---|---|
| `pytest.ini`, `requirements-dev.txt` | pytest configuration, `-r requirements.txt` + `pytest>=8.0` |
| `.gitignore` | keep `*.db` ignored, except `tests/fixtures/*.db` |
| `tests/conftest.py` | sample DB copy per test, helper that removes documents above a fileID (for update tests) |
| `tests/fixtures/` | `sample_docs/*.txt`, `sample_allmydox.db` (~170 KB), `make_sample_db.py` |
| `tests/unit/test_query.py`, `test_config.py`, `test_search_words.py` | search functions, drive mapping, settings, search-word splitting (needs PyQt6, otherwise skipped) |
| `tests/integration/test_cache.py` | cache lifecycle, update = build, cached = direct, several DBs, docs folder / drive kept on rebuild, `find_databases` |
| `tests/architecture/test_imports.py` | ADR-001 imports; `query`, `cache`, `config` free of Qt |
| `.github/workflows/tests.yml` | Linux (with Qt system libraries, `QT_QPA_PLATFORM=offscreen`) + Windows, Python 3.12 |

No change to application code.

## F. Test concept

See [../../testing/test-strategy.md](../../testing/test-strategy.md),
[test-cases.md](../../testing/test-cases.md),
[traceability.md](../../testing/traceability.md).
Prototype run in a Linux container (Python 3.13, PyQt6 6.12): 48 tests,
48 passed, 0 failed, 0 skipped, under 2 s. Windows not yet run (CI will).

## G. Risks and documentation

* When allmydox changes its analysis, the sample DB is rebuilt there and copied
  here; expected values in `test_query.py` may then need a reviewed update.
* Findings made while writing the tests (documented, not changed):
  1. `cache.update()` appends delta rows to `cooccurrence` instead of adding to
     existing rows; searches sum per word pair, so results are right, but the
     table grows with every update.
  2. The cache keeps a word's pairs with itself (e.g. *server–server*), the
     direct query drops them; the cached cloud can therefore show the search word.
* Manuals: "Running the tests" goes into the administrator manual once
  `doxs/manuals/` exists (I1); README gets the test command.

## H. Approval status

```text
STATUS: IMPLEMENTED – AWAITING FINAL REVIEW
Architecture analysis: Completed
arc42 documentation: Prepared (chapter 11 T7, doxs/testing/)
ADR compliance: Checked (ADR-001 enforced by test; deviation from I1 change 6 named in D)
Implementation proposal: Completed
Test concept: Prepared
Implementation authorized: YES (PR #7, 2026-12-19)
```
