# F1 / F2 – Excel sentences in the sentence panel; cache update without growth

**Status:** Approved by the developer (2026-12-19, project thread) – implemented in v2.14.
Counterpart for F1: allmydox ADR-A002 / plan `F1-spreadsheet-row-sentences.md` (*Proposed*).
Relevant accepted ADRs: ADR-001 (no tool code imported), ADR-005 (cache consistency; F2 does not change status/rebuild logic).

Base: the viewer code (`text_extract.py`, sentence panel) is on `main`
(v2.13), the documentation on this branch stack (#4 → #5). The
implementation needs both: after approval `main` is merged into this branch
first.

## F1 – Sentence panel shows a whole Excel sheet as one sentence

**As-is.** `doc_viewer.sentences_containing()` collapses all whitespace of
the extracted text, then splits after `.` `!` `?`. `text_extract` gives one
line per row, cells joined by two blanks, sheets separated by a blank line.
Cells have no punctuation → the whole workbook (or at least the sheet) is
one "sentence". `contexts_containing()` (two-word search) does the same per
paragraph (sheet).

**Target.** Same rule as allmydox ADR-A002:

| Format | Sentence | Paragraph |
|---|---|---|
| XLSX, XLS | one row; inside a row also after `.` `!` `?` + whitespace | sheet (unchanged) |
| all others | unchanged (whitespace collapsed, split after `.` `!` `?`) | unchanged |

Row texts keep their cell separators, so double-click still finds the row
in the viewer.

| # | Change | Files |
|---|---|---|
| 1 | `is_spreadsheet(path)`, `split_sentences(text, rows)` (Qt-free) | `text_extract.py` |
| 2 | `sentences_containing()` / `contexts_containing()` use `split_sentences(…, is_spreadsheet(path))` for non-PDF files; PDF path unchanged | `doc_viewer.py` |

Works without the allmydox change as well (viewer only); with it, the
"in sentence" counts of the two-word search agree with the panel.

## F2 – `cache.update()` makes the cache grow

**As-is (verified).** `build()` creates `cooccurrence` with one row per
`(src_word, src_kind, tgt_word, tgt_kind)` but no unique key. `update()`
inserts the delta with a plain `INSERT`, so every pair that a new document
contains again gets another row. Searches use `SUM(score) … GROUP BY`, so
results are correct, but the table and its index grow with every update and
searches slow down. (`word_freq` already has a unique index and an upsert.)

**Target.**

| # | Change | Files |
|---|---|---|
| 1 | `build()`: `CREATE UNIQUE INDEX idx_cooc_uk ON cooccurrence(src_word, src_kind, tgt_word, tgt_kind)` | `cache.py` |
| 2 | `update()`: `INSERT … ON CONFLICT(…) DO UPDATE SET score = score + excluded.score` (same pattern as `word_freq`) | `cache.py` |
| 3 | `_ensure_cooc_key(conn)` at the start of a real update: a cache without `idx_cooc_uk` (≤ v2.13) is consolidated once (`SUM` per pair into a new table, swap, recreate `idx_cooc` and `idx_cooc_uk`). No rebuild needed, results unchanged | `cache.py` |
| 4 | CHANGES.md / version v2.14; README note: old caches shrink on their next update | docs |

Cost: the unique index adds roughly the size of the key columns to the
cache file once; it replaces the unbounded growth.

## Acceptance criteria

| AC | Criterion |
|---|---|
| AC-E1 | XLSX/XLS: sentence panel lists each matching row as its own sentence. |
| AC-E2 | XLSX/XLS two-word search: row with both words = `sentence`, words in different rows of a sheet = `paragraph`. |
| AC-E3 | Other formats: panel output unchanged (existing tests green). |
| AC-U1 | After build + several updates `cooccurrence` has exactly as many rows as a fresh build, no repeated pair, same scores. |
| AC-U2 | An old cache with repeated pairs is consolidated by the next update; search results are unchanged and `idx_cooc` is used. |
| AC-U3 | Existing cache tests (TC-C1…C5) stay green. |

## Test concept

| ID | Type | Test | AC |
|---|---|---|---|
| TC-E1 | Unit | `unit/test_sentences.py`: rows, cell with full stop, ordinary text unchanged, empty rows, `is_spreadsheet` | E1, E3 |
| TC-E2 | Integration (Qt) | `test_text_extract.py::test_sentence_panel_splits_xlsx_by_row`: XLSX via openpyxl → panel sentences and two-word contexts | E1, E2 |
| TC-U1 | Integration | `test_update_adds_to_existing_pairs` (build over 1 doc, update after 2, 3, 4 = full build, row count equal); `test_build_has_one_row_per_pair` | U1 |
| TC-U2 | Integration | `test_old_cache_with_repeated_pairs_is_consolidated` (index dropped, pairs split over two rows → update → equal to full build; query plan uses `idx_cooc`) | U2 |
| TC-U3 | Regression | `test_cached_search_unchanged_by_stepwise_updates`; existing TC-C1…C5 | U3 |

The new F2 regression tests fail on the current code (verified: 3 of the
cache tests and the XLSX panel test fail without the change) and pass with
the prepared implementation (71 passed, 1 skipped – `xlwt` not installed).

## Risks

* Consolidating a very large old cache takes one pass over `cooccurrence` (seconds to a minute); it happens once, inside the normal update progress.
* Floating-point sums of scores can differ in the last digits between update and build (already the case today; tests compare rounded to 6 places).
