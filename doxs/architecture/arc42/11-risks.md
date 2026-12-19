# 11. Risks and Technical Debt

All items were verified in the code on 2026-12-19 unless marked as assumption.

## 11.1 Technical debt (as-is)

| ID | Finding | Where | Impact | Addressed by |
|---|---|---|---|---|
| T1 | **Stale cache after re-index.** allmydox re-indexes a changed file with `delete_document()` + insert → new, higher `fileID`. findethedox `cache.update()` only adds rows for `fileID > watermark`; scores of the deleted version are never removed. `cache.status()` compares only `MAX(fileID)`. | allmydox `main.py`/`db.py`; findethedox `cache.py` | Inflated co-occurrence scores and frequencies; words of old versions remain visible in clouds. Document list is correct (read from source DB). | ADR-005 |
| T2 | **Deleted files are never removed** from `allmydox.db`. | allmydox | Ghost entries in document list; viewer fails to open. | ADR-005 (`--prune`) |
| T3 | **Duplicate exports.** exportPowerpointSlides writes to `<timestamp>_<name>` per run; manageSparxRepos creates `<Model>_2, _3…` for `names.txt` when the JS creates no new folder. Re-runs → same content indexed again under new paths. | `process_powerpoint()`, `_unique_model_folder()` | Doubled hits and scores. | ADR-003 |
| T4 | **Slide / element references lost.** `Alle_Folientexte.txt` is page 1 for the whole deck; `names.txt` is one CSV text. A hit cannot point to slide *n* or to an EA element / diagram. | exporters, allmydox txt extraction | Viewer opens the text file, not the slide image. | Increment 5 (plan) |
| T5 | No CLI for: Sparx batch + `names.txt`, PowerPoint export, findethedox cache build. allmydox CLI lacks the parallel passes and machine-readable progress. | all | Automation impossible without GUI. | ADR-002 |
| T6 | Two copies of the PowerPoint exporter (`exporter`, `exporterpy3.13.5.py`) that differ. | exportPowerpointSlides | Unclear which is current. | Increment 1 |
| T7 | No automated tests in findethedox, manageSparxRepos, exportPowerpointSlides; allmydox has `_test_real.py`, `_test_parallel.py` (not in CI). | all | Regressions undetected. | test concept in plan; T0 proposal for findethedox + allmydox (`plan/T0-test-foundation.md`) |
| T8 | allmydox CLI default model `en_core_web_sm` vs. setup installs `de_core_news_sm`. | allmydox README/`main.py` | Wrong language model when called from a script without `--model`. | orchestrator always passes `--model` |
| T9 | XMI files and PNGs are not indexed. | allmydox extension list | Model structure / diagram text invisible. | Increment 5 (optional) |
| T10 | **Sentence panel: Excel sheet = one sentence.** Cells have no punctuation; whitespace incl. line breaks is collapsed before splitting. | `doc_viewer.sentences_containing/contexts_containing` | Panel useless for spreadsheets. | Fixed in v2.14 (F1, `plan/F1-F2-…`), allmydox ADR-A002 |
| T11 | **Cache grows on every update.** `cooccurrence` has no unique key; `update()` appends a row for every pair seen again. Results are correct (summed at query time). | `cache.update()` | Larger cache files, slower searches over time. | Fixed in v2.14 (F2, `plan/F1-F2-…`) |

## 11.2 Risks of the target architecture

| ID | Risk | Mitigation |
|---|---|---|
| R-1 | Four repositories evolve independently; CLI contract drifts. | Contract version in `start` event; contract tests in each repo (ADR-002). |
| R-2 | COM automation hangs on modal dialogs (repair prompt) – documented in the exporter README. | Per-item timeout in the exporter CLI; runner timeout per step; kill process tree. |
| R-3 | Concurrent writers on the same SQLite file (GUI allmydox started by hand while pipeline runs). | Lock file per DB held by the runner; detect `database is locked` and report. |
| R-4 | Several Python environments on one machine. | Tool registry with explicit interpreter per tool; capability probe shows versions. |
| R-5 | Scope creep of "single app" into a monolith. | ADR-001 forbids importing tool code into findethedox. |
