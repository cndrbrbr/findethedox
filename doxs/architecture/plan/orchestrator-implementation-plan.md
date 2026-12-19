# Implementation and Test Concept – Single App with Data-Update Sub-tasks

**Status:** Proposal – awaiting developer approval. No code has been changed.
Basis: arc42 chapters 1–12 and ADR-001 … ADR-005 (all *Accepted*, 2026-12-19).

## 1. Goal and acceptance criteria

From findethedox the user can define a pipeline (EA folder, deck folder,
document folders → export root → `allmydox.db`) and run it with one action.
Each step runs as a separate process; progress, result and log are visible;
afterwards the exploration view shows the updated data.

| AC | Criterion | Verifies |
|---|---|---|
| AC1 | *Run* executes available steps in order export → index → cache without further input. | R7, QS8 |
| AC2 | A failing or crashing step does not freeze the UI; dependent steps are skipped with a reason; independent ones still run. | QS1, QS2 |
| AC3 | Running the same pipeline twice on unchanged sources does not change the document count. | QS3 |
| AC4 | After editing or deleting a document and running the pipeline, search results no longer contain the old content. | QS4, QS5 |
| AC5 | On Linux, exporter steps appear as *not available* and the remaining steps run. | ADR-004 |
| AC6 | Each run is listed with start/end, per-step status, counters and a link to its log. | QS9 |
| AC7 | All tools remain usable standalone with their current GUI. | ADR-001 |

## 2. Increments

Each increment is a **separate Draft PR in the repository it changes**, with
its own approval (AGENTS.md). Order chosen so every increment delivers value
alone.

```mermaid
flowchart LR
    I0["I0 · this PR<br/>arc42 + ADRs"] --> I1
    I1["I1 · headless CLIs<br/>+ stable export paths<br/>(4 repos)"] --> I2
    I1 --> I3
    I3["I3 · cache consistency<br/>+ allmydox --prune"] --> I2
    I2["I2 · orchestrator +<br/>Data Update UI<br/>(findethedox)"] --> I4
    I2 --> I5
    I4["I4 · scheduling /<br/>unattended runs"]
    I5["I5 · functional evolution<br/>(slides, diagrams, XMI)"]
```

### I1 – Headless CLIs and deterministic exports (ADR-002, ADR-003)

| Repo | Change | Files |
|---|---|---|
| exportPowerpointSlides | Extract core from GUI into `pptx_export.py` (CLI + function); stable paths + `manifest.json`; per-deck timeout; keep `exporter` as canonical (renamed to `.py`), remove `exporterpy3.13.5.py` (T6, Q4). GUI calls core. | new `pptx_export.py`, changed `exporter*.py`, `tests/` |
| manageSparxRepos | Extract folder scan + `names.txt` into `ea_batch_export.py` (CLI); stable model folder instead of `_unique_model_folder()`; manifest; JS unchanged except output folder argument if needed. | new `ea_batch_export.py`, changed `ea_batch_export_gui.py`, `tests/` |
| allmydox | `--jsonl`, `--workers` (reuse GUI pass logic from a shared module), exit codes; `--version` with contract. | `main.py`, possibly new `pipeline_core.py` shared with `gui.py`, `tests/` |
| findethedox | `main.py cache --db … [--rebuild] --jsonl` sub-command. | `main.py`, `tests/` |

### I3 – Cache consistency (ADR-005)

| Repo | Change |
|---|---|
| allmydox | `process --prune`; reports pruned files. |
| findethedox | `cache_files` table filled in `build()`/`update()`; `status()` returns `rebuild` on vanished fileIDs; migration: caches without table → `rebuild`. |

### I2 – Orchestrator and Data Update UI (ADR-001, ADR-004)

New package `findethedox/orchestrator/` (modules see arc42 5.2):
`pipeline.py`, `tasks.py`, `runner.py`, `capabilities.py`, `jobstore.py`,
`du_widgets.py`. Changes: `app.py` (menu *Data → Update…*, toolbar button,
reload after run), `config.py` (keys `tools`, `pipelines`). No new
third-party dependency (`QProcess`, `sqlite3`, `json`, `winreg` are
available).

Data model (`jobs.db`):

```mermaid
erDiagram
    run  ||--o{ step : has
    run {
        int id PK
        text pipeline
        text started
        text ended
        text status
    }
    step {
        int id PK
        int run_id FK
        text kind
        text status
        int exit_code
        int ok
        int skipped
        int errors
        text log_path
        text reason
    }
```

### I4 – Unattended runs (optional)

`python main.py run-pipeline NAME` (headless) so Windows Task Scheduler / cron
can run the update; UI shows those runs from `jobs.db`. No resident service.

### I5 – Functional evolution (candidates, each needs its own approval)

| Candidate | Idea | Depends on |
|---|---|---|
| F1 Slide-accurate hits | pptx exporter writes one page per slide (format that allmydox maps to pages); findethedox shows the slide PNG for a hit. | I1, allmydox page handling |
| F2 Diagram/element link | Sparx export writes per-element text including the diagrams it appears on; viewer shows the diagram PNG. | I1 |
| F3 XMI indexing | allmydox extracts names/notes from XMI `.xml`. | allmydox extractor |
| F4 Source-type filter | Filter document list by source kind (document / deck / model) using manifest info. | I1, I2 |
| F5 Run report | Summary of new / changed / removed documents per run. | I2, I3 |

## 3. Test concept

Test framework: **pytest**, CI: **GitHub Actions** on Linux + Windows runners
(accepted by the developer, Q5).
Test data: small synthetic files generated in fixtures (PDF/DOCX/TXT, a
minimal `.qea` with `t_object`, a 3-slide `.pptx` via python-pptx); never
production data.

| Type | What | Repo | Traceability |
|---|---|---|---|
| Unit | output-path derivation, manifest skip logic, JSON-lines parser, exit-code mapping, DAG ordering, capability probes (mocked) | all | ADR-002/003/004 |
| Unit | `cache.status()` returns `rebuild` / `outdated` / `current` | findethedox | ADR-005, QS4 |
| Integration | allmydox `process --prune` on temp folder: add, change, delete file → DB rows | allmydox | QS4, QS5 |
| Integration | allmydox DB → `cache build/update` → scores equal a fresh rebuild | findethedox | AC4 |
| Contract / API | each CLI: `--version`, `--jsonl` events validate against a JSON schema; exit codes | all | ADR-002, R-1 |
| End-to-end | pipeline with fake export tools (Python stubs emitting JSON-lines) + real allmydox + cache, headless | findethedox | AC1, AC2, AC3, AC6 |
| End-to-end (Windows, manual or self-hosted runner) | real EA / PowerPoint export of fixture files | exporters | AC1 |
| Negative | crashing stub, hanging stub (timeout), contract mismatch, locked DB | findethedox | AC2, R-2, R-3 |
| Regression | existing search results on a fixture DB unchanged after I2/I3 | findethedox | AC7 |
| Architecture | findethedox does not import `spacy`, `win32com`, allmydox modules (AST test) | findethedox | ADR-001 |
| Installation | `setup.sh` / `setup.bat` on clean venv (CI matrix Linux + Windows) | all | C1 |

CI: GitHub Actions per repository (Linux + Windows runners); COM tests
marked and skipped where the product is not installed – reported as *not
run*, never as passed.

## 4. Documentation to update with the implementation

* arc42 chapters 5, 6, 7, 8 (as-is ← target after each increment), ADR status.
* Administrator manual (`doxs/manuals/administration/`): tool registry,
  interpreters, data folder layout, `jobs.db`, logs, scheduling, backup of
  DBs and caches.
* User manual (`doxs/manuals/user/`): Data Update dialog, pipeline editor,
  status and error messages.
* READMEs of the changed tools: new CLI usage.

## 5. Open questions for the developer

| ID | Question |
|---|---|
| Q1 | ~~Should findethedox get the same `AGENTS.md` as the sibling repositories?~~ Resolved: added (same file as the sibling repos). |
| Q2 | ~~Main operating environment?~~ Resolved: **Windows** runs the full pipeline; I1/I2 target Windows first, Linux stays supported for index + cache. |
| Q3 | ~~Is the timestamped export folder used as a history?~~ Resolved: **no** – replaced by stable folders (ADR-003), `--legacy-names` keeps the old behaviour. |
| Q4 | ~~Which exporter file is canonical?~~ Resolved: **`exporter`** (newer title recognition, Windows-safe names); `exporterpy3.13.5.py` is removed in I1. |
| Q5 | ~~pytest + GitHub Actions?~~ Resolved: **yes, both** (Linux + Windows runners). |
| Q6 | Priority among the I5 candidates (F1–F5)? |
