# 5. Building Block View

## 5.1 Level 1 – as-is

```mermaid
flowchart TB
    subgraph MSR["manageSparxRepos"]
        msr_gui["ea_batch_export_gui.py<br/>tkinter GUI, folder scan,<br/>export_names_txt()"]
        msr_js["export_all_diagrams.js<br/>JScript, EA COM:<br/>PNG + XMI export"]
        msr_gui -- "cscript subprocess" --> msr_js
    end

    subgraph EPS["exportPowerpointSlides"]
        eps["exporterpy3.13.5.py / exporter<br/>tkinter GUI, python-pptx text,<br/>PowerPoint COM PNG export"]
    end

    subgraph AMD["allmydox"]
        amd_main["main.py – CLI<br/>process / stats"]
        amd_gui["gui.py – PyQt6 GUI<br/>passes 1–5, worker pool"]
        amd_ext["extractor.py<br/>text per page"]
        amd_proc["processor.py<br/>spaCy analysis,<br/>codes, pairs"]
        amd_db["db.py<br/>schema, inserts,<br/>delete_document()"]
        amd_main --> amd_ext & amd_proc & amd_db
        amd_gui --> amd_ext & amd_proc & amd_db
    end

    subgraph FTD["findethedox"]
        ftd_main["main.py"]
        ftd_app["app.py<br/>MainWindow, SetupDialog,<br/>QThread workers"]
        ftd_cache["cache.py<br/>build / update / status"]
        ftd_query["query.py<br/>source-DB queries"]
        ftd_view["doc_viewer.py"]
        ftd_cloud["cloud_widget.py"]
        ftd_cfg["config.py"]
        ftd_main --> ftd_app --> ftd_cache & ftd_query & ftd_view & ftd_cloud & ftd_cfg
    end

    MSR -- "names.txt, PNG, XMI<br/>(folder)" --> AMD
    EPS -- "*.txt, PNG<br/>(folder)" --> AMD
    AMD -- "allmydox.db" --> FTD
```

Responsibilities of the findethedox modules are documented in
[`../../../architecture.md`](../../../architecture.md#modules); the
allmydox schema in the allmydox README.

| Block | Entry points usable for automation (as-is) | Gap for orchestration |
|---|---|---|
| manageSparxRepos | `cscript //nologo export_all_diagrams.js <model> <outRoot>` per model | Folder scan and `names.txt` exist **only inside the tkinter GUI**; no CLI, no machine-readable progress. |
| exportPowerpointSlides | none – GUI only | No CLI; two divergent copies (`exporter`, `exporterpy3.13.5.py`). |
| allmydox | `python main.py --db X process DIR --model M` | CLI is **sequential** (parallel passes only in GUI); progress is human-readable text; no pruning of deleted files. |
| findethedox | `cache.build()`, `cache.update()`, `cache.status()` as Python functions | No CLI for cache build; only reachable through the GUI. |

## 5.2 Level 1 – target (proposed)

```mermaid
flowchart TB
    subgraph FTD["findethedox (single application)"]
        ui["Exploration UI<br/>(unchanged: clouds, lists, viewer)"]
        du["Data Update UI<br/>pipelines, run, status, logs"]
        orch["orchestrator/<br/>pipeline model, job runner,<br/>capability probe, job store"]
        cache["cache.py<br/>+ consistency check (ADR-005)"]
        ui --> cache
        du --> orch
        orch -- "in-process step" --> cache
    end

    subgraph tasks["Sub-tasks = separate processes (ADR-001/002)"]
        t1["sparx-export CLI<br/>(manageSparxRepos)"]
        t2["pptx-export CLI<br/>(exportPowerpointSlides)"]
        t3["allmydox process CLI<br/>(+ --prune, --jsonl)"]
    end

    orch -- "QProcess, JSON-lines" --> t1 & t2 & t3
    t1 & t2 -- "stable output tree + manifest.json (ADR-003)" --> t3
    t3 -- "allmydox.db" --> cache
```

### Level 2 – `orchestrator/` (new package in findethedox)

| Module | Responsibility |
|---|---|
| `pipeline.py` | Data model: `Pipeline` (name, sources, export root, DB, model, schedule) and `Step` (kind, args, depends_on). Persisted in the config file. |
| `tasks.py` | One adapter per sub-task kind (`sparx_export`, `pptx_export`, `index`, `cache_update`): builds the command line, parses JSON-lines events, maps exit codes. |
| `runner.py` | Runs a pipeline as a DAG with `QProcess`; one writer per SQLite file; cancel; continues after step failure where dependencies allow. |
| `capabilities.py` | Probes OS, EA (`EA.Repository` ProgID), PowerPoint, Python interpreters / venvs of each tool, spaCy models, LibreOffice. |
| `jobstore.py` | `jobs.db` (SQLite) in the data folder: runs, steps, start/end, exit code, counters, log path. |
| `du_widgets.py` | Data Update dialog: pipeline editor, *Run now*, live progress, history, open log. |

The four repositories remain separate; their location / interpreter is
configured per tool (see 7.2).
