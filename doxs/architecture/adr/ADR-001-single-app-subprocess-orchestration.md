# ADR-001 – findethedox hosts a single app that runs the tools as sub-processes

**Status:** Accepted (by cndrbrbr, 2026-12-19) · **Date:** 2026-12-19 · **Supersedes:** –

## Context

The data update needs four programs run manually in a fixed order
(arc42 ch. 3, 6.1). The tools use different UI toolkits (tkinter, PyQt6),
heavy dependencies (spaCy, models of up to 800 MB per worker) and Windows-only
COM automation. Crashes (OOM, COM hangs) are expected and today are contained
per tool.

## Decision

findethedox becomes the single user-facing application. A new
`orchestrator` package runs each tool as a **separate OS process**
(`QProcess`) via its headless CLI (ADR-002). findethedox **does not import**
code of allmydox, manageSparxRepos or exportPowerpointSlides. Only the cache
step (findethedox' own `cache.py`) runs in-process in a worker thread.
The repositories stay separate.

## Alternatives

| Alternative | Why not |
|---|---|
| A. Merge all four into one monorepo / one Python package, call functions in-process | One process holding spaCy + Qt + COM; a crash kills the UI; dependency conflicts; large rewrite. |
| B. New fifth repository "launcher" | Extra repo to maintain; findethedox already owns DB/cache settings and the data folder the pipeline writes into. |
| C. Script (`.bat` / shell) chaining the CLIs | No status, no partial-failure handling, no UI; still needs ADR-002 CLIs. Acceptable as a by-product, not as the solution. |
| D. External workflow engine (Airflow, Prefect, …) | Server infrastructure, out of proportion for a desktop tool. |

## Rationale

Keeps the proven isolation, lets each tool keep its own venv and release
cycle, needs only small changes at the edges, and gives the user one place
to update and explore.

## Consequences

* + One entry point; robustness preserved; tools remain usable standalone.
* − findethedox needs to know where each tool and interpreter is (tool registry).
* − CLI contracts must be kept compatible across repos (ADR-002, R-1).
