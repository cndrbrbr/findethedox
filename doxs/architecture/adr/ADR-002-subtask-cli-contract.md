# ADR-002 – Common headless CLI contract for all sub-tasks

**Status:** Accepted (by cndrbrbr, 2026-12-19) · **Date:** 2026-12-19

## Context

Only allmydox has a CLI, with human-readable output. manageSparxRepos'
folder scan and `names.txt` export exist only in its tkinter GUI;
exportPowerpointSlides is GUI-only; findethedox' cache build is reachable
only from its GUI. An orchestrator needs to start, observe and cancel steps
uniformly.

## Decision

Every tool provides a headless entry point following one contract
(arc42 8.4):

* Arguments: explicit input folder(s), output folder / DB, no hidden config.
* `--jsonl`: one JSON object per line on stdout with events `start`
  (incl. `contract: 1`, tool version), `item`, `progress`, `end`.
* Exit codes: `0` ok, `2` finished with item errors, `1` failed.
* The existing GUI calls the same core function, so GUI and CLI behave alike.

Planned commands:

| Repo | Command |
|---|---|
| manageSparxRepos | `python ea_batch_export.py --src DIR --out DIR [--no-diagrams] [--no-xmi] [--jsonl]` |
| exportPowerpointSlides | `python pptx_export.py --src DIR --out DIR [--no-png] [--jsonl]` |
| allmydox | existing `main.py --db X process DIR… --model M` + `--jsonl`, `--prune`, `--workers N` |
| findethedox | `python main.py cache --db X [--data DIR] [--rebuild] [--jsonl]` |

## Alternatives

* Parse existing human-readable logs – brittle, language-dependent (German / English).
* Python API calls – violates ADR-001.
* HTTP/gRPC service per tool – unnecessary infrastructure.

## Consequences

* + Uniform runner adapters; tools scriptable without the app (also cron / Task Scheduler).
* − Changes in three other repositories, each with its own Draft PR and approval.
* Contract version is checked by the runner; mismatch → step not started, clear message.
