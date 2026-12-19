# 4. Solution Strategy

## 4.1 As-is

| Decision (implicit, from the code) | Effect |
|---|---|
| One program per step, coupled only via folders and `allmydox.db`. | Steps can be developed and run independently; ordering and consistency are the user's job. |
| Heavy / fragile work in **separate processes**: allmydox uses `ProcessPoolExecutor` with crash isolation; manageSparxRepos runs EA via `cscript`; exportPowerpointSlides uses `DispatchEx` (own PowerPoint instance). | Crashes (OOM, COM) do not kill the caller. |
| **Pre-computed cache** per source DB in findethedox, incremental by `fileID` watermark. | Searches in milliseconds; incremental update cheap. |
| SQLite everywhere, single writer. | No server needed; files can be copied between machines. |

## 4.2 Target – one application, sub-tasks as processes

| Goal (ch. 1) | Approach | ADR |
|---|---|---|
| R7, Operability | findethedox becomes the **single entry point**. A new *Data Update* area defines **pipelines** (sources → export → index → cache) and runs them. | ADR-001 |
| Robustness, Evolvability | Each step stays in its own repository and runs as a **separate OS process** (sub-task). The app never imports spaCy, COM or EA code. | ADR-001 |
| Operability | Every tool gets a **headless CLI with a common contract**: arguments, exit codes, JSON-lines progress on stdout. | ADR-002 |
| R8 Correctness | Exporters write to **stable, deterministic output paths** with a manifest instead of timestamped / `_2` folders. | ADR-003 |
| Portability (C2, C4) | The app **detects capabilities** (Windows, EA, PowerPoint, spaCy model, LibreOffice) and enables only possible sub-tasks. | ADR-004 |
| R8 Correctness | The cache detects changed and deleted documents, not only new ones; allmydox can prune deleted files. | ADR-005 |
| Evolvability | Features are delivered in small increments, each its own Draft PR in the repository it affects. | plan |

The strategy deliberately **does not merge the repositories** and **does not
rewrite** the tools: it adds a thin orchestration layer and small, testable
CLI contracts at the edges.
