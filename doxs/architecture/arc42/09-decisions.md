# 9. Architecture Decisions

No ADRs existed before this document. The decisions below are **proposals**
(status *Proposed*); they become binding only after acceptance by the
developer.

| ADR | Title | Status |
|---|---|---|
| [ADR-001](../adr/ADR-001-single-app-subprocess-orchestration.md) | findethedox hosts a single app that runs the tools as sub-processes | Proposed |
| [ADR-002](../adr/ADR-002-subtask-cli-contract.md) | Common headless CLI contract for all sub-tasks | Proposed |
| [ADR-003](../adr/ADR-003-deterministic-export-paths.md) | Deterministic export output paths with manifest | Proposed |
| [ADR-004](../adr/ADR-004-capability-detection.md) | Capability detection instead of platform-specific builds | Proposed |
| [ADR-005](../adr/ADR-005-cache-consistency.md) | Cache consistency for changed and deleted documents | Proposed |

Implicit decisions of the as-is system (not recorded as ADRs, derived from
code): SQLite as the only store; per-source cache with `fileID` watermark;
read-only access to source DBs; COM automation for EA and PowerPoint.
