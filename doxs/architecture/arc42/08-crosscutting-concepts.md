# 8. Cross-cutting Concepts

## 8.1 Isolation of fragile work (as-is, all tools)

Work that can crash or hang (spaCy on large files, COM automation) runs in a
separate process; a failure is logged per item and the batch continues.
The target keeps this principle one level up: **each tool is itself a
sub-process of the orchestrator** (ADR-001).

## 8.2 Persistence

| Store | Writer | Readers | Concurrency |
|---|---|---|---|
| `allmydox.db` | allmydox (main process only, WAL) | findethedox (read-only, except one-time index creation) | single writer |
| `<name>.cache.db` | findethedox `cache.py` | findethedox UI | single writer |
| `.qea` | Sparx EA | manageSparxRepos (`mode=ro`) | – |
| `jobs.db` (target) | orchestrator | Data Update UI | single writer |

## 8.3 Identity of a document

As-is: `(folderpath, filename)` with `mtime` to detect changes; `fileID` is
re-assigned on every re-index. Target (ADR-005): the cache stores the set of
`fileID`s it contains, so a disappeared `fileID` (re-index or prune) is
detected.

## 8.4 Sub-task contract (target, ADR-002)

```text
<tool> <subcommand> [options] --jsonl
stdout: one JSON object per line
  {"event":"start","total":N}
  {"event":"item","path":"…","status":"ok|skipped|error","msg":"…"}
  {"event":"progress","done":k,"total":N}
  {"event":"end","ok":a,"skipped":b,"errors":c}
stderr: free text, copied into the step log
exit:   0 ok · 2 finished with item errors · 1 failed · others = crash
```

## 8.5 Configuration

As-is: findethedox `~/.config/findethedox/config.json`; allmydox GUI
`~/.allmydox_gui.json`; exporters none. Target: the orchestrator passes all
parameters on the command line, so tools need no shared config.

## 8.6 Logging

As-is: allmydox writes `<db>.import.log`; exporters log only into their GUI
window. Target: every step log is captured to
`<data>/logs/<run-id>/<step>.log` and referenced from `jobs.db`.

## 8.7 Languages and UI

Docs and UI texts are mixed (findethedox/allmydox English; exporters
German). The orchestrator UI follows findethedox (English).
