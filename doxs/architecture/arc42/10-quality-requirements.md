# 10. Quality Requirements

## 10.1 Quality tree

```mermaid
mindmap
  root((Quality))
    Robustness
      QS1 item failure isolation
      QS2 crash of a sub-task
    Correctness
      QS3 no duplicates after re-export
      QS4 changed document
      QS5 deleted document
    Performance
      QS6 search latency
      QS7 incremental update
    Operability
      QS8 one-click update
      QS9 diagnosable failure
    Evolvability
      QS10 new source type
```

## 10.2 Quality scenarios

| ID | Scenario | Expected response | As-is | Target |
|---|---|---|---|---|
| QS1 | One deck in 500 is corrupt. | Run finishes; error listed with path. | ✓ (each tool) | ✓, aggregated in run summary |
| QS2 | allmydox is killed by OOM during a pipeline run. | Step marked *crashed*; cache step skipped; app stays responsive; re-run resumes (already committed documents skipped). | n/a | ✓ |
| QS3 | Exporters run twice on unchanged sources, then index. | Document count in `allmydox.db` unchanged. | ✗ (new folders) | ✓ (ADR-003) |
| QS4 | A PDF is edited and re-indexed; cache updated. | Its old words no longer contribute to scores. | ✗ | ✓ (ADR-005) |
| QS5 | A file is deleted from the share; pipeline run. | No longer listed in findethedox. | ✗ | ✓ (`--prune`, ADR-005) |
| QS6 | One-word search, 3 DBs of 5 GB. | < 1 s to clouds. | ✓ (ms) | unchanged |
| QS7 | 20 new documents in a 50 000-document DB. | Cache update in seconds, no rebuild. | ✓ | ✓ (rebuild only if documents vanished) |
| QS8 | Data maintainer updates everything. | One action, no command line. | ✗ (4 programs) | ✓ |
| QS9 | A step fails. | UI shows which step, exit code, link to log. | partial | ✓ |
| QS10 | Add e.g. Visio or e-mail export. | New adapter + CLI; no change to runner/UI core. | n/a | ✓ |
