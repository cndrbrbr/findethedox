# 12. Glossary

| Term | Meaning |
|---|---|
| allmydox.db | SQLite index produced by allmydox: documents, nouns, names, verbs, codes, their occurrences and sentence/paragraph pairs. |
| Cache (`<name>.cache.db`) | findethedox' pre-aggregated co-occurrence scores and word frequencies for one source DB. |
| Watermark | Highest `fileID` already included in a cache (`meta.max_file_id`). |
| Code | Token with digits or an upper-case abbreviation (e.g. `ERR-0042`, `2024-08-23`), indexed since allmydox v1.8. |
| Co-occurrence score | `sentence pairs × 1.3 + paragraph pairs`. |
| Data folder | Folder holding allmydox DBs and their caches (findethedox setting); in the target also `jobs.db` and logs. |
| Export root | Folder where exporters write their output (target: stable per pipeline). |
| Pipeline (target) | Named configuration of sources, export root, DB and steps that the orchestrator runs. |
| Step / sub-task (target) | One execution of a tool as a separate process within a pipeline run. |
| Run (target) | One execution of a pipeline, recorded in `jobs.db`. |
| Capability (target) | A precondition on the host (Windows, EA, PowerPoint, spaCy model, LibreOffice) that a step needs. |
| Manifest (target) | `manifest.json` written by an exporter: source file, its mtime/hash, produced files. |
| EA, QEA | Sparx Enterprise Architect; `.qea` = SQLite-based EA repository file. |
| XMI | XML Metadata Interchange, model export format. |
| COM | Windows Component Object Model, used to automate EA and PowerPoint. |
| ADR | Architecture Decision Record. |
