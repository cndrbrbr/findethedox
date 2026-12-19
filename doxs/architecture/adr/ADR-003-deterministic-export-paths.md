# ADR-003 – Deterministic export output paths with manifest

**Status:** Accepted (by cndrbrbr, 2026-12-19) · **Date:** 2026-12-19

## Context

exportPowerpointSlides writes each run to `<YYYYMMDDHHMMSS>_<name>`;
manageSparxRepos creates `<Model>_2, _3, …` when a folder exists. Indexing
the export root after a re-run indexes the same content twice (arc42 11, T3).

## Decision

* Output path derives only from the source path:
  `<out>/<relative source path>/<source stem>/`, sanitised.
* Each output folder contains `manifest.json`:
  `{source, source_mtime, source_size, tool, tool_version, produced: [...]}`.
* An export is skipped when the manifest matches the source (mtime + size);
  otherwise the folder is **replaced** (write to temp folder, then swap).
* Sources removed from the source tree → their output folder is removed when
  `--prune` is given.
* A `--legacy-names` flag keeps the old naming for standalone users who
  depend on it.

## Alternatives

* Keep timestamps and let allmydox de-duplicate by content hash – needs schema
  change in allmydox, and old exports still pile up on disk.
* Index directly from the source decks/models – allmydox cannot read `.pptx`
  or `.qea`; would duplicate exporter logic in allmydox.

## Consequences

* + Re-runs are idempotent; unchanged sources cost nothing; allmydox' mtime check then works as intended.
* − Changes existing behaviour of both exporters (hence the legacy flag).
