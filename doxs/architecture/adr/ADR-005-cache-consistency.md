# ADR-005 – Cache consistency for changed and deleted documents

**Status:** Accepted (by cndrbrbr, 2026-12-19) · **Date:** 2026-12-19

## Context

`cache.update()` adds rows for `fileID > watermark`. allmydox re-indexes a
changed document by deleting it and inserting it with a new `fileID`; deleted
files are never removed from the DB. The cache therefore keeps scores of
document versions that no longer exist (arc42 11, T1/T2). Subtracting exact
contributions would require the deleted rows, which are gone.

## Decision

1. **findethedox:** the cache stores the set of contained `fileID`s
   (`cache_files(fileID INTEGER PRIMARY KEY)`). `cache.status()` returns
   `rebuild` when any cached `fileID` is missing in the source
   (`SELECT 1 FROM cache_files WHERE fileID NOT IN (SELECT fileID FROM src.documents) LIMIT 1`),
   `outdated` when new ones exist, else `current`. The runner rebuilds
   in the first case and updates incrementally in the second.
2. **allmydox:** new option `process --prune` deletes documents whose file
   no longer exists below the processed directories (using the existing
   `delete_document()`), and reports them as `item` events.
3. Caches without `cache_files` (built by ≤ v2.12) are treated as
   `rebuild` once.

## Alternatives

| Alternative | Why not |
|---|---|
| Keep `fileID` stable in allmydox on re-index (update in place) | Larger change in allmydox; still needs subtracting old scores in the cache. |
| allmydox writes a change log (deleted fileIDs + their word counts) | Exact incremental correction but schema change in allmydox and complex delta SQL; can be a later optimisation (ADR to supersede this one). |
| Always rebuild | Correct but minutes per run for large DBs. |

## Consequences

* + Cache is never silently wrong; status icon becomes trustworthy.
* − A single changed document triggers a full rebuild of that DB's cache (acceptable: rebuild cost known, per-DB, in background).
