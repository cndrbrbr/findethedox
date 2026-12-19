# I1 – Headless `cache` command (findethedox)

**Status:** Proposal – awaiting developer approval. No code changed.
Plan: `orchestrator-implementation-plan.md`, increment I1. ADR-002 (*Accepted*, 2026-12-19).
Decision: Q5 pytest + GitHub Actions.

## 1. Changes

| # | Change | Files |
|---|---|---|
| 1 | `python main.py cache --db DB [--db DB …] [--data DIR] [--rebuild] [--jsonl] [--version]`: for each DB compute `cache_path_for(db, data)`, read `cache.status()`, then `build` (no cache / rebuild / `--rebuild`), `update` (outdated) or skip (current) | `main.py`, new `cli_cache.py` |
| 2 | Dispatch before any Qt import: `main()` checks `sys.argv[1] == "cache"` and calls `cli_cache.main()`; PyQt6 / `app` imports move inside the GUI branch. Positional DB arguments of the GUI keep working (a DB file literally named `cache` must then be given as `./cache`) | `main.py` |
| 3 | Progress: the existing `ProgressFn(label, cur, total)` of `cache.build/update` is mapped to `progress` events; per DB one `item` event (`built` / `updated` / `current` / `error`) | `cli_cache.py` |
| 4 | Drive letter and documents folder (meta `docs_drive`, `docs_folder`) are preserved on rebuild as today in the GUI path | `cli_cache.py` (reuses `cache` functions) |
| 5 | Exit codes 0 / 2 (one DB failed) / 1 (arguments) | `cli_cache.py` |
| 6 | Tests (below), `requirements-dev.txt`, GitHub Actions (Linux + Windows) | `tests/`, `.github/workflows/tests.yml` |
| 7 | README: CLI section; arc42 5.1 gap table updated after implementation | docs |

`cache.py` itself is not changed in I1 (consistency changes are I3).

## 2. Acceptance criteria

| AC | Criterion |
|---|---|
| AC-F1 | `main.py cache` runs without a display and without importing PyQt6. |
| AC-F2 | A cache built by the CLI is byte-for-byte equivalent in content (same rows) to one built by the GUI path. |
| AC-F3 | Status handling: missing → build, outdated → update, current → skip, `--rebuild` → build. |
| AC-F4 | GUI start with positional DB paths unchanged. |
| AC-F5 | `--jsonl` validates against the contract schema. |

## 3. Test concept

| Type | Test |
|---|---|
| Unit | argument parsing; status → action mapping; event formatting |
| Integration | fixture allmydox DB (created in the test with allmydox' schema, few rows, incl. codes tables) → `cache` → compare `cooccurrence` / `word_freq` with `cache.build` called directly; add document → `outdated` → update |
| Contract | subprocess with `--jsonl`, schema validation |
| Architecture | `cli_cache.py` and the `cache` path of `main.py` import no PyQt6 (subprocess with `PyQt6` blocked via `sys.modules` stub) |
| Regression | existing behaviour of `main.py <db>` argument parsing (no window: parser test only) |

## 4. Risks

* Moving imports in `main.py` could break the GUI start → covered by a smoke test that imports `app` (skipped without display).
