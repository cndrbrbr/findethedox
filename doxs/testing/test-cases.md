# Test cases (findethedox)

| ID | Test | File | Checks |
|---|---|---|---|
| TC-Q1 | `test_global_frequencies_counts_occurrences` | unit/test_query.py | start cloud counts (server = 5) |
| TC-Q2 | `test_cooccurrences_*` | unit/test_query.py | partners and ranking, search word left out, case, verb search, unknown word |
| TC-Q3 | `test_document_occurrences_*` | unit/test_query.py | document list for a noun and for codes, unknown word |
| TC-Q4 | `test_pair_occurrences*` | unit/test_query.py | two-word search: name–name, noun–noun, noun–code, name–verb; sentence/paragraph hits; symmetric; no common document |
| TC-Q5 | `test_has_codes`, `test_ensure_indexes_is_idempotent` | unit/test_query.py | DB capabilities |
| TC-Q6 | `test_share_root`, `test_map_to_drive` | unit/test_query.py | drive letter per database (v2.10) |
| TC-C1 | `test_status_lifecycle`, `test_build_reports_progress` | integration/test_cache.py | no_cache → current; progress callback |
| TC-C2 | `test_incremental_update_equals_full_build`, `test_update_when_current_does_nothing` | integration/test_cache.py | 2 documents → build → 4 documents → outdated → update = full build |
| TC-C3 | `test_cached_search_matches_direct_query`, `test_cached_global_frequencies`, `test_pair_cooccurrences_leave_out_search_words` | integration/test_cache.py | cache gives the same scores as `query.py` |
| TC-C4 | `test_two_databases_are_merged` | integration/test_cache.py | one cache per DB, scores added |
| TC-C5 | `test_rebuild_keeps_docs_folder_and_drive`, `test_find_databases_*`, `test_db_has_codes`, `test_cache_paths` | integration/test_cache.py | data folder handling |
| TC-S1 | `test_load_*`, `test_save_*`, `test_corrupt_file_returns_empty` | unit/test_config.py | settings file |
| TC-S2 | `test_search_words` | unit/test_search_words.py | splitting of the search field, duplicates |
| TC-A1 | `test_no_indexer_or_exporter_imports`, `test_core_modules_do_not_need_qt` | architecture/test_imports.py | ADR-001 |
| TC-E1 | `test_spreadsheet_row_is_a_sentence`, `test_spreadsheet_cell_with_full_stop_is_split`, `test_text_lines_are_joined_as_before`, `test_empty_rows_are_dropped`, `test_is_spreadsheet` | unit/test_sentences.py | F1: sentence split per row; other formats unchanged |
| TC-E2 | `test_sentence_panel_splits_xlsx_by_row` | test_text_extract.py | F1: XLSX in the sentence panel and the two-word contexts (needs PyQt6) |
| TC-U1 | `test_update_adds_to_existing_pairs`, `test_build_has_one_row_per_pair` | integration/test_cache.py | F2: build + 3 updates = full build, one row per pair |
| TC-U2 | `test_old_cache_with_repeated_pairs_is_consolidated` | integration/test_cache.py | F2: v2.13 cache compacted on update, `idx_cooc` still used |
| TC-U3 | `test_cached_search_unchanged_by_stepwise_updates` | integration/test_cache.py | F2: search results equal to a full build |
