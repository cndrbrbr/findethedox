# Traceability (findethedox)

| Requirement / feature | Source | Building block | Tests |
|---|---|---|---|
| Word clouds of the most frequent words | features.md | `query.global_frequencies`, `cache.global_frequencies` | TC-Q1, TC-C3 |
| One-word search: related words | features.md, QS6 | `query.cooccurrences`, `cache.cooccurrences` | TC-Q2, TC-C3 |
| Document list for a word | features.md | `query.document_occurrences` | TC-Q3 |
| Two-word search (v2.11) | CHANGES.md | `query.pair_occurrences`, `cache.pair_cooccurrences` | TC-Q4, TC-C3 |
| Numbers and codes (v2.12) | CHANGES.md | `query.has_codes`, code steps in `cache.py` | TC-Q3, TC-Q4, TC-Q5, TC-C3 |
| Per-DB caches in a data folder, incremental update | CHANGES.md, QS7 | `cache.build/update/status`, `find_databases` | TC-C1, TC-C2, TC-C4, TC-C5 |
| Drive letter per database (v2.10) | CHANGES.md | `query.share_root/map_to_drive`, `cache.*_docs_drive` | TC-Q6, TC-C5 |
| Settings kept between sessions | README | `config.py` | TC-S1 |
| findethedox does not import tool code | ADR-001 | all modules | TC-A1 |
| Reads allmydox databases (contract) | ADR-002, arc42 ch. 3 | `query.py`, `cache.py` | all TC-Q / TC-C on the allmydox-made sample DB |
| Sentence panel: spreadsheet row = sentence (v2.14) | plan F1, allmydox ADR-A002 | `text_extract.split_sentences`, `doc_viewer.*_containing` | TC-E1, TC-E2 |
| Cache update without growth (v2.14) | plan F2 | `cache.build/update/_ensure_cooc_key` | TC-U1, TC-U2, TC-U3 |
