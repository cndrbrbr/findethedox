# 2. Constraints

## 2.1 Technical constraints (as-is, verified in the code)

| ID | Constraint | Source |
|---|---|---|
| C1 | Python 3.9+ for allmydox and findethedox; 3.10+ for exportPowerpointSlides. | READMEs |
| C2 | **Sparx diagram and XMI export needs Windows + an installed, licensed Sparx EA** (COM `EA.Repository` via `cscript` / JScript). | `export_all_diagrams.js` |
| C3 | `names.txt` export reads `.qea` files directly with `sqlite3` and runs on every OS – but only for `.qea`, not `.eap/.eapx/.feap/.qeax`. | `ea_batch_export_gui.py` (`QEA_EXTENSIONS`) |
| C4 | **PowerPoint PNG export needs Windows + installed Microsoft PowerPoint** (COM via `pywin32`). Text extraction uses `python-pptx` (`.pptx/.pptm` only in practice). | `exporterpy3.13.5.py` |
| C5 | allmydox needs spaCy and a language model (default CLI model `en_core_web_sm`, setup installs `de_core_news_sm`). Each worker process loads its own model (≈100–800 MB). | allmydox README |
| C6 | `.doc` indexing requires LibreOffice. | allmydox `extractor.py` |
| C7 | All persistent data is **SQLite** (`allmydox.db` in WAL mode, `<name>.cache.db`, `.qea`). SQLite allows one writer at a time per file. | `db.py`, `cache.py` |
| C8 | UI toolkits differ: allmydox and findethedox use **PyQt6**; both exporters use **tkinter**. | source |
| C9 | allmydox stores **absolute folder paths**; findethedox maps them via drive letter / documents folder. | `db.py`, findethedox README |

## 2.2 Organisational constraints

| ID | Constraint |
|---|---|
| O1 | Four independent public GitHub repositories, one owner. |
| O2 | Development rules in `AGENTS.md` (sibling repos): arc42 first, ADRs as *Proposed*, Draft PR, explicit `APPROVED FOR IMPLEMENTATION`, tests and manuals mandatory, human merge. |
| O3 | Documentation folder name `doxs/` (decided in the sibling repos' latest commits). |
| O4 | Licences: see `LICENSE` of each repository. |

## 2.3 Consequence for the target architecture

C2 and C4 mean that **the complete pipeline can only run on Windows**; on
Linux only indexing, `names.txt` and exploration are possible. Any single
application must therefore detect which sub-tasks are available on the host
(see ADR-004).
