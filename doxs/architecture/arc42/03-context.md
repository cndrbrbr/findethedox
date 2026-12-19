# 3. Context and Scope

## 3.1 Business context – the workflow (as-is)

The workflow is today executed **manually, in this order**, with four separate
programs. Nothing connects the steps except folders on disk.

```mermaid
flowchart LR
    subgraph sources["Sources (local / network shares)"]
        EA[("Sparx EA models<br/>.qea .qeax .eap .eapx .feap")]
        PPT[("PowerPoint decks<br/>.pptx .pptm .ppt")]
        DOCS[("Office / PDF / text documents<br/>.pdf .doc(x) .xls(x) .txt .htm(l)")]
    end

    MSR["① manageSparxRepos<br/>(Windows, EA)"]
    EPS["② exportPowerpointSlides<br/>(Windows, PowerPoint)"]
    AMD["③ allmydox<br/>(spaCy NLP)"]
    FTD["④ findethedox<br/>(cache + UI)"]

    OUT[("Export folders<br/>PNG · XMI · names.txt<br/>Alle_Folientexte.txt · Alle_Notizen.txt")]
    DB[("allmydox.db<br/>(one or more)")]
    C[("&lt;name&gt;.cache.db")]

    U((User))

    EA --> MSR --> OUT
    PPT --> EPS --> OUT
    OUT -->|".txt files"| AMD
    DOCS --> AMD
    AMD --> DB --> FTD
    FTD --> C --> FTD
    FTD <--> U
    DOCS -. "open / highlight" .-> FTD
    OUT -. "open .txt" .-> FTD
```

| Step | Program | Input | Output | Trigger |
|---|---|---|---|---|
| ① | manageSparxRepos | Folder tree with EA models | Per model: `…/<Model>/<Package>/…/*.png`, `xmi/xmi11/*.xml`, `xmi/native/*.xml`, `names.txt` (CSV `;`) | User, GUI `start.bat` |
| ② | exportPowerpointSlides | Folder tree with decks | Per deck: `<YYYYMMDDHHMMSS>_<name>/NNN_<title>.png`, `Alle_Folientexte.txt`, `Alle_Notizen.txt` | User, GUI |
| ③ | allmydox | Document folders **and the export folders of ① and ②** | `allmydox.db` (+ `<db>.import.log`) | User, GUI or `main.py process` |
| ④ | findethedox | One or more `allmydox.db` | `<name>.cache.db` per DB; interactive exploration | User, *Settings → Build/Update Caches* |

What reaches the index from the exporters (verified against allmydox' default
extension list `pdf doc docx xls xlsx txt html htm`):

| Export artefact | Indexed by allmydox? | Note |
|---|---|---|
| `names.txt` (Sparx elements) | yes, as `.txt` | CSV text, whole file = page 1, no blank lines → one paragraph, split into 100 000-char chunks |
| XMI `*.xml` | **no** (`.xml` not in the list) | |
| Diagram / slide `*.png` | **no** (no OCR) | |
| `Alle_Folientexte.txt`, `Alle_Notizen.txt` | yes, as `.txt` | slides separated by blank lines → one paragraph per slide; page = 1 for the whole deck |

> **Assumption A1:** the export output folders of ① and ② are placed inside
> (or passed in addition to) the folder tree indexed by ③. The repositories
> do not state this; it is the only way the exported content reaches
> findethedox.

## 3.2 Technical context

| Neighbour | Interface | Used by |
|---|---|---|
| Sparx EA | COM automation `EA.Repository` (`OpenFile`, `GetProjectInterface().PutDiagramImageToFile`, `ExportPackageXMI`), started via `cscript //nologo export_all_diagrams.js <model> <outRoot>` | manageSparxRepos |
| `.qea` file | SQLite, table `t_object`, read-only URI | manageSparxRepos |
| Microsoft PowerPoint | COM `PowerPoint.Application` (`Presentations.Open`, `Export … PNG 1920×1080`) | exportPowerpointSlides |
| LibreOffice | `soffice --convert-to` subprocess for `.doc` | allmydox |
| spaCy model | Python package / model folder | allmydox |
| File system / SMB shares | Read documents; UNC paths stored in DB | all |
| `allmydox.db` | SQLite schema (see allmydox README) – **the only contract between ③ and ④** | allmydox writes, findethedox reads |

## 3.3 Target context

In the target architecture the user talks to **one application** (findethedox
extended by a *Data Update* function); the four programs become sub-tasks it
starts. External neighbours do not change. See chapter 5.2 and ADR-001.
