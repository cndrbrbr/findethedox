# 6. Runtime View

## 6.1 As-is: complete data update (manual)

```mermaid
sequenceDiagram
    actor U as User
    participant MSR as manageSparxRepos GUI
    participant EA as Sparx EA (COM)
    participant EPS as exportPowerpointSlides GUI
    participant PP as PowerPoint (COM)
    participant AMD as allmydox
    participant DB as allmydox.db
    participant FTD as findethedox
    participant C as name.cache.db

    U->>MSR: choose model folder + export folder, Start
    loop every EA file
        MSR->>EA: cscript export_all_diagrams.js
        EA-->>MSR: PNG + XMI per diagram/package
        MSR->>MSR: names.txt from t_object (.qea only)
    end
    U->>EPS: choose deck folder + export folder, Start
    loop every deck
        EPS->>EPS: python-pptx → Alle_Folientexte.txt, Alle_Notizen.txt
        EPS->>PP: Export PNG 1920×1080
    end
    U->>AMD: choose folder(s) incl. export folders, Start
    loop every file (pass 1 scan)
        AMD->>DB: lookup (folderpath, filename, mtime)
        alt new
            AMD->>DB: insert, new fileID
        else changed
            AMD->>DB: delete_document(old fileID), insert with NEW fileID
        else unchanged
            AMD->>AMD: skip
        end
    end
    U->>FTD: Settings → Update Caches
    FTD->>DB: MAX(fileID) > watermark?
    FTD->>C: 23 INSERT…SELECT for fileID > watermark (adds only)
    U->>FTD: search, click, open documents
```

Observed effects of this sequence (details in chapter 11):

* re-running ② creates a **new timestamped folder**, re-running ① a
  `<Model>_2` folder (for `.qea` when the JS created no new folder) →
  allmydox indexes the same content again under new paths → duplicates;
* a changed document gets a new `fileID` → the cache adds the new scores but
  **never subtracts the old ones**;
* documents deleted on disk stay in `allmydox.db`.

## 6.2 Target: "Run pipeline" in the single application

```mermaid
sequenceDiagram
    actor U as User
    participant DU as Data Update UI
    participant R as runner
    participant CP as capabilities
    participant S as sparx-export (process)
    participant P as pptx-export (process)
    participant I as allmydox process (process)
    participant CA as cache.update (in-process thread)
    participant J as jobs.db

    U->>DU: Run pipeline "Archive"
    DU->>R: start(pipeline)
    R->>CP: which steps are possible here?
    CP-->>R: sparx ✓/✗, pptx ✓/✗, index ✓
    R->>J: run started, steps planned / skipped(reason)
    par exporters (independent)
        R->>S: sparx-export --src … --out …/export/sparx --jsonl
        S-->>R: {"event":"progress",…} … exit 0/2
    and
        R->>P: pptx-export --src … --out …/export/pptx --jsonl
        P-->>R: events … exit 0/2
    end
    R->>I: main.py --db X process <docs> <export> --prune --jsonl
    I-->>R: events … exit code
    R->>CA: cache status + update/rebuild (ADR-005)
    CA-->>R: done
    R->>J: run finished (ok / partial / failed)
    R-->>DU: refresh status icons, offer "Reload databases"
```

Rules of the runner:

* `index` waits for **all** export steps; it runs even if one exporter failed
  (partial update), but not if the exporter was cancelled by the user.
* Steps writing the same SQLite file never run concurrently.
* Exit code contract: `0` ok, `2` finished with per-item errors, `1` failed,
  other = crashed. Only `1`/crash blocks dependent steps.
* Cancel = terminate the process tree; a cancelled index run is safe because
  allmydox commits per document.

## 6.3 Exploration (unchanged)

Startup, search and two-word search flows are documented in
[`../../../architecture.md`](../../../architecture.md#startup-sequence).
