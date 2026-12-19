# 7. Deployment View

## 7.1 As-is

```mermaid
flowchart TB
    subgraph WIN["Windows workstation"]
        ea["Sparx EA (licensed)"]
        pp["Microsoft PowerPoint"]
        msr["manageSparxRepos<br/>start.bat, system Python"]
        eps["exportPowerpointSlides<br/>python.exe exporter.py"]
        amdw["allmydox (optional)"]
        ftdw["findethedox<br/>start.bat"]
    end
    subgraph LNX["Linux workstation (optional)"]
        amdl["allmydox<br/>setup.sh / start.sh, .venv"]
        ftdl["findethedox<br/>setup.sh / start.sh"]
    end
    share[("SMB share<br/>\\\\server\\share\\docs")]
    data[("Data folder<br/>*.db + *.cache.db")]

    msr --> ea
    eps --> pp
    share --> msr & eps & amdw & amdl
    amdw & amdl --> data
    data --> ftdw & ftdl
```

* Each repository is cloned and set up separately (`setup.sh/.bat`).
* Data moves between machines by copying the `.db` files; findethedox maps
  stored UNC paths via drive letter / documents folder.

## 7.2 Target

Same nodes; additionally:

| Item | Location | Note |
|---|---|---|
| Tool registry | findethedox config (`~/.config/findethedox/config.json`) key `tools` | Per tool: repository path + Python interpreter (each tool may keep its own venv). |
| Pipelines | same config file, key `pipelines` | |
| Export root | per pipeline, e.g. `<data>/export/{sparx,pptx}` | Stable paths (ADR-003); should be inside or next to the indexed tree. |
| Job store and logs | `<data folder>/jobs.db`, `<data folder>/logs/<run-id>/<step>.log` | |

Full pipeline requires the Windows node (C2, C4). On Linux the same app runs
`index` and `cache_update` only and shows exporter steps as *not available
on this host*.

> **Open question Q2:** Is the main operating environment Windows (likely,
> given drive-letter support and COM exporters) or a Linux machine that
> receives exports from Windows? The plan works for both but the first
> increment should target the main one.
