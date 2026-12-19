# findethedox – documentation

This folder holds the architecture documentation of findethedox **and of the
document workflow it is the last step of**: Sparx EA models and PowerPoint
decks are exported to text (manageSparxRepos, exportPowerpointSlides),
indexed by allmydox and explored in findethedox.

| Area | Content |
|---|---|
| [architecture/arc42/](architecture/arc42/) | arc42 chapters 1–12. Every chapter separates **As-is** (state of the repositories on 2026-12-19) from **Target** (proposed, not implemented). |
| [architecture/adr/](architecture/adr/) | Architecture Decision Records. ADR-001 … ADR-005 were accepted by the developer on 2026-12-19; new ADRs start as **Proposed**. |
| [architecture/plan/](architecture/plan/) | Implementation and test concept for the target architecture (one app that starts the data-update steps as sub-tasks). |
| [testing/](testing/) | Test strategy, test cases and traceability of the automated tests (proposal T0). |

The older files `../architecture.md` and `../features.md` remain valid
descriptions of findethedox internals; the arc42 chapters reference them
instead of copying them.

## Repositories covered

| Repository | Role in the workflow | Version read |
|---|---|---|
| [manageSparxRepos](https://github.com/cndrbrbr/manageSparxRepos) | Export of Sparx EA models (PNG, XMI, `names.txt`) | `b1d928f` |
| [exportPowerpointSlides](https://github.com/cndrbrbr/exportPowerpointSlides) | Export of PowerPoint decks (PNG, slide texts, notes) | `e915f35` |
| [allmydox](https://github.com/cndrbrbr/allmydox) | NLP indexing of documents into `allmydox.db` | `5115826` (v1.8.1) |
| findethedox (this repo) | Cache build and visual exploration | `ce6f509` (v2.12) |
