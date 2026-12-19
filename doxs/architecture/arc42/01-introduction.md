# 1. Introduction and Goals

## 1.1 Requirements overview

The workflow makes a heterogeneous document landscape searchable by meaning
rather than by file location:

| ID | Requirement | Status |
|---|---|---|
| R1 | Collect content from documents (PDF, DOC/DOCX, XLS/XLSX, TXT, HTML) spread over local and network folders. | As-is (allmydox) |
| R2 | Make content of Sparx EA models searchable: element names, GUIDs, stereotypes, notes; diagrams as images; packages as XMI. | As-is (manageSparxRepos) |
| R3 | Make content of PowerPoint decks searchable: slide texts, speaker notes; slides as images. | As-is (exportPowerpointSlides) |
| R4 | Index nouns, names, verbs and codes with page/position and sentence/paragraph co-occurrence. | As-is (allmydox) |
| R5 | Explore the index visually: word clouds, one- and two-word search, document list, sentence panel, viewer. | As-is (findethedox) |
| R6 | Combine several index databases in one exploration session. | As-is (findethedox) |
| R7 | Run the complete data update (export → index → cache) from **one application**, as sub-tasks, with progress, logs and error isolation. | **Target** |
| R8 | Keep the index and the caches consistent when documents change or disappear. | **Target** (see chapter 11, risks T1–T3) |
| R9 | Evolve the functionality step by step (e.g. show the slide / diagram image belonging to a hit). | **Target** (see plan) |

## 1.2 Quality goals

| Priority | Quality goal | Motivation |
|---|---|---|
| 1 | **Robustness** – one failing document, deck or model never stops a whole run. | Archives contain damaged and huge files; all four tools already follow this rule. |
| 2 | **Correctness of the index** – results reflect the current document set, without duplicates or stale entries. | Users rely on hit counts and co-occurrence scores. |
| 3 | **Response time of exploration** – a search answers in well under a second. | Achieved today through the per-database cache (2–5 ms per DB). |
| 4 | **Operability** – a non-developer can run the update without the command line. | Today four separate GUIs/CLIs must be run in the right order. |
| 5 | **Evolvability** – new sources and features can be added without rewriting the tools. | Stated goal of this work. |

## 1.3 Stakeholders

| Role | Expectation |
|---|---|
| Owner / developer (cndrbrbr) | Clear architecture before implementation; approval gates according to `AGENTS.md` of the sibling repositories. |
| Knowledge worker (user) | Finds documents, slides and model elements by terms, names, codes. |
| Data maintainer | Runs the update periodically; needs status, logs, error lists. |
| AI coding agent | Works within documented architecture and accepted ADRs. |

> **Open question Q1:** findethedox itself has no `AGENTS.md` yet, while the
> three sibling repositories do. This documentation assumes the same rules
> apply here.
