# ADR-004 – Capability detection instead of platform-specific builds

**Status:** Accepted (by cndrbrbr, 2026-12-19) · **Date:** 2026-12-19

## Context

Sparx and PowerPoint export need Windows and the installed products; `.doc`
needs LibreOffice; indexing needs a spaCy model. findethedox runs on Linux
and Windows.

## Decision

One code base. At start of the Data Update UI and of every run, the
orchestrator probes:

| Capability | Probe |
|---|---|
| windows | `sys.platform == "win32"` |
| sparx_ea | ProgID `EA.Repository` registered (registry lookup, no instance) |
| powerpoint | ProgID `PowerPoint.Application` registered |
| tool:\<name\> | configured interpreter runs `<cli> --version` with matching contract |
| spacy_model:\<m\> | `python -c "import spacy.util; spacy.util.is_package('m')"` in allmydox' interpreter |
| libreoffice | `soffice` found (same lookup as allmydox) |

Steps whose capabilities are missing are shown as *not available on this
host (reason)* and recorded as `skipped` in the run, never as failed.

## Alternatives

* Separate Windows and Linux editions – duplicate maintenance.
* Try and fail – late, unclear errors (e.g. COM error codes).

## Consequences

* + Same app everywhere; clear user feedback.
* − Probes must stay cheap (no EA / PowerPoint start).
