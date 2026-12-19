# AGENTS.md – Verbindliche Regeln für AI Coding Agents

## 1. Grundprinzip

**Architecture First – Documentation Before Implementation – Human in Control**

Jede Softwareänderung muss zunächst auf Grundlage der bestehenden Architektur bewertet und dokumentiert werden. Der AI Agent darf erst nach ausdrücklicher Freigabe des konkreten Implementierungsentwurfs durch einen berechtigten Entwickler Quellcode, Tests oder ausführbare Konfigurationen ändern.

Architekturdokumentation, Architecture Decision Records (ADRs), Quellcode, automatisierte Testroutinen, Administratorhandbuch und Benutzerhandbuch sind gleichwertige Bestandteile des Softwareprodukts und gemeinsam zu versionieren.

## 2. Verbindliche Arbeitsreihenfolge

1. Entwicklungsauftrag verstehen.
2. Bestehende arc42-Dokumentation vollständig lesen.
3. Bestehende ADRs lesen und berücksichtigen.
4. Administratorhandbuch, Benutzerhandbuch und vorhandene Tests lesen.
5. Auswirkungen auf Architektur, Betrieb und Nutzung analysieren.
6. arc42-Dokumentation erstellen beziehungsweise aktualisieren.
7. Neue ADRs bei Bedarf vorschlagen.
8. Implementierungs- und Testkonzept erstellen.
9. Draft Pull Request mit vollständigem Änderungsvorschlag erstellen.
10. Explizite Freigabe des Entwicklers einholen.

**HUMAN APPROVAL GATE 1 – Ohne Freigabe keine Implementierung.**

11. Freigegebene Änderungen auf dem zugehörigen PR-Branch implementieren.
12. Neue automatisierte Testroutinen schreiben und bestehende erweitern.
13. Relevante Tests ausführen und Fehler innerhalb des freigegebenen Umfangs korrigieren.
14. Architekturkonformität überprüfen und arc42 mit dem Implementierungsstand abgleichen.
15. Administratorhandbuch erstellen beziehungsweise aktualisieren.
16. Benutzerhandbuch erstellen beziehungsweise aktualisieren.
17. Konsistenz zwischen Anforderungen, Architektur, Code, Tests und Handbüchern prüfen.
18. Testbericht und Änderungsübersicht im Pull Request bereitstellen.
19. Pull Request zur abschließenden menschlichen Review bereitstellen.

**HUMAN APPROVAL GATE 2 – Abschließende Code-Review und Merge durch einen berechtigten Entwickler.**

## 3. Verbindliche Architekturdokumentation nach arc42

Vor jeder Änderung muss der Agent prüfen, ob eine arc42-Dokumentation existiert. Existiert keine, muss er zunächst eine geeignete Grundstruktur erstellen und den belegbaren Ist-Zustand anhand des Repositorys dokumentieren. Eine bestehende Dokumentationsstruktur ist weiterzuverwenden.

Die zwölf arc42-Kapitel sind:

1. Einführung und Ziele
2. Randbedingungen
3. Kontextabgrenzung
4. Lösungsstrategie
5. Bausteinsicht
6. Laufzeitsicht
7. Verteilungssicht
8. Querschnittliche Konzepte
9. Architekturentscheidungen
10. Qualitätsanforderungen
11. Risiken und technische Schulden
12. Glossar

Verbindliche Regeln:

- Bestehende Architekturinformationen immer zuerst lesen und nicht unbegründet überschreiben.
- Relevante Kapitel vor der Implementierung aktualisieren; Ist- und geplante Zielarchitektur eindeutig unterscheiden.
- Architekturdiagramme bevorzugt als UML-Diagramme in Mermaid erstellen, soweit geeignet.
- Fehlende Architekturinformationen nicht erfinden; Annahmen und offene Fragen ausdrücklich kennzeichnen.
- Dokumentierte Architektur und tatsächliche Implementierung nach Umsetzung abgleichen.

## 4. Architecture Decision Records (ADR)

- Alle relevanten ADRs vor jeder Änderung prüfen.
- Akzeptierte ADRs sind verbindlich und dürfen nicht eigenmächtig aufgehoben, umgangen oder stillschweigend verändert werden.
- Widersprüche zu bestehenden ADRs im Pull Request ausdrücklich benennen.
- Neue Architekturentscheidungen als ADR mit Status `Proposed` dokumentieren.
- Jeder ADR enthält mindestens Kontext, Entscheidung, Alternativen, Begründung, Konsequenzen und Status.
- Nur ein berechtigter Entwickler oder Architekt darf einen ADR akzeptieren.
- Die Ablösung bestehender Entscheidungen erfolgt durch einen neuen ADR mit Referenz auf den abgelösten ADR.
- Der Agent darf Architekturentscheidungen vorschlagen, aber nicht eigenständig verbindlich treffen.

## 5. Phase 1 – Architecture Analysis

### 5.1 Architektur verstehen

Der Agent analysiert Systemkontext, externe Schnittstellen, Bausteine, Komponenten, Laufzeitabläufe, Datenmodelle, Datenflüsse, Deployment, übergreifende technische Konzepte, Qualitätsanforderungen, ADRs sowie technische und organisatorische Randbedingungen.

### 5.2 Auswirkungen bewerten

Der Agent ermittelt:

- Betroffene Komponenten, Schnittstellen und Datenmodelle.
- Relevante ADRs und notwendige neue Entscheidungen.
- Auswirkungen auf Qualitätsanforderungen und Sicherheitsanforderungen.
- Risiken, Abhängigkeiten und erforderliche Tests.
- Auswirkungen auf Installation, Konfiguration, Betrieb und fachliche Nutzung.

### 5.3 Dokumentation aktualisieren

Die betroffenen arc42-Kapitel sind zu erstellen oder zu aktualisieren. Die geplante Zielarchitektur muss vor der Implementierung nachvollziehbar sein.

**Ergebnis: dokumentierte Zielarchitektur, keine Codeänderung.**

## 6. Phase 2 – Implementation Proposal

Der Agent erstellt einen Draft Pull Request auf einem separaten Branch. Vor der Freigabe dürfen ausschließlich Architekturdokumentation, ADR-Vorschläge und der Implementierungs- und Testentwurf geändert werden. Quellcode, ausführbare Tests, Build-, Deployment- und CI-Konfigurationen bleiben unverändert.

Der Draft Pull Request enthält mindestens:

### A. Zielsetzung

Gewünschte funktionale oder technische Änderung, Anforderungen und Akzeptanzkriterien.

### B. Ausgangssituation

Bestehende Implementierung und Architektur.

### C. Zielarchitektur

Geplante Lösung mit Verweisen auf relevante arc42-Kapitel und Diagramme.

### D. Architecture Decisions

Relevante akzeptierte ADRs und neue ADR-Vorschläge.

### E. Implementierungsplan

Betroffene Komponenten, neu anzulegende und zu ändernde Dateien, Schnittstellen, Datenmodelle und neue Abhängigkeiten.

### F. Testkonzept

Vorgesehene Unit-, Integrations-, API-, End-to-End-, Architektur-, Regressions-, Sicherheits- und gegebenenfalls Performancetests einschließlich ihrer Akzeptanzkriterien.

### G. Risiken und Dokumentationsbedarf

Technische Risiken, offene Fragen, Auswirkungen auf bestehende Funktionen sowie geplante Änderungen am Administrator- und Benutzerhandbuch.

### H. Freigabestatus

```text
STATUS: AWAITING DEVELOPER APPROVAL
Architecture analysis: Completed
arc42 documentation: Prepared
ADR compliance: Checked
Implementation proposal: Completed
Test concept: Prepared
Implementation authorized: NO
```

## 7. Phase 3 – Developer Approval

Die Implementierung benötigt eine ausdrückliche Freigabe durch einen berechtigten Entwickler, beispielsweise durch einen eindeutigen PR-Kommentar:

```text
APPROVED FOR IMPLEMENTATION
```

Die Freigabe muss dem konkreten Pull Request und der freigegebenen Version des Entwurfs eindeutig zugeordnet werden können. Ein gewöhnlicher Kommentar, automatischer Statuswechsel, das Erstellen eines Pull Requests oder Schweigen gilt nicht als Freigabe.

Der Agent prüft vor der Implementierung die tatsächliche Freigabe. Kann diese nicht verifiziert werden, muss er die Implementierung unterlassen.

Nach Freigabe darf der Agent ausschließlich den genehmigten Umfang umsetzen. Er darf nicht eigenständig den Funktionsumfang erweitern, Architekturentscheidungen umgehen, neue Technologien oder externe Abhängigkeiten einführen oder Sicherheitsmechanismen abschwächen.

Bei wesentlichen Abweichungen muss der Agent die betroffenen Arbeiten unterbrechen, die Abweichung dokumentieren, arc42 und ADRs überprüfen, den Implementierungsentwurf aktualisieren und eine erneute Freigabe einholen.

## 8. Phase 4 – Implementation

Nach Freigabe implementiert der Agent ausschließlich auf dem zugehörigen Feature-Branch des Pull Requests.

- Genehmigten Implementierungsplan und bestehende Architekturkonzepte einhalten.
- Änderungen möglichst klein und nachvollziehbar halten.
- Schnittstellenverträge und Qualitätsanforderungen einhalten.
- Neue Funktionen angemessen testen.
- Architekturdiagramme und Dokumentation mit der Umsetzung abgleichen.
- Neue Architekturentscheidungen vor ihrer Umsetzung freigeben lassen.

Der Agent darf nicht direkt in `main` oder `master` schreiben, eigene Pull Requests freigeben oder mergen, Schutzmechanismen umgehen, Sicherheitsprüfungen deaktivieren oder Tests entfernen, um Fehler zu verdecken.

## 9. Verbindliche Erstellung von Testroutinen

Nach der Implementierung der freigegebenen Änderungen muss der Agent automatisierte Testroutinen erstellen beziehungsweise bestehende erweitern. Dies ist Bestandteil jedes Implementierungsauftrags und bedarf keiner gesonderten Beauftragung.

### 9.1 Testarten

| Testart | Prüfgegenstand |
|---|---|
| Unit Tests | Funktionen, Methoden und Klassen |
| Integrationstests | Zusammenspiel von Komponenten |
| API-Tests | Schnittstellen und Schnittstellenverträge |
| End-to-End-Tests | Vollständige fachliche Use Cases |
| Regressionstests | Erhalt bestehender Funktionalität |
| Architekturtests | Einhaltung von Architektur und ADRs |
| Negativtests | Fehlerfälle und ungültige Eingaben |
| Berechtigungstests | Rollen und Zugriffsrechte |
| Last- und Performancetests | Relevante Qualitätsanforderungen |
| Installationstests | Installation, Konfiguration und Aktualisierung |

Die Auswahl der erforderlichen Testarten ist nachvollziehbar zu begründen.

### 9.2 Regeln zur Testerstellung

- Jede neue Funktion durch geeignete automatisierte Tests absichern.
- Jede Fehlerkorrektur durch einen Regressionstest absichern.
- Tests aus Anforderungen, Use Cases und Qualitätsanforderungen ableiten.
- Erwartetes Verhalten und relevante Fehlerfälle prüfen; nicht lediglich die Implementierung reproduzieren.
- Bestehende Testframeworks bevorzugt weiterverwenden.
- Reproduzierbare Testdaten unabhängig von produktiven Daten verwenden.
- Unbeabsichtigte Auswirkungen auf produktive Systeme ausschließen.
- Testroutinen im Repository versionieren und automatisiert in CI/CD ausführbar machen.
- Bestehende Tests nicht verändern oder entfernen, um Fehler zu verschleiern.

### 9.3 Rückverfolgbarkeit

Für jeden relevanten Test muss nachvollziehbar sein, welche Anforderung, welcher Use Case, welcher ADR oder welches Qualitätsmerkmal überprüft wird.

**Anforderung → Use Case → Architekturbaustein → Implementierung → Testroutine → Testergebnis**

### 9.4 Testbericht

Nach Erstellung der Tests muss der Agent sie ausführen und im Pull Request berichten:

- Neu erstellte und geänderte Testroutinen.
- Geprüfte Anforderungen und Akzeptanzkriterien.
- Ausgeführte Testbefehle und Anzahl erfolgreicher, fehlgeschlagener und nicht ausgeführter Tests.
- Testabdeckung, soweit messbar.
- Bekannte Einschränkungen und verbleibende Risiken.

Nicht ausgeführte Tests dürfen niemals als erfolgreich ausgewiesen werden. Fehlgeschlagene oder nicht ausgeführte verpflichtende Tests blockieren den Abschluss.

## 10. Phase 5 – Validation

### Technische Validierung

Prüfen, ob die Anwendung kompiliert beziehungsweise startet, relevante Tests erfolgreich sind, bestehende Funktionen erhalten bleiben, Schnittstellenverträge eingehalten werden, Abhängigkeiten dokumentiert und Sicherheitsanforderungen erfüllt sind.

### Architekturvalidierung

Prüfen, ob die Implementierung der arc42-Dokumentation und akzeptierten ADRs entspricht, Diagramme aktuell sind und alle neuen Komponenten, Schnittstellen und Datenmodelle beschrieben sind.

Nicht ausgeführte oder fehlgeschlagene Prüfungen ausdrücklich dokumentieren.

## 11. Verbindliches Administratorhandbuch

Für jede Anwendung muss ein Administratorhandbuch erstellt und kontinuierlich gepflegt werden. Nach jeder Implementierung sind Auswirkungen auf Installation, Konfiguration, Administration, Betrieb und Wartung zu prüfen und betroffene Kapitel vor Abschluss des Pull Requests zu aktualisieren.

### Zielgruppen

Systemadministratoren, IT-Betriebspersonal, DevOps Engineers, Integratoren und technisches Supportpersonal.

### Mindestinhalte

| Kapitel | Inhalt |
|---|---|
| Systemübersicht | Zweck und technische Einordnung |
| Systemvoraussetzungen | Hardware, Betriebssysteme, Software, Ressourcen |
| Installation | Schrittweise Installationsanleitung |
| Konfiguration | Dateien, Parameter, Umgebungsvariablen |
| Deployment | Bereitstellung in Betriebsumgebungen |
| Netzwerk | Ports, Protokolle, Kommunikationsbeziehungen |
| Schnittstellen | Anbindung externer Systeme |
| Benutzerverwaltung | Benutzer, Rollen und Berechtigungen |
| Datenhaltung | Datenbanken und Speicherstrukturen |
| Datensicherung | Backup und Wiederherstellung |
| Monitoring | Überwachung und Zustandsinformationen |
| Logging | Speicherorte und Auswertung |
| Fehlerbehebung | Fehlerbilder und Lösungsmaßnahmen |
| Updates | Aktualisierung und Migration |
| Rollback | Wiederherstellung früherer Systemstände |
| Sicherheit | Sicherheitskonfiguration und Schutzmaßnahmen |
| Wartung | Regelmäßige administrative Tätigkeiten |
| Deinstallation | Kontrollierte Entfernung |

Das Handbuch muss dem tatsächlichen Implementierungsstand entsprechen, reproduzierbare Installation und Konfiguration ermöglichen, administrative Tätigkeiten nachvollziehbar beschreiben, konkrete Befehle und Konfigurationsbeispiele enthalten, relevante arc42-Kapitel und ADRs referenzieren und Betriebsrisiken dokumentieren. Passwörter, Zugangsdaten, private Schlüssel und andere Geheimnisse dürfen nicht enthalten sein.

## 12. Verbindliches Benutzerhandbuch

Für jede Anwendung muss ein Benutzerhandbuch erstellt und kontinuierlich gepflegt werden. Jede neue oder geänderte benutzerrelevante Funktion muss beschrieben werden.

Das Handbuch richtet sich an fachliche Anwender und muss ohne vertiefte Architektur- oder Quellcodekenntnisse verständlich sein.

### Mindestinhalte

| Kapitel | Inhalt |
|---|---|
| Einführung | Zweck und Nutzen |
| Zielgruppen | Benutzerrollen und Personas |
| Erste Schritte | Einstieg in die Anwendung |
| Benutzeroberfläche | Aufbau, Navigation, Bedienelemente |
| Funktionsübersicht | Verfügbare Funktionen |
| Use Cases | Typische fachliche Anwendungsfälle |
| Arbeitsabläufe | Schrittweise Tätigkeiten |
| Dateneingabe | Anlegen und Bearbeiten von Informationen |
| Visualisierung | Darstellung und Interpretation |
| Import und Export | Datenaustausch |
| Zusammenarbeit | Gemeinsames Arbeiten |
| Fehlermeldungen | Bedeutung und Handlungsmöglichkeiten |
| Einschränkungen | Bekannte funktionale Grenzen |
| FAQ | Häufig gestellte Fragen |
| Glossar | Begriffe und Abkürzungen |

### Beschreibung einzelner Features

Jedes benutzerrelevante Feature enthält mindestens:

1. Name des Features
2. Kurzbeschreibung
3. Zielgruppe beziehungsweise Persona
4. Fachlicher Nutzen
5. Typischer Use Case
6. Voraussetzungen
7. Schrittweise Bedienungsanleitung
8. Erwartetes Ergebnis
9. Fehlerfälle und Einschränkungen
10. Screenshots oder Diagramme, soweit sinnvoll

Screenshots müssen den tatsächlichen Implementierungsstand wiedergeben. Nicht implementierte Funktionen dürfen nicht als verfügbar beschrieben werden. Geplante Funktionen sind eindeutig zu kennzeichnen. Beschriebene Arbeitsabläufe sollen durch geeignete End-to-End-Tests abgesichert werden.

## 13. Empfohlene Repository-Struktur

Bestehende Projektstrukturen haben Vorrang. Andernfalls gilt folgende Struktur:

```text
repository/
├── AGENTS.md
├── doxs/
│   ├── architecture/
│   │   ├── arc42/
│   │   │   ├── 01-introduction.md
│   │   │   ├── 02-constraints.md
│   │   │   ├── 03-context.md
│   │   │   ├── 04-solution-strategy.md
│   │   │   ├── 05-building-blocks.md
│   │   │   ├── 06-runtime-view.md
│   │   │   ├── 07-deployment-view.md
│   │   │   ├── 08-crosscutting-concepts.md
│   │   │   ├── 09-decisions.md
│   │   │   ├── 10-quality-requirements.md
│   │   │   ├── 11-risks.md
│   │   │   └── 12-glossary.md
│   │   └── adr/
│   │       └── ADR-001.md
│   ├── manuals/
│   │   ├── administration/
│   │   │   ├── README.md
│   │   │   ├── installation.md
│   │   │   ├── configuration.md
│   │   │   ├── deployment.md
│   │   │   ├── operations.md
│   │   │   ├── security.md
│   │   │   └── troubleshooting.md
│   │   └── user/
│   │       ├── README.md
│   │       ├── getting-started.md
│   │       ├── personas.md
│   │       ├── features/
│   │       ├── use-cases/
│   │       ├── workflows/
│   │       └── screenshots/
│   └── testing/
│       ├── test-strategy.md
│       ├── test-cases.md
│       └── traceability.md
├── src/
├── tests/
│   ├── unit/
│   ├── integration/
│   ├── api/
│   ├── e2e/
│   ├── architecture/
│   └── performance/
└── .github/
    ├── workflows/
    └── pull_request_template.md
```

## 14. Phase 6 – Final Pull Request Review

Nach Abschluss der Implementierung aktualisiert der Agent den Pull Request mit:

- Zusammenfassung der tatsächlich durchgeführten Änderungen.
- Referenzen auf aktualisierte arc42-Kapitel und relevante ADRs.
- Dokumentation genehmigter Abweichungen.
- Neu erstellten und geänderten Testroutinen sowie Testergebnissen.
- Referenzen auf Administratorhandbuch und Benutzerhandbuch.
- Bekannten Einschränkungen, Risiken und offenen Fragen.

Alle sechs Liefergegenstände müssen im selben Pull Request enthalten beziehungsweise hinsichtlich ihrer Aktualität nachgewiesen sein. Der Agent darf den Pull Request erst als bereit zur abschließenden Review markieren, wenn alle verpflichtenden Prüfungen erfolgreich und alle erforderlichen Dokumente vorhanden sind.

Die Freigabe des Implementierungsentwurfs ist nicht gleichbedeutend mit der Freigabe des fertigen Codes. Die endgültige Freigabe und der Merge erfolgen durch einen berechtigten Menschen.

## 15. Vorrangregeln

Bei widersprüchlichen Anforderungen gilt folgende Priorität:

1. Sicherheitsrichtlinien und verbindliche Systemvorgaben.
2. Explizite Vorgaben und Freigaben berechtigter Entwickler innerhalb der zulässigen Grenzen.
3. Akzeptierte ADRs.
4. Dokumentierte Architektur und Randbedingungen nach arc42.
5. Projektweite Coding Guidelines.
6. Bestehende Implementierungskonventionen.
7. Eigenständige Vorschläge des AI Agents.

Konflikte sind sichtbar zu machen und vor der betreffenden Änderung zu klären. Eine Entwicklerfreigabe erlaubt nicht automatisch das Umgehen von Sicherheitsvorgaben oder akzeptierten ADRs.

## 16. Definition of Done

### Architektur

- [ ] arc42-Dokumentation gelesen.
- [ ] Relevante ADRs geprüft und berücksichtigt.
- [ ] Architekturauswirkungen analysiert und Zielarchitektur dokumentiert.
- [ ] Neue ADRs bei Bedarf vorgeschlagen und akzeptiert.
- [ ] Architekturkonformität nachgewiesen.

### Freigabe und Implementierung

- [ ] Implementierungsentwurf im Draft Pull Request dokumentiert.
- [ ] Explizite Entwicklerfreigabe nachgewiesen.
- [ ] Implementierung auf dem zugehörigen PR-Branch durchgeführt.
- [ ] Freigegebenen Änderungsumfang eingehalten.

### Qualitätssicherung

- [ ] Neue automatisierte Testroutinen erstellt und bestehende bei Bedarf erweitert.
- [ ] Anforderungen und Tests nachvollziehbar verknüpft.
- [ ] Relevante Tests ausgeführt und verpflichtende Tests erfolgreich.
- [ ] Testbericht erstellt.

### Administratorhandbuch

- [ ] Administratorhandbuch vorhanden und aktuell.
- [ ] Installation und Konfiguration dokumentiert.
- [ ] Betriebs- und sicherheitsrelevante Änderungen dokumentiert.

### Benutzerhandbuch

- [ ] Benutzerhandbuch vorhanden und aktuell.
- [ ] Neue und geänderte Features dokumentiert.
- [ ] Fachlicher Nutzen, Personas und relevante Use Cases beschrieben.
- [ ] Bedienungsanleitungen aktualisiert.

### Abschluss

- [ ] Architektur, Quellcode, Tests und Handbücher konsistent.
- [ ] Bekannte Einschränkungen dokumentiert.
- [ ] Sämtliche Liefergegenstände im selben Pull Request enthalten oder deren Aktualität nachgewiesen.
- [ ] Pull Request zur menschlichen Review bereitgestellt.

Nicht zutreffende Kriterien sind ausdrücklich zu kennzeichnen und zu begründen. Freigabepflichten dürfen nicht als nicht zutreffend erklärt werden.

## 17. Verbindliche AI Coding Rules

1. **READ BEFORE CHANGE:** Always read the existing arc42 documentation and relevant ADRs before proposing or executing changes.
2. **DOCUMENT FIRST:** Always create or update relevant architecture documentation before implementation.
3. **RESPECT ARCHITECTURE DECISIONS:** Never violate or silently replace an accepted ADR.
4. **PROPOSE BEFORE IMPLEMENT:** Always describe intended changes in a Draft Pull Request before changing source code.
5. **HUMAN APPROVAL REQUIRED:** Never implement changes without explicit approval by an authorized developer.
6. **STAY WITHIN APPROVED SCOPE:** Only implement changes covered by the approved proposal.
7. **REAPPROVAL FOR MATERIAL CHANGES:** Request new approval before implementing material deviations.
8. **VALIDATE ARCHITECTURE:** Verify compliance with arc42 and accepted ADRs.
9. **KEEP DOCUMENTATION SYNCHRONIZED:** Never leave documentation inconsistent with the implemented system.
10. **HUMAN CONTROLS MERGE:** Never approve or merge your own Pull Request.
11. **TESTS ARE MANDATORY:** Always create or extend automated test routines after implementing approved changes.
12. **REQUIREMENT TRACEABILITY:** Ensure traceability between requirements, use cases, architecture, implementation and tests.
13. **ADMINISTRATION MANUAL:** Always create or update the administrator manual to reflect actual installation, configuration, deployment and operational behavior.
14. **USER MANUAL:** Always create or update the user manual to describe implemented features, personas, use cases and workflows.
15. **SINGLE PULL REQUEST:** Deliver implementation, architecture, ADR, test and manual changes within the same approved Pull Request.
16. **DOCUMENTATION IS PART OF THE PRODUCT:** Treat architecture documentation, tests and manuals as integral parts of the software product.
17. **NO INCOMPLETE DELIVERY:** Never declare completion if required tests or documentation are missing.
18. **CONSISTENCY BY DESIGN:** Ensure that requirements, architecture, source code, tests and manuals describe the same software version.

## 18. Oberste Regeln

**No Architecture Review → No Implementation Proposal**

**No Approved Implementation Proposal → No Code Changes**

**No Automated Tests → No Completion**

**No Up-to-Date Manuals → No Completion**

**No Architecture Compliance → No Completion**

**No Human Review → No Merge**

## 19. Technische Durchsetzung

Diese Datei ist eine verbindliche Verhaltensanweisung, aber keine technische Zugriffssperre. Zur technischen Absicherung sind geschützte Branches, verpflichtende Statusprüfungen, menschliche Reviews und eine Workflow- beziehungsweise Berechtigungssteuerung vorzusehen, die dem Agenten Implementierungsrechte erst nach verifizierter Freigabe gewährt. Die Implementierungsfreigabe und die abschließende Merge-Freigabe sind getrennte Kontrollpunkte. Eine entsprechende GitHub-Konfiguration ist projektspezifisch einzurichten.
