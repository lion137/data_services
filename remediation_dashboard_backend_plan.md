# Remediation dashboard — backend discovery and implementation plan

**Status:** Requirements discovery / draft for refinement  
**Source:** Ten screenshots of the hardcoded Excel dashboard and its supporting data tables.  
**Scope:** File labelling remediation across Network shares and SharePoint.

The numbers below are mock dashboard values, not verified production statistics. Observed labels are distinguished from proposed backend semantics. Internal HEAT / People schemas and organisational mappings have not been verified.

## 1. Dashboard inventory

| Component | Visible label / requirement | Example value | Backend requirement |
|---|---|---:|---|
| Trend | 6 Month View | Jan–Jun | Monthly backlog, remediation and new detections |
| Chart | GB GF with most remediation actions | Six business groups | Remediation counts by business and last notification stage |
| Chart | GB GF with most outstanding files to Remediate | Six business groups | Open files by business and document type |
| KPI | Number of Unlabelled file | 5,000 | Current outstanding file count |
| KPI detail | New / Remediated / change | 500 / 2,000 / −1,500 | Period movement |
| KPI | Unlabelled files in Chaser status | 2,500 | Outstanding files at chaser stage |
| KPI detail | New / Remediated / change | 300 / 800 / −500 | Stage arrivals, remediation and net movement |
| KPI | Unlabelled files in Escalation status | 1,500 | Outstanding files at escalation stage |
| KPI detail | New / Remediated / change | 200 / 300 / −100 | Stage arrivals, remediation and net movement |
| KPI | Files Post Escalation | 348 | Outstanding files beyond an escalation milestone; exact definition TBD |
| KPI detail | New / Remediated / change | 45 / 2 / +148 | Stage movement; example does not reconcile from these two flows alone |
| KPI | File age post escalation | Avg 75 days | Age of outstanding post-escalation population |
| KPI detail | Newest / Oldest / change | 47 / 246 / +5 days | MIN, MAX and comparison-period AVG |
| Users | Number of Users with unlabelled files | 278 | Distinct accountable users with open files |
| Users | Most amount of unlabelled files for a single user | 3,000 | Maximum per-user open file count |
| Users | Aver number of files for users with files | 5 | Average per-user open file count |
| Users | Number of users who remediated files | 32 | Distinct users associated with remediation during period |

Spelling has been normalised in the rest of this document (e.g. remediated, unlabelled files). The visible information icons suggest metric definitions/tooltips will be needed. Charts also show expand controls. The purpose of the toggle beside the unsupported Excel web controls is not identifiable from the screenshots.

## 2. Filters and dimensions

| Dimension | Visible values / labels | Proposed backend source |
|---|---|---|
| Repository | Network shares; SharePoint (both checked) | Scanner / ingestion source |
| Business | BF level 1; BF level 2 | People / authoritative organisation hierarchy |
| BF level 1 selection | CIB - Management & Other | People hierarchy; actual level mapping TBD |
| Geography | Region; Country | People or approved business geography mapping |
| Business aggregation | GB GF | Corporate business/function hierarchy |
| Time | Six months; KPI comparison period unspecified | Reporting calendar / snapshot timestamp |
| File type | Microsoft Word, Microsoft Excel, Microsoft PowerPoint | Scanner extension/MIME/type metadata |

The screenshots do not establish whether BF level 1/2 correspond to particular HR hierarchy levels, or whether country/region refer to the owner, repository or business entity. Confirm all three separately. All charts and cards should use the same filter semantics unless deliberately documented otherwise. Define behaviour for neither repository selected and for unknown/unmapped values.

### 2.1 GB/GF groups

GB/GF likely means Global Business / Global Function; this expansion is an inference, not an internal data dictionary confirmation.

| Display name | Likely meaning / classification |
|---|---|
| Intl Wealth & Premier Banking | International Wealth & Premier Banking — business grouping |
| Corp & Inst Banking | Corporate & Institutional Banking (CIB) — business grouping |
| UK Business | UK business grouping |
| HK Business | Hong Kong business grouping |
| GCIO | Likely Group Chief Information Officer / associated organisational function |
| GCOO | Likely Group Chief Operating Officer / associated organisational function |

**Important:** GCOO and GCIO appear as peers of the four business groups on both charts. That does not prove they are BF level 1 or any specific People hierarchy level. Treat `gb_gf` as a separate reporting dimension until the authoritative mapping is confirmed. Do not infer the hierarchy from display-name prefixes or assume that a job title is an organisational unit.

Ask People/HEAT owners for stable business unit IDs, parent IDs, hierarchy level names, effective dates, GB/GF reporting code and the mapping of `CIB - Management & Other` to these groups. Confirm whether GCOO/GCIO are mutually exclusive buckets or overlapping reporting structures.

## 3. Extracted hardcoded chart data

### 3.1 Six-month view (screenshot 6)

| Metric | Jan | Feb | Mar | Apr | May | Jun |
|---|---:|---:|---:|---:|---:|---:|
| Unlabelled files | 100000 | 85000 | 75000 | 63000 | 49000 | 35000 |
| File remediate | 14900 | 9920 | 11880 | 13940 | 13960 | 9960 |
| Newly created unlabelled files | 100 | 80 | 120 | 60 | 40 | 40 |

An additional 25,000 appears in the next cell on the unlabelled files row without a visible month label. Do not assign it to July or a closing balance without confirmation. The chart uses a dual axis: backlog line and monthly activity bars have different scales. Prefer explicit axis titles and avoid stacking unrelated inflow/outflow if that obscures interpretation.

### 3.2 Remediated files by business and notification milestone (screenshot 6)

| Business | After first email | After first chaser | After second chaser | After first escalation | Total |
|---|---:|---:|---:|---:|---:|
| Intl Wealth & Premier Banking | 1000 | 2000 | 2500 | 5000 | 10500 |
| Corp & Inst Banking | 500 | 500 | 500 | 100 | 1600 |
| UK Business | 650 | 950 | 850 | 120 | 2570 |
| HK Business | 1000 | 250 | 250 | 1000 | 2500 |
| GCIO | 900 | 600 | 300 | 150 | 1950 |
| GCOO | 500 | 600 | 700 | 800 | 2600 |

Original legend: Remediated after first email; Remediated after first chaser; Remediated after second chaser; Remediated after first escalation. Proposed mutually exclusive attribution: last successfully sent notification before remediation. Confirm how later escalations, remediation before any email, and reopened cases are classified.

### 3.3 Outstanding files by business and document type (screenshot 8)

| Business | Word | Excel | PowerPoint | Total |
|---|---:|---:|---:|---:|
| Intl Wealth & Premier Banking | 5000 | 2000 | 2500 | 9500 |
| Corp & Inst Banking | 4000 | 3000 | 2000 | 9000 |
| UK Business | 650 | 950 | 850 | 2450 |
| HK Business | 1000 | 250 | 250 | 1500 |
| GCIO | 900 | 600 | 300 | 1800 |
| GCOO | 1000 | 600 | 1500 | 3100 |

Combined total: 27,350. This differs from the 5,000 KPI and may reflect mock data or differing filter scopes. The chart title says “most” but groups are not consistently ranked by total; confirm whether to show all six groups or configurable top N. Include an Other/Unknown document type unless business scope excludes them.

## 4. Data acquisition — what to capture

### 4.1 Scanner / Data Insight / SharePoint ingestion

Given a batch snapshot ingestion model, retain source identity and observation history, rather than only the current list of unlabelled files.

| Field / concept | Why needed | Priority |
|---|---|---|
| source_system, repository_type, repository_id | Source filter and identity namespace | Must |
| native_file_id (if stable), file_path, canonical_path | Identify file across repeated scans | Must |
| storage namespace / SVM / share / site / library | Prevent collisions between identical paths | Must |
| file_name, extension, document_type | Outstanding by type | Must |
| label status, label ID/name, scan outcome | Distinguish unlabelled, labelled and unknown | Must |
| owner_id / SID / UPN / email, owner source | Join to employee and assign accountability | Must |
| scan timestamp, first_seen, last_seen | Backlog and detection dates | Must |
| created_at, modified_at (source timestamps) | Distinguish newly created from newly discovered | High |
| ingest_run_id, snapshot scope, coverage, completion status | Prevent false remediation after partial scans | Must |
| size, hash or fingerprint (if available) | Reconciliation / identity investigation | Optional |
| access or scan errors, deletion signals | Explain disappearance and unknown state | High |

Identity: prefer source-native stable IDs scoped to the repository. A path-based key is a fallback and may treat a rename as a new file. Do not use content hash alone: identical copies at separate locations can be separate remediation targets. Validate identity rules per repository, including network-share namespace and SharePoint item identifiers. Preserve raw identifiers alongside normalised values. Do not infer remediation merely from a missing row unless scan completeness and the source contract support that interpretation.

### 4.2 People / HEAT / other enterprise systems

The exact role of HEAT and People is not visible. The following is an integration discovery checklist, not an assertion that any particular field exists in these systems.

| Data needed | Candidate authority | Usage |
|---|---|---|
| Stable employee/person ID | People / identity directory | Distinct user counts and ownership |
| Account ID, SID, UPN, email and aliases | Directory / People | Map scanner identity to person |
| GB/GF code, name | People / business reporting reference | Both business charts |
| BF level 1 and BF level 2 codes/names | People / organisational hierarchy | Business filters |
| Parent business unit IDs, hierarchy path | People | Roll-up and mapping validation |
| Country, region, work location | People / reference mapping | Geography filters |
| Line manager ID/contact; escalation chain | People / directory | Escalation routing, if in scope |
| Employment/account status, service account marker | People / directory | Leavers, unknown or non-person owners |
| Effective-from/to or source snapshot date | People | Historical reporting and transfers |
| Ticket/case ID, status, timestamps, assignment, resolution reason | HEAT if it is the case/workflow authority | Correlate remediation and escalation |
| Application/service ID, owner, support group | HEAT or service inventory if applicable | Route files not attributable to a person |
| Notification ID, recipient, stage, sent/delivered status | Remediation workflow / mail service | Stage and attribution metrics |

Determine which system owns each attribute. Do not use mutable email/display names as permanent person keys. Preserve unresolved owners in an Unknown bucket. Avoid ingesting personal information not needed for reporting or routing; restrict access to file paths, employee identifiers and drill-down records.

### 4.3 Remediation workflow history

Capture durable events (not just latest status): case opened, initial email sent, first chaser sent, second chaser sent, first escalation sent, post-escalation entered, remediation confirmed, exception accepted, owner reassigned, case reopened. Capture further escalations and failures if supported.

Minimum event fields: event_id, case_id, file_id or file-case association, event_type, effective_at, recorded_at, previous_stage, new_stage, actor/person ID (if known), notification/ticket reference, reason, source_system, source_event_id/idempotency key.

Confirm whether notifications/tickets are per file, per owner or per batch. If a single email covers hundreds of files, persist a notification-to-case association so counts are files, not emails. Failed or retried sends should not advance a case unless workflow rules explicitly say so.

## 5. Proposed lifecycle and metric semantics

```mermaid
flowchart LR
    A[Unlabelled detected] --> B[Initial email]
    B --> C[First chaser]
    C --> D[Second chaser]
    D --> E[First escalation]
    E --> F[Post escalation]
    B --> R[Remediated]
    C --> R
    D --> R
    E --> R
    F --> R
    A --> R
    R -->|Reopened if needed| A
```

This is a proposed interpretation, not a confirmed workflow. Define exact thresholds, additional escalation stages, exceptions, and the difference between Escalation and Post Escalation with the workflow owner. Keep compliance state (unlabelled/labelled/unknown), case state (open/resolved/exempt) and notification stage separate.

### Metric contract candidates

| Metric | Proposed calculation |
|---|---|
| Outstanding unlabelled | Distinct in-scope file IDs with open, unlabelled status as of reporting cut-off |
| New unlabelled | Distinct files newly entering open unlabelled state in period; separately classify newly created vs discovered vs reopened |
| Remediated | Distinct files with confirmed remediation event in period; define qualifying resolution reasons |
| Chaser status | Open files whose current notification stage is first or second chaser, pending business confirmation |
| Escalation status | Open files at escalation stage, excluding post-escalation if mutually exclusive |
| Post escalation | Open files meeting a separately defined post-escalation milestone |
| New in a stage | Files entering stage during reporting period; decide whether re-entries count |
| Remediated in a stage | Files resolved while attributed to that stage |
| KPI delta | Closing count minus previous comparison cut-off count; not necessarily new minus remediated |
| Users with files | Count distinct accountable person IDs over open files |
| Max files per user | MAX of per-person distinct file counts |
| Average files per user | SUM of per-person counts / number of eligible distinct persons; null if denominator zero |
| Users who remediated files | Distinct actual remediation actors if observable; otherwise explicitly label as owners of remediated files |
| Post-escalation age | Reporting cut-off minus post-escalation or first-escalation timestamp, depending on agreed definition |
| Newest / oldest / average age | MIN / MAX / AVG over the same open post-escalation population |
| Remediated by business/stage | Distinct remediated files grouped by GB/GF and last qualifying notification stage |
| Outstanding by business/type | Distinct open files grouped by GB/GF and canonical document type |

Use half-open reporting intervals `[start, end)` and a defined business timezone. Store event times in UTC. Agree whether six months includes current partial month and whether headline changes are week-over-week, month-over-month or since last successful run. Historical charts should use an explicitly defined opening/closing balance; do not reconstruct past figures using today's status alone.

Stage reconciliation: `closing = opening + entries - remediations - transfers_out - other_exits`, with categories adjusted for ownership/filter changes. Overall reconciliation should separately account for deletion, exemptions, reopened cases, scope changes and unknown scan outcomes. An event counter and distinct-file counter are not interchangeable when files re-enter a stage.

## 6. Issues in the mock numbers — clarify before implementation

- 5,000 open files / 278 users is approximately 18, not the displayed average 5, assuming all files are assigned once to that population. Unknown owners or different scopes could change this. The 3,000 maximum is itself incompatible with an exact average of 5 across 278 users under a common count definition.
- Post escalation: 45 new minus 2 remediated gives +43, not the shown +148. Other flows or different periods may explain it.
- If Chaser, Escalation and Post Escalation are mutually exclusive subsets, they sum to 4,348, leaving 652 in other stages out of 5,000. This is only a conditional inference.
- The monthly examples do not follow the obvious backlog identity: Jan 100,000 + 100 − 14,900 = 85,200, rather than Feb 85,000 if Jan is opening backlog. Conversely 100,000 − 14,900 − 100 = 85,000, suggesting mock subtraction or another convention. Confirm with real data; do not copy this arithmetic into production.
- The outstanding business chart totals 27,350, while the headline KPI is 5,000. Check filter scope and whether examples are independently hardcoded.
- Clarify whether “newly created” means source file creation, first scanner discovery, or newly unlabelled transition. These are different events.

## 7. Loose backend architecture (proposal)

Use the existing batch-oriented ingestion / staging approach if applicable. SQL Server is sufficient for this reporting model; no additional database or event broker is required solely for the dashboard. The following table names are illustrative and can be adapted to existing schemas.

| Entity | Grain / purpose |
|---|---|
| ingest_run | One run per source/scope; coverage and completion metadata |
| file_current | One row per stable source-scoped file identity; latest observation |
| file_observation / change history | File-state observations or meaningful transitions, linked to run |
| remediation_case | One remediation episode per file (or file-to-case bridge if owner-level cases) |
| remediation_event | Immutable case/file workflow event |
| notification + notification_case | Notification metadata and membership |
| person / person_account | Stable person and source identity mappings |
| organisation_unit / person_org_history | Effective-dated hierarchy and geography |
| reporting_snapshot / daily_aggregate | As-of counts by date and agreed reporting dimensions |

```mermaid
flowchart TD
  A[Network shares / Data Insight] --> S[Staging and validation]
  B[SharePoint scanner] --> S
  S --> C[File reconciliation and current state]
  C --> H[File change history]
  P[People / directory] --> D[Identity and organisation dimensions]
  T[HEAT / workflow / notifications] --> E[Remediation events and cases]
  C --> M[Reporting layer]
  H --> M
  D --> M
  E --> M
  M --> API[Dashboard API]
```

For large source snapshots (tens of millions of rows if the existing Data Insight pipeline is reused), reconcile in staging and persist meaningful changes rather than automatically retaining every full raw snapshot in the operational reporting DB. Keep raw retention and audit requirements separate. Publish reports only after successful scope validation and reconciliation; make runs and event ingestion idempotent. Ensure concurrent or replayed runs cannot overwrite newer observations.

Start with SQL views/queries over indexed current state and event history, measure latency, then add daily aggregates if needed. Aggregate counts are additive only across disjoint categories. Distinct users, maximum and average files per user require recomputation or a suitable per-user aggregation grain when combining filters. Do not sum distinct-user counts across business/source/day buckets.

Suggested indexes (validate query plans): unique source-scoped file key; current state on status/repository/owner; case on file and active state; events on case/effective time and event type/time; person account mapping on source/external ID; organisation history on person/effective dates. Partition large event/history tables only if justified by measured volume and retention needs.

### API sketch

- `GET /dashboard/filters` — available repositories, business hierarchy and geography (dependent filters where appropriate).
- `GET /dashboard/overview?from=...&to=...&sources=...&bf1=...&bf2=...&region=...&country=...` — KPI cards, user metrics, as-of timestamp, previous comparison timestamp, coverage and data-quality metadata.
- `GET /dashboard/trends` — six monthly points: backlog, new, remediated.
- `GET /dashboard/business-breakdown` — remediation by milestone and outstanding by document type.
- Optional authorised drill-down endpoint with pagination; not explicitly required by screenshots.

Use identical filter parsing, authorisation and reporting cut-off across endpoints. A combined endpoint can be preferable for consistency if all calculations are cheap enough. Return stable codes separately from display names, explicit zero vs null, and coverage warnings when relevant.

## 8. Suggested task split (epics / initial tickets)

| ID | Task | Deliverable / acceptance signal | Depends on |
|---|---|---|---|
| D1 | Confirm metric definitions and workflow stages | Signed-off metric dictionary, reporting periods and stage transition rules | Business owner |
| D2 | Profile Data Insight/network-share and SharePoint inputs | Field mapping, identity rules, scan coverage and sample edge cases | Source owners |
| D3 | Discover HEAT / People / directory contracts | Source-of-truth matrix, stable IDs, GB/GF/BF mappings and access approval | System owners |
| B1 | Implement ingestion metadata and file reconciliation | Idempotent current file state and meaningful transitions; partial scans safe | D2 |
| B2 | Implement employee identity and organisation enrichment | Stable person mapping, BF1/BF2, GB/GF, region/country, Unknown handling | D3 |
| B3 | Persist remediation cases, notification events and stage history | Events linked to affected files; replay-safe workflow attribution | D1, D3 |
| B4 | Implement current backlog and user KPIs | Counts, stage cards, per-user statistics, comparison deltas | B1–B3 |
| B5 | Implement historical trends and post-escalation age | Reproducible monthly backlog and event counts, historical cut-offs | B1–B3 |
| B6 | Implement business breakdowns | Stage-based remediation and document-type breakdowns | B1–B3 |
| B7 | Expose reporting APIs and filters | Typed contract, consistent as-of, authorization and data freshness | B4–B6 |
| B8 | Validate and optimise reporting | Reconciliation tests, load tests, explain plans, monitoring | B4–B7 |

D1–D3 can run in parallel. B1, B2 and B3 can also largely run in parallel once interfaces are agreed. Deliver current-state metrics first, then historical/stage attribution and charts. Historical tracking should begin early even if its UI is deferred.

## 9. Questions for refinement meetings

**Ingestion owners:** Does a scan return all files or only unlabelled files? Can labelled files be positively identified? What does disappearance mean? Are IDs stable across rename/move? What are scan scope, completeness markers and cadence? Is there a source-native label transition timestamp? How much historical data exists?

**People / HEAT owners:** Which system is authoritative for person, account, application, case and organisation data? What exact fields and hierarchy levels represent GB/GF, BF level 1 and BF level 2? How are GCOO/GCIO and CIB - Management & Other mapped? How are contractors, leavers, service accounts, shared owners and transfers treated? Can historical hierarchy be obtained? Is country/region based on user, storage or business?

**Workflow owners:** What starts a case and each chaser/escalation stage? What distinguishes post escalation? What is a successful notification? Is remediation labelling only, or do deletion/exemptions also qualify? Who is the accountable user versus actual remediation actor? Can files reopen? Can cases contain multiple files?

**Dashboard owner:** Is each KPI a file count or a case count? What is the comparison period? What defines new in each stage? Do filters apply to all components? Should historical events use the organisation at event time or current organisation? What is the age origin? What happens with other document types and unmapped owners? Is six-month history required at launch, and is a trustworthy historical backfill available?

## 10. Minimum test cases and operational checks

- Same file scanned twice or same snapshot replayed: no duplicate current record or transition.
- Two distinct files with identical paths in different storage namespaces: distinct identities.
- File renamed/moved, labelled, deleted, becomes unlabelled again: explicit agreed outcomes.
- Incomplete/failed scan: no false remediation or disappearance-driven closure.
- One notification covering many files: each affected file counted correctly; send retry not double counted.
- File progresses through chaser/escalation and resolves: exactly one milestone bucket per qualifying remediation under agreed contract.
- Stage transfer without remediation: stock changes without falsely increasing remediation count.
- Employee transfer, account aliases, unknown/service account: consistent deduplication and historical attribution.
- Same user owns files in both repositories: global distinct-user count is one where appropriate.
- Empty population: counts zero; average/age undefined where appropriate.
- Events at month boundary, late arrivals, repeated same-period remediation: deterministic reporting semantics.
- Sum of business/type buckets reconciles to matching total when scope and category coverage are identical.
- Track run freshness, incomplete scopes, unmapped owner rate, unmapped organisation rate, missing labels, event lag and aggregate reconciliation failures.

## 11. Recommended first deliverable

A short source-to-metric matrix populated with actual column names and sample anonymised records from each upstream system, plus a signed-off workflow state diagram. Prioritise file identity, scan completeness, GB/GF mapping and remediation event availability: these determine whether most of the dashboard can be built reliably. If historical events/snapshots do not exist, document the earliest reliable reporting date rather than inventing a six-month history.
