# CrowdStrike Falcon exclusion management — schema and lifecycle design review

**Date:** 2026-11-09  
**Scope:** Review of five PostgreSQL DDL screenshots, plus the prior discussion of Falcon exclusion identity, deletion/recreation, versioning, baseline promotion, drift detection, and host-group coverage.

> This is a design review of screenshot-based DDL, not an executable migration of a fully verified schema. Inspect the live database DDL before applying changes. Fields obscured in photographs may need verification. SQL below is illustrative and should be adapted to actual existing constraints and migrations.

## Executive recommendation

**Retain the five existing core tables.** Introduce a small number of supporting tables for ingest runs, baseline selections/comparisons, and optional recreation relationships. Preserve Falcon's ID as the identity of the *source object* within `(cid, kind)`. If a deleted object is recreated with identical settings and group IDs but a different Falcon ID, treat it as **new exclusion, observed version 1**, and optionally link it to the historical object as a *possible recreation*. Never silently inherit its approval or overwrite the old history.

Three independent facets should be tracked:

1. **Object identity:** `(cid, kind, exclusion_id)`; internally `exclusion_pk`.
2. **Configuration:** a canonicalized security-relevant JSONB definition and its **portal-generated SHA-256 fingerprint**; this is different from Falcon's `value_hash`.
3. **Effective scope:** assigned host group IDs, whether global, membership and host coverage at a point in time.

Source configuration version numbers, portal-side edit revisions and approval/baseline selection are distinct concepts. A *comparison result* is relative to a particular baseline, so it should not be treated as immutable property of a source version.

## Evidence and caution around Falcon IDs

CrowdStrike FalconPy API definitions expose endpoints for retrieving/updating/deleting ML exclusions by ID, and separate endpoints for IOA exclusions; IOA also has `pattern_id`, which is a detection pattern reference, not exclusion identity. Treat an API ID as an object identifier **within its tenant and exclusion family**. Do not assert cross-tenant or cross-family global uniqueness or identity persistence after delete/recreate. Confirm tenant-specific behavior via a controlled test.

Reference code:
- FalconPy ML API: https://github.com/CrowdStrike/falconpy/blob/main/src/falconpy/ml_exclusions.py
- FalconPy IOA API: https://github.com/CrowdStrike/falconpy/blob/main/src/falconpy/ioa_exclusions.py

## 1. What appears in the five DDL screenshots

### 1.1 `public.crowdstrike_exclusion` — identity

Visible columns: `exclusion_pk bigint GENERATED ALWAYS AS IDENTITY`, `cid text NOT NULL`, `kind text NOT NULL`, `exclusion_id text NOT NULL`, `first_seen_at timestamptz`, `updated_at timestamptz`. Visible checks: CID pattern, nonblank exclusion ID, a `kind` allowlist containing `sv`, `ml`, `ioa`, `certificate`. Visible keys: `PRIMARY KEY(exclusion_pk)`, `UNIQUE(cid,kind,exclusion_id)`, and `UNIQUE(exclusion_pk,cid,kind,exclusion_id)` for composite foreign-key consistency.

**Keep:** This is a sound distinction between internal identity and external Falcon ID. The four-column unique constraint is redundant from a logical uniqueness perspective but useful as an exact target for child composite foreign keys.

**Change:** Add `last_seen_at`, `deleted_detected_at`/`is_active` (or a lifecycle status), and `last_seen_ingest_id`. Do not infer deletion from a failed or partial run. Consider `CHECK (kind IN (...))` extensibility as API families evolve. The `updated_at DEFAULT now()` default does **not** automatically update on `UPDATE`; update it in application code or a trigger.

### 1.2 `public.crowdstrike_exclusion_baseline` — approved/pending definitions

Visible columns: `baseline_id`, `exclusion_pk`, `cid`, `kind`, `exclusion_id`, `exclusion_version int4`, `edit_revision int4 DEFAULT 0`, generated `version_label` (e.g. `2`, `2.1`), `parent_baseline_id`, `comment`, `value`, `applied_globally`, `host_groups jsonb`, `host_group_ids jsonb`, `attributes jsonb`, Falcon audit metadata, `exclusion_hash`, `saved_at`, `saved_by`, `source`. Visible checks include JSON shapes, hash shape, version lower bound, parent lineage and self-reference. Visible unique key `(cid,kind,exclusion_id,exclusion_version,edit_revision)` and a host-group IDs index.

**Keep:** Immutable revisions and a parent baseline link are useful; JSONB is appropriate for heterogeneous exclusion-specific attributes.

**Change:** Distinguish `source_exclusion_version` from `edit_revision` in names or documentation. Use a separate **baseline selection/approval** entity or explicit validity interval: the existence of an old baseline row does not mean it is still the selected approved baseline. Add approval metadata/status if needed, and refer to a reviewed source `observed_id` when the baseline comes from ingested data. A composite FK `(exclusion_pk, parent_baseline_id)` can enforce same-exclusion lineage if a suitable unique key exists, but a row-level CHECK alone does not prove the parent belongs to the same exclusion. Prevent parent cycles in service logic (or trigger). Be precise whether `exclusion_hash` hashes the security definition or the entire JSON including comments/metadata.

**Performance:** If querying membership using `host_group_ids @> '["id"]'::jsonb`, prefer `USING gin(host_group_ids)` rather than ordinary B-tree for that operation. Do not index every JSONB field without known queries. `jsonb_path_ops` can be chosen for containment-centric workloads; generic GIN offers broader operators.

### 1.3 `public.crowdstrike_exclusion_observed` — source snapshots/versions

Visible columns: `observed_id`, `exclusion_pk`, `cid`, `kind`, `exclusion_id`, `exclusion_version`, `value`, `applied_globally`, `host_groups jsonb`, `host_group_ids jsonb`, `attributes jsonb`, Falcon audit metadata, `exclusion_hash`, `saved_at`, `saved_by`, `source`, `baseline_status`, `changes_vs_baseline jsonb`, `compared_baseline_id`. Visible unique `(cid,kind,exclusion_id,exclusion_version)` and an index on `(exclusion_pk,exclusion_version DESC)`.

**Keep:** Excellent place for immutable distinct source configurations. Preserve `UNIQUE(exclusion_pk, exclusion_version)` too if you frequently use FK joins via internal PK; current natural-key version uniqueness also works with identity FKs.

**Change:** Add `first_seen_ingest_id`, `last_seen_ingest_id` or an observation linking table, as well as `normalization_version`. Do not create a new version for an unchanged ingestion; update last-seen observation metadata separately. A complete raw API JSON can be kept separately or in a `raw_definition jsonb` column as needed. Strongly consider removing `baseline_status`, `changes_vs_baseline`, `compared_baseline_id` from immutable historical rows and placing them in a comparison table, because comparison changes when the *baseline* changes without a new Falcon version. If retained for UI speed, explicitly treat them as a **recomputable latest-comparison cache**, not historical truth.

### 1.4 `public.crowdstrike_exclusion_usage` — one-row current scope summary

Visible columns include `exclusion_pk`, `cid`, `kind`, `exclusion_id`, `observed_at`, `lookup_status`, `lookup_error`, `applied_globally`, `host_count`, `host_group_ids jsonb`, `group_count`, `last_seen`, `updated_at`, `source`, `comment`. Checks include non-negative counts and status values such as `observed`, `empty`, `partial`, `error`, `not_run`, `global` (verify actual accepted values in live schema). Identity FK references the master exclusion table.

**Keep:** This is a useful **materialized current-state summary**. It is not a historical snapshot unless you store multiple rows per exclusion/time.

**Change:** Add `scope_observation_id` or `ingest_id`, `coverage_method`, and scope computation status. `host_count` should distinguish *count of distinct hosts found* from *group membership sum*, especially if groups overlap. `applied_globally` should not be inferred from a JSON array being empty. Expose `partial` and `error` to UI to avoid presenting incomplete host coverage as accurate. If scope history matters, add a separate immutable `scope_snapshot` table.

### 1.5 `public.crowdstrike_exclusion_usage_host` — current affected device inventory

Visible columns include `exclusion_pk`, `device_id`, `hostname`, `platform_name`, `os_version`, `host_type`, `local_ip`, `external_ip`, `tags jsonb`, `domain`, `reduced_functionality_mode`, `host_group_ids jsonb`, `first_seen`, `last_seen`, `assigned_policy_id`, `applied bool`, `applied_at`; composite PK `(exclusion_pk,device_id)`, index on `device_id`, and FK `exclusion_pk` to usage (appears to use `ON DELETE CASCADE`).

**Keep:** Composite PK fits an exclusion/device *current projection*.

**Change:** It cannot capture device membership history on its own. Create immutable membership snapshots **only when required** by audit or trend use cases; alternatively track changes (add/remove) and periodic checkpoints. Consider factoring device metadata into a `falcon_device` or device-snapshot table if the same detailed host fields are repeated many times across exclusions. Do not cascade-delete historical snapshots or proof of coverage merely because a current usage row was removed. `applied` must be documented carefully: does it mean observed policy state, inferred assignment eligibility, or actually confirmed local enforcement? Do not overstate host coverage from group membership alone.

## 2. Highest-priority design fixes, ranked

| Priority | Change | Why |
|---|---|---|
| P0 | Explicit successful/complete ingest runs per CID + exclusion family | Prevent accidental mass deletions when API pagination/permission failures occur |
| P0 | Preserve `exclusion_pk` lifecycle, never merge IDs by fingerprint | Clear audit identity, predictable version-1 on recreation |
| P0 | Store baseline selection/approval distinctly from baseline revisions | Clarifies which baseline is currently authoritative |
| P0 | Make comparison specific to `(observed_id, baseline_id, comparator_version)` | Comparing source against a newly promoted baseline changes the result |
| P1 | Add optional `possible_recreation` relationship | Connect equivalent definitions without corrupting object identity |
| P1 | Distinguish current host scope from historical scope | Effective coverage can change with no exclusion definition edit |
| P1 | Normalize host-group IDs as sorted distinct identifiers before hashing | Stable comparison independent of order or API enrichment |
| P1 | Add GIN where JSONB containment is an actual query pattern | Avoid ineffective/large B-tree JSONB index strategy |
| P2 | Separate device metadata storage from per-exclusion affected-host mapping | Reduce repeated host data if many exclusions target same hosts |
| P2 | Add version/hash normalization algorithm version | Allows safe recomputation and future comparator upgrades |

## 3. Deletion and recreation: exact rules

Example:

- Falcon object `AAA111` (CID 1, ML) appears with definition hash `H1`, observed v1.
- `AAA111` changes groups, definition hash `H2`, observed v2.
- A complete ML ingest no longer returns `AAA111`; mark its identity inactive/deleted, preserve v1 and v2.
- Another complete ingest sees Falcon object `BBB222` with definition hash `H1` and the same host group IDs.
- Create `BBB222` as a new identity, **observed version 1**. Mark as *added* relative to baseline/current set; optionally propose a link `AAA111 -> BBB222`, reason `same_canonical_security_definition`, status `possible_recreation`.
- Never automatically transfer approval from `AAA111` to `BBB222`. A reviewer may approve as replacement, reject, or approve as independent.

A fingerprint match is **evidence of equivalence, not proof of same operational intent or causal recreation**. Multiple identical exclusions or temporal gaps can make one-to-one pairing ambiguous. If source audit events are available, use them to increase confidence.

**Two separate fingerprints (optional):** `security_hash` includes effective rule configuration and assigned group IDs / global flag. `rule_hash` excludes scope assignments and compares matching logic only. Neither includes `id`, retrieval timestamps, or mutable audit fields. Store hashes with an algorithm/canonicalization version. For IOA, include detection pattern references and regex fields in the security definition (e.g. pattern_id, cl_regex, ifn_regex, parent/grandparent expression fields); do not use `pattern_id` as the source object ID.

## 4. Version semantics and baseline promotion

Recommended:

- **Observed version:** increases only when the canonicalized source definition for **the same `(cid,kind,id)`** changes. If an unchanged source reappears after being previously marked absent but has the *same ID*, decide whether to record a separate lifecycle event; do not automatically increment version solely due to reappearance.
- **Baseline revision:** immutable portal decision/edited configuration; a new baseline row is created when a reviewer approves or edits a new candidate. Keep a pointer to the selected baseline, not just a list of old rows.
- **Portal edit revision:** increments for edits to the chosen source-derived baseline, if that is the intended UI semantics; avoid conveying that a Falcon source edit has occurred.
- **Comparison:** `observed_id` against `baseline_id` produces status, changed paths, computed_at and comparator version. Re-evaluate if the baseline changes.
- **Recreation:** new external ID => new internal exclusion => new observed version sequence starting at 1; optional relationship with an earlier exclusion.

Potential ambiguity in existing generated `version_label`: `2.1` can be misunderstood as Falcon source version 2.1. Consider separate UI labels such as `source v2 · baseline edit 1`, or document the interpretation carefully.

### Example of comparative results

| Identity | Obs. version | Baseline | Result |
|---|---:|---|---|
| AAA111 | 1 | baseline A1 | in_sync |
| AAA111 | 2 | baseline A1 | changed (groups) |
| AAA111 | 2 | baseline A2 | in_sync after promotion |
| BBB222 | 1 | none | added; possible recreation of AAA111 v1 |

The third row is why a permanent `baseline_status` on `observed` is problematic.

## 5. Proposed supporting PostgreSQL tables (illustrative SQL)

The following are **incremental** additions, not replacements for your current tables. Adjust column names to match existing `ingest_runs` tables if you already have them.

```sql
CREATE TABLE IF NOT EXISTS crowdstrike_exclusion_ingest_run (
    ingest_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    cid text NOT NULL,
    kind text NOT NULL,
    started_at timestamptz NOT NULL DEFAULT now(),
    finished_at timestamptz,
    status text NOT NULL DEFAULT 'running'
        CHECK (status IN ('running','finished','partial','failed')),
    enumeration_complete boolean NOT NULL DEFAULT false,
    fetched_count integer CHECK (fetched_count >= 0),
    error_details jsonb,
    CHECK (NOT enumeration_complete OR status = 'finished')
);

CREATE TABLE IF NOT EXISTS crowdstrike_exclusion_relationship (
    relationship_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    old_exclusion_pk bigint NOT NULL
        REFERENCES crowdstrike_exclusion(exclusion_pk),
    new_exclusion_pk bigint NOT NULL
        REFERENCES crowdstrike_exclusion(exclusion_pk),
    relationship_type text NOT NULL
        CHECK (relationship_type IN ('possible_recreation','confirmed_replacement','related')),
    confidence text NOT NULL DEFAULT 'candidate'
        CHECK (confidence IN ('candidate','reviewed','verified')),
    matched_old_observed_id bigint
        REFERENCES crowdstrike_exclusion_observed(observed_id),
    matched_definition_hash text,
    detected_at timestamptz NOT NULL DEFAULT now(),
    reviewed_at timestamptz,
    reviewed_by text,
    comment text,
    CHECK (old_exclusion_pk <> new_exclusion_pk),
    UNIQUE (old_exclusion_pk, new_exclusion_pk, relationship_type)
);

CREATE TABLE IF NOT EXISTS crowdstrike_exclusion_comparison (
    comparison_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    observed_id bigint NOT NULL
        REFERENCES crowdstrike_exclusion_observed(observed_id),
    baseline_id bigint NOT NULL
        REFERENCES crowdstrike_exclusion_baseline(baseline_id),
    comparator_version integer NOT NULL DEFAULT 1,
    result text NOT NULL
        CHECK (result IN ('in_sync','changed','error')),
    changed_paths jsonb NOT NULL DEFAULT '[]'::jsonb
        CHECK (jsonb_typeof(changed_paths) = 'array'),
    compared_at timestamptz NOT NULL DEFAULT now(),
    UNIQUE (observed_id, baseline_id, comparator_version)
);

-- Holds the authoritative current selection for each exclusion.
CREATE TABLE IF NOT EXISTS crowdstrike_exclusion_baseline_selection (
    exclusion_pk bigint PRIMARY KEY
        REFERENCES crowdstrike_exclusion(exclusion_pk),
    baseline_id bigint NOT NULL
        REFERENCES crowdstrike_exclusion_baseline(baseline_id),
    selected_at timestamptz NOT NULL DEFAULT now(),
    selected_by text NOT NULL,
    approval_status text NOT NULL DEFAULT 'approved'
        CHECK (approval_status IN ('approved','pending','rejected'))
);
```

**Important cross-object integrity:** The basic FKs above allow a comparison or selection to accidentally join different exclusions if application code is faulty. Enforce same-exclusion relationships via composite foreign keys where possible, by adding an appropriate `UNIQUE(exclusion_pk, baseline_id)` / `UNIQUE(exclusion_pk, observed_id)` and storing `exclusion_pk` on the link table, or via a trigger. Similarly, a recreation relationship should validate that CID and kind are compatible. `CREATE TABLE IF NOT EXISTS` is not a schema migration and does not reconcile mismatched table definitions automatically.

For baseline selections with historical approvals, consider a **selection-event history** table rather than overwriting `selected_at` and `selected_by` alone.

## 6. Source and comparison normalization

1. Retrieve all exclusion IDs by family, respecting pagination and API permissions; retrieve fully enriched objects where necessary.
2. Preserve source raw JSON and API lineage (tenant, kind, ID, ingest ID, retrieved-at).
3. Produce a **typed canonical definition** with normalized field names and precise missing/null semantics.
4. Strip identity and volatile metadata from the security fingerprint, but not security-relevant fields.
5. Sort only fields that are mathematically unordered sets (e.g. distinct group IDs). Do not blindly sort *every* list; order can be meaningful in some API payloads.
6. Hash a stable JSON serialization using SHA-256 and record normalization-version.
7. Compare observed fingerprint against the previous observed version **of the same identity**; insert new version only if changed. Avoid redundant full snapshots on every ingest.
8. Separately compare observed normalized JSON against the **currently selected approved baseline** to get field-path differences; re-evaluate after promotion.
9. For new IDs, look for semantic fingerprints among removed/inactive records in same tenant/type. Record candidate relationships; do not auto-merge or auto-approve.
10. Independently evaluate host-group membership and global scope to detect changes in real endpoint coverage.

A deletion should be declared **only** after a completed authoritative enumeration for a given CID + kind. A partial result, API error, timeout, or skipped family must not cause deletions.

## 7. Host coverage and usage history

Your existing `crowdstrike_exclusion_usage` and `crowdstrike_exclusion_usage_host` can remain **current-state projections**. The distinction matters:

- The exclusion's host group ID list may remain unchanged.
- A dynamic host group could grow from 120 to 850 machines.
- The source exclusion definition version stays unchanged.
- The **scope assessment** should record a changed covered-host set/count, with timestamps and quality indicators.

Recommended initial approach: persist scope summary snapshots (`exclusion_pk`, `observed_at`/`ingest_id`, `host_count`, `group_count`, `applied_globally`, `lookup_status`, `membership_hash`, `coverage_method`). Keep full host rows only for the current projection. Add a historical membership table only if auditors need exactly which hosts were affected on past dates; alternatively store compressed snapshots or deltas with periodic checkpoints.

A simple extension:

```sql
CREATE TABLE IF NOT EXISTS crowdstrike_exclusion_scope_snapshot (
    scope_snapshot_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    exclusion_pk bigint NOT NULL
        REFERENCES crowdstrike_exclusion(exclusion_pk),
    observed_at timestamptz NOT NULL DEFAULT now(),
    ingest_id bigint REFERENCES crowdstrike_exclusion_ingest_run(ingest_id),
    applied_globally boolean NOT NULL,
    host_count integer CHECK (host_count >= 0),
    group_count integer CHECK (group_count >= 0),
    scope_status text NOT NULL
        CHECK (scope_status IN ('complete','partial','error','not_run')),
    membership_hash text,
    coverage_method text,
    details jsonb NOT NULL DEFAULT '{}'::jsonb
);
```

Store one row each time scope is actually assessed or changes, depending on audit needs. A global exclusion and a local exclusion with empty assigned groups are not automatically equivalent. Differentiate *configured targeting* from *confirmed enforcement*: group membership does not necessarily prove a rule took effect on every endpoint.

## 8. Operational and integrity concerns

- **Idempotency/concurrency:** Lock or serialize ingestion per `(cid,kind)`; upsert identity by `(cid,kind,exclusion_id)` and compare latest version transactionally. Use unique constraints to protect concurrent workers.
- **Missing permissions:** Track per-family collection status. Never assume a successful call to one endpoint implies all families were collected.
- **References:** Composite FKs containing both the internal PK and redundant CID/kind/ID are defensible for integrity, but add complexity to all writes; decide whether the extra assurance is worth it.
- **Checks:** DDL `CHECK` and FKs constrain syntax and referential integrity, but do not prove cross-row parent relationships or prevent cycles without additional logic.
- **Mutable baseline rows:** Prefer append-only baseline history and an authoritative selection pointer. Keep reviewer audit events.
- **Indexing:** B-tree on source identity/current version and selected baseline; GIN on JSONB only when containment/search is necessary. Monitor GIN size and write cost.
- **Storage:** JSONB changes in PostgreSQL typically create a new row version under MVCC; immutable snapshots per *actual definition change* are simple and auditable. Consider deltas only after measurement justifies their complexity.
- **Time:** Store all timestamps as `timestamptz`, clarify Falcon-created/modified vs portal-saved vs observed-at vs selected-at.
- **Retention:** Do not cascade-delete source-version and baseline histories when active host projections are refreshed. Keep retention rules distinct for raw ingest payloads, snapshots, and audited decisions.
- **Security:** Limit access to raw regex/path details and endpoint inventories as appropriate to banking-security systems.

## 9. Suggested migration stages

**Stage 1 (minimum viable change):** Keep existing five tables. Add lifecycle/last-seen fields, ingest completeness tracking, selected-baseline pointer, and separate comparison results. Preserve old observed versions. Standardize canonical hashes.

**Stage 2:** Introduce `crowdstrike_exclusion_relationship` for possible recreations and reviewer decisions. Implement exact-ID matching first, then advisory semantic matching.

**Stage 3:** Add historical host scope summaries and, only if justified, historical per-device memberships/deltas. Support changes in dynamic groups even when exclusion definitions are unchanged.

**Stage 4:** If portal business requirements eventually demand a stable business exception independent of Falcon IDs, add a *reviewer-managed* logical exception entity. Never infer such a logical identity automatically from matching fingerprints alone.

## 10. Acceptance test cases

- Ingest identical exclusion twice => one observed version, updated observation metadata.
- Edit same Falcon ID and group set => observed v2, change paths include scope assignment.
- Change only Falcon audit timestamp => no security-definition version increment (unless separate audit-version history requested).
- Delete source ID in a complete run => inactive identity, history preserved.
- Fail or partially paginate API => no source deletions inferred.
- Recreate same canonical settings with different ID => new identity with observed v1, optional `possible_recreation` relation, approval required.
- Recreate with same rule but different group IDs => no exact security fingerprint match, optional rule-only similarity; increased/decreased scope detection.
- Promote baseline => historic comparison results remain auditable; new comparisons reflect new baseline, no forced new source version.
- Edit portal baseline only => new baseline edit revision, no Falcon observed version increment.
- Host group membership changes while exclusion is identical => source version unchanged, scope snapshot changes.
- Multiple old/new exclusions with identical fingerprints => ambiguous candidates retained, no automatic one-to-one linking.
- Concurrent ingests attempt new version => unique/version transaction discipline prevents duplicates.
- New unknown security field appears => comparison flags field and prompts review, not silently ignores it.

## 11. Decisions worth explicitly documenting with the project team

1. Is baseline a copy of a source observed version, or can it represent a *desired* configuration that was never observed in Falcon? Your `edit_revision` suggests both.
2. What does `exclusion_version` on baseline mean when a baseline is manually edited several times and later a Falcon version changes?
3. Are source versions incremented on meaningful definition changes only, or every new ingest? Recommendation: meaningful changes only.
4. Does rejected drift mean **not approved in portal** rather than a Falcon-side rollback? Recommendation: yes, unless a separate remediation workflow exists.
5. Is `usage_host.applied` observed proof or inferred eligibility? Recommendation: document and distinguish.
6. Must the portal show exact affected hosts historically or only changes in counts? This drives storage design.
7. Which Falcon exclusion families/tenants are actually supported? Validate schemas and normalizers per kind.
8. Are exact recreations only flagged, or can a reviewer formally designate one source object as replacement for another? Recommendation: reviewer-designated relationship.

## Final verdict

The current schema's **identity → observed versions / baseline versions → scope and hosts** layout is sensible. The most significant potential design weakness is placing a baseline-relative drift status on an immutable observed version, followed by missing ingest/lifecycle completeness and missing historical host-scope capture. Address those before further complicating version numbers. **Do not merge different Falcon IDs into one version stream.** Keep both records, start new ID at version 1, and relate equivalent definitions only through explicit, reviewable relationships.
