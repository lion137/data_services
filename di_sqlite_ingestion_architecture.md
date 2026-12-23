# Data Insight — SQLite-to-staging ingestion architecture

**Design proposal | 23 December 2026**

## 1. Scope and recommendation

A vendor engine deposits one or several SQLite databases in one or several shared network folders. A Windows Task Scheduler task invokes a Python batch job. The job discovers the files, validates the snapshots, reads the source result in bounded batches (initially 100,000 rows), converts values to proper database types, and bulk-loads a shared staging area in either PostgreSQL or Microsoft SQL Server. Downstream persistence workers consume the staging data later.

Previously discussed source volumes are up to roughly 30–40 GB and 40 million rows per ingestion cycle. The actual file count, schema and performance must be measured.

**MVP:** one synchronous process, one file at a time, one writer, a permanent staging table, database-backed ingestion metadata and atomic batch commits. The original snapshots provide a replayable data source; no persistent broker (Kafka, RabbitMQ, Redis) is necessary for this specific job. Async processing and parallel writers are optional later optimizations.

The producer must:

- Account for every discovered file and all readable rows.
- Preserve duplicate source occurrences; defer business deduplication to downstream reconciliation.
- Avoid exposing an incomplete snapshot to consumers.
- Record invalid rows, unreadable files and failed batches; make failures observable.
- Recover from a job or host restart without replaying completed files.
- Wait when the previous run's staging data is still being consumed.
- Separate database, configuration, secret and source-specific concerns from the core orchestration.

The companion Python file is an implementation skeleton, not a fully connected production application. Concrete target database adapters, the actual vendor SELECT, full type mapping and production alerting remain to be implemented.

## 2. Important assumptions and open questions

| Topic | Current understanding / decision |
|---|---|
| Vendor delivery | No manifest, checksum or completion marker supplied. The application cannot prove that every intended file arrived. |
| Source identifier | Vendor confirms `path_rowid` is only numeration, not a stable unique identifier. Do not rely on it for identity or checkpoints. |
| Source shape | The supplied screenshot shows fields from a Data Insight result. Original table names, joins and types are not confirmed. |
| Destination | PostgreSQL or MSSQL; abstract persistence behind a repository contract. |
| Local copy | Preferred for predictable I/O and replay, if disk capacity, security and vendor snapshot consistency permit. Direct read may be an option for safely accessible static exports. |
| Staging consumption | Consumers already read/drain the shared staging table. They must cooperate with a publication gate or be isolated from unfinished data. |
| Rejections | Preserve valid rows and account for rejected rows. Default publication policy should block unresolved rejections or source failures until explicitly approved. |
| Scheduler | One short-lived invocation from Windows Task Scheduler rather than an always-running Windows service. |

Discuss the vendor's export schedule, file naming/replacement behavior, whether the database is closed at delivery, and the number of files expected per cycle. A stable size and modification time are only heuristics.

## 3. Technical IDs and recovery granularity

Do **not** create a UUID or hash for every source record in a separate pass.

### MVP: generated sequence during reading

Open a read-only SQLite connection and execute a trusted source SELECT. Use `cursor.fetchmany(100_000)` repeatedly on that same cursor. Assign monotonically increasing sequence numbers to each result row, including subsequently rejected rows.

The staging identity is `(file_id, source_sequence)`, where the application generates one UUID per registered input file. This identifies an occurrence within the current file attempt, not a domain-level file identity. Identical source records are retained.

Without deterministic ordering, the sequence is not safe as a restart checkpoint across executions. Instead, use **file-level restart**: when a file is interrupted, transactionally delete only that unfinished file's partial staging rows, increment its attempt number, reset its counters and read it again. Completed files remain untouched. Preserve prior attempt audit metadata and rejected rows under their attempt numbers.

### Optional: exact batch-level restart

Inspect the true source schema. An ordinary SQLite rowid table normally has an internal, unique 64-bit `rowid` distinct from the vendor's `path_rowid`. It can change if the table is rebuilt, so bind it to a verified immutable snapshot.

If the actual source query has one result row per stable indexed key, use keyset pagination:

```sql
SELECT rowid, *
FROM source_table
WHERE rowid > ?
ORDER BY rowid
LIMIT 100000;
```

Omit the lower-bound predicate for the initial query unless source IDs are guaranteed positive. For joined results use a verified unique composite locator and deterministic ordering; a single table's rowid may not identify joined result rows. Without a usable locator, an optional durable local numbered work database can support exact batch replay but costs disk space and an extra materialization pass.

For a 20-million-row file, file-level replay may be expensive. Benchmark it before deciding whether to implement the more complex checkpointing scheme.

## 4. Architecture and pipeline

```mermaid
flowchart TD
    A[Windows Task Scheduler / BAT] --> B[Python orchestration]
    B --> C[Load settings and secret provider]
    C --> D[Acquire exclusive producer lock]
    D --> E{Unfinished active run?}
    E -->|Yes| H[Resume frozen file registry]
    E -->|No| F[Wait for EMPTY stage and claim gate]
    F --> G[Discover and register files]
    G --> H
    H --> I[Prepare immutable source snapshot]
    I --> J[Read-only open, schema and integrity check, count]
    J --> K[Read batch and generate sequence]
    K --> L[Normalize and separate rejects]
    L --> M[Atomic bulk insert and batch audit]
    M --> N{More rows?}
    N -->|Yes| K
    N -->|No| O[Reconcile file]
    O --> P{More unfinished files?}
    P -->|Yes| I
    P -->|No| Q[Reconcile run]
    Q -->|Complete, publication policy met| R[Stage READY]
    Q -->|Incomplete| S[Stage BLOCKED and alert]
    R --> T[Downstream consumers drain stage]
    T --> U[Stage EMPTY]
```

### Pipeline steps

1. **Load settings and secrets.** Choose target adapter, source folders, file filter, trusted source SELECT and version of transformation rules, batch size, local work directory, logging and retry limits.
2. **Acquire exclusive ingestion ownership.** Reject or defer overlapping producer jobs. A database-backed lock is recommended even if Task Scheduler disables concurrency.
3. **Resume first; otherwise wait for empty stage.** If the active run is interrupted, recover that same run even though staging is nonempty. If a previous published run is draining, wait with bounded timeout and return a retryable status. Claim an EMPTY gate and verify the actual table is empty atomically.
4. **Discover and register files.** Enumerate configured directories, filter SQLite file extensions, deduplicate canonical paths, freeze the manifest for this run, store discovery metadata and generate file IDs. Fail if an expected folder is inaccessible or no files arrived rather than treating this as a successful empty snapshot. Do not rediscover on every restart.
5. **Prepare source snapshot.** Optionally copy to a protected local work directory. Bind the registry to a file fingerprint. Keep the work copy until the file and run no longer need replay.
6. **Validate.** Open SQLite read-only, check expected tables/columns and `PRAGMA quick_check`. Retain the same source read transaction for count and data read. Count the exact result query, including joins and filters.
7. **Read and normalize.** Iterate with one cursor and bounded fetch size. Generate sequence numbers; validate and convert each value. Separate data-specific rejects from systemic errors.
8. **Commit each batch.** Bulk insert valid rows, store rejected-row metadata, save batch audit and update counters in the same transaction. Retry only transient target failures, and resolve ambiguous commit acknowledgements by reading durable batch state.
9. **Reconcile the file.** Count staged and rejected rows independently for the current attempt, verify all expected result occurrences are accounted for, verify the bound fingerprint and batch outcomes.
10. **Proceed to other files.** If a source file fails permanently, record the error, retain valid staged data for investigation, process other available files, and block normal publication for the incomplete run. Systemic persistence or ownership failures abort the job.
11. **Finalize and publish.** Validate all registered files and totals; mark gate READY in the same transaction as the successful run transition. Otherwise leave it BLOCKED and alert. Never infer downstream deletions or self-resolutions from an incomplete snapshot.
12. **Downstream drain.** Consumers claim only READY/DRAINING data, persist it safely and remove/acknowledge it only after successful destination commit. Mark the gate EMPTY after all rows and consumer work are accounted for; retain run metadata and cleanup old local files according to policy.

## 5. Staging producer / consumer synchronization

A single-row `staging_control` table maintains the active run and gate state.

| State | Meaning |
|---|---|
| EMPTY | No prior staged data or in-flight consumption; new run may claim the slot. |
| LOADING | Current producer is writing; consumers must not read this run. |
| READY | File and run reconciliation passed and publication policy permits consumption. |
| DRAINING | Consumers are processing the published run. |
| BLOCKED | Incomplete run requires retry or authorized intervention. |

New run claim must lock the gate row and check actual staging emptiness before transition. Use existence rather than counting all rows just to detect whether stage is empty. Register the new run/manifest and claim the gate transactionally. Do not hold a long database transaction during source discovery or batch reading; recheck the gate when claiming.

On restart, first inspect the active run: LOADING/BLOCKED can be resumed where policy permits; READY/DRAINING must not be overwritten. Use a unique logical `run_key`, such as a designated scheduled cycle identifier, to prevent a retried scheduler invocation from producing an already-published run again. Define how late/changed source files are handled without overwriting an active run.

If downstream workers cannot honor the gate, use a separate private loading table and an atomic publication mechanism or change the consumers. Merely checking `COUNT(*)` is not sufficient synchronization.

The downstream claim/ack protocol must avoid double consumption or data loss. For final data in the same database, target writes, consumption audit and stage deletion can be in one transaction. If the destination is separate, require a durable acknowledgement / idempotent consumer protocol. Do not release the staging gate while work is still in flight.

## 6. Proposed database tables

Use one permanent staging table instead of creating tables during every ingestion run. Six logical tables are proposed:

- `ingestion_runs` — overall scan and status.
- `staging_control` — one shared staging slot.
- `ingestion_files` — discovered and bound SQLite snapshots.
- `ingestion_batches` — per-attempt batch metadata.
- `ingestion_rejects` — per-attempt row conversion failures.
- `di_staging` — valid typed result rows.

### Database-portable illustrative DDL

The following is a migration template, not executable verbatim. Substitute the placeholders in the respective PostgreSQL and MSSQL migrations.

| Placeholder | PostgreSQL | MSSQL |
|---|---|---|
| UTC_TIMESTAMP | TIMESTAMPTZ | DATETIME2(6), write UTC |
| SHORT_TEXT | VARCHAR(256) in UTF-8 database | NVARCHAR(256) |
| LONG_TEXT | TEXT | NVARCHAR(MAX) |

UUIDs are shown as CHAR(36) for portability. Prefer native UUID / UNIQUEIDENTIFIER if the selected database and drivers permit. Use BIGINT for total row counts and sequences. Add database-specific constraints/status checks and migration management as appropriate.

```sql
CREATE TABLE ingestion_runs (
    run_id CHAR(36) PRIMARY KEY,
    run_key VARCHAR(100) NOT NULL UNIQUE,
    query_version VARCHAR(64) NOT NULL,
    status VARCHAR(32) NOT NULL,
    expected_files INT NOT NULL,
    expected_rows BIGINT,
    inserted_rows BIGINT NOT NULL DEFAULT 0,
    rejected_rows BIGINT NOT NULL DEFAULT 0,
    started_at UTC_TIMESTAMP NOT NULL,
    completed_at UTC_TIMESTAMP,
    error_message LONG_TEXT
);

CREATE TABLE staging_control (
    slot_id INT PRIMARY KEY CHECK (slot_id = 1),
    state VARCHAR(20) NOT NULL,
    active_run_id CHAR(36),
    updated_at UTC_TIMESTAMP NOT NULL,
    FOREIGN KEY (active_run_id) REFERENCES ingestion_runs(run_id)
);

CREATE TABLE ingestion_files (
    file_id CHAR(36) PRIMARY KEY,
    run_id CHAR(36) NOT NULL,
    source_path LONG_TEXT NOT NULL,
    local_path LONG_TEXT,
    discovered_size BIGINT,
    discovered_mtime_ns BIGINT,
    file_size_bytes BIGINT,
    file_sha256 CHAR(64),
    status VARCHAR(32) NOT NULL,
    attempt_no INT NOT NULL DEFAULT 0,
    expected_rows BIGINT,
    inserted_rows BIGINT NOT NULL DEFAULT 0,
    rejected_rows BIGINT NOT NULL DEFAULT 0,
    started_at UTC_TIMESTAMP,
    completed_at UTC_TIMESTAMP,
    error_message LONG_TEXT,
    FOREIGN KEY (run_id) REFERENCES ingestion_runs(run_id)
);

CREATE TABLE ingestion_batches (
    file_id CHAR(36) NOT NULL,
    attempt_no INT NOT NULL,
    batch_no INT NOT NULL,
    first_sequence BIGINT NOT NULL,
    last_sequence BIGINT NOT NULL,
    rows_read INT NOT NULL,
    rows_inserted INT NOT NULL,
    rows_rejected INT NOT NULL,
    status VARCHAR(32) NOT NULL,
    retry_count INT NOT NULL DEFAULT 0,
    error_message LONG_TEXT,
    completed_at UTC_TIMESTAMP,
    PRIMARY KEY (file_id, attempt_no, batch_no),
    FOREIGN KEY (file_id) REFERENCES ingestion_files(file_id)
);

CREATE TABLE ingestion_rejects (
    file_id CHAR(36) NOT NULL,
    attempt_no INT NOT NULL,
    source_sequence BIGINT NOT NULL,
    error_code VARCHAR(64) NOT NULL,
    error_message LONG_TEXT,
    raw_record LONG_TEXT,
    PRIMARY KEY (file_id, attempt_no, source_sequence),
    FOREIGN KEY (file_id) REFERENCES ingestion_files(file_id)
);

CREATE TABLE di_staging (
    file_id CHAR(36) NOT NULL,
    source_sequence BIGINT NOT NULL,
    path_rowid BIGINT,
    path_id BIGINT,
    full_path LONG_TEXT,
    dfs LONG_TEXT,
    directory_structure LONG_TEXT,
    document_name LONG_TEXT,
    extension VARCHAR(64),
    size_in_kb DECIMAL(20, 3),
    created_date UTC_TIMESTAMP,
    modified_date UTC_TIMESTAMP,
    accessed_date UTC_TIMESTAMP,
    creator_name SHORT_TEXT,
    creator_login SHORT_TEXT,
    owner_name SHORT_TEXT,
    owner_login SHORT_TEXT,
    modifier_name SHORT_TEXT,
    modifier_login SHORT_TEXT,
    accessor_name SHORT_TEXT,
    accessor_login SHORT_TEXT,
    is_sensitive SMALLINT CHECK (is_sensitive IN (0, 1)),
    labels_label_name LONG_TEXT,
    labels_label_value_name LONG_TEXT,
    tags_name LONG_TEXT,
    PRIMARY KEY (file_id, source_sequence),
    FOREIGN KEY (file_id) REFERENCES ingestion_files(file_id)
);

CREATE INDEX ix_ingestion_files_run ON ingestion_files(run_id);
```

Initialize staging_control with one row: slot_id=1, state='EMPTY', active_run_id=NULL and a UTC timestamp. Ensure migrations initialize it exactly once.

The supplied screenshot also shows vendor column names such as Path_ID, Full_Path, Size_in_KB, Created_Date and issensitive. Map these explicitly to target snake_case fields rather than assuming exact matching. The proposed column lengths/precision and UTC date representation are provisional; confirm actual vendor formats, timezone, null semantics and maximum observed lengths. Avoid silently truncating data or casting invalid values to NULL. Unicode is important for paths and owner/user names. Avoid unnecessary staging secondary indexes until measurements justify them.

Retaining full rejected rows may expose sensitive paths, labels and user identifiers. By default capture the failure code and locator with limited details; retain original raw values only if approved, access-controlled and subject to retention rules.

## 7. Persistence interface and transactions

The Python core depends on a repository protocol, not arbitrary SQL or driver details. The accompanying Python module declares the repository operations. Implement them for the selected database.

| Operation | PostgreSQL | MSSQL |
|---|---|---|
| Driver | psycopg | pyodbc |
| Bulk write | COPY (inside transaction) | Approved bulk-copy path or fast_executemany within transaction |
| Producer lock | pg_try_advisory_lock | sp_getapplock, Session ownership |
| Gate row lock | SELECT ... FOR UPDATE | UPDLOCK and appropriate isolation |
| Reconciliation count | COUNT(*) | COUNT_BIG(*) |

Hold a dedicated, active lock session during the job; losing the lock must abort further writes. A production adapter must prevent stale writers after ownership loss (same-session transactional ownership checks or fencing when using other connections). Task Scheduler's no-overlap setting is additional protection, not the database protocol.

### Atomic batch commit

```text
BEGIN TRANSACTION
  Verify current run/file attempt and producer ownership
  Check whether this (file_id, attempt_no, batch_no) is committed
  Bulk insert accepted rows
  Persist rejected rows
  Record committed batch metadata and exact accepted/rejected counts
  Update file counters
COMMIT
```

On an error, roll back and record failed attempt details in a separate transaction. If COMMIT acknowledgement is lost, reconnect under safe ownership and check the unique batch record before deciding whether to retry. Do not use partial inserts with independent commits unless they are represented as separate durable units.

File-level replay resets partial staging rows transactionally before beginning the next attempt; previously completed files remain untouched.

### Reconciliation before publication

For each file, use the same SELECT for expected count and actual read. Verify:

```text
expected_rows = scanned_rows
expected_rows = actual_staged_rows + current_attempt_rejected_rows
sum(committed_batches.rows_read) = scanned_rows
sum(committed_batches.rows_inserted) = actual_staged_rows
sum(committed_batches.rows_rejected) = current_attempt_rejected_rows
```

Also verify unique occurrence keys, no overlap between accepted/rejected sequences, contiguous sequence accounting, no unresolved batch failures, the bound snapshot fingerprint and the agreed query version. Counts alone cannot prove content correctness or that all vendor files were delivered. Reconcile independently against the staging table while consumers are still gated out.

A run marked READY is staged successfully; downstream consumption is a different lifecycle. Preserve the final ingestion counts even after stage rows are drained.

## 8. Source validation and snapshot preparation

- Use standard Python sqlite3 (read-only URI mode; ordinary sqlite3.connect with a missing path can create a database unintentionally).
- Inspect sqlite_schema and PRAGMA table_info for source shape. Validate the required projection even when zero rows are returned.
- Run PRAGMA quick_check on each new snapshot and benchmark the cost. Use PRAGMA integrity_check for deeper inspection or stricter policy.
- Prefer local copies if permitted. Copy to a temporary file, verify size and source stability, generate SHA-256 while copying, and atomically rename only when complete.
- Save your own SHA-256 as snapshot identity, not proof of vendor correctness. Verify before replay and ensure the source does not change while reading.
- Do not copy a live SQLite database using normal file copy; WAL/journal state may be necessary. Ask the vendor for a consistent closed export, or use a vendor-approved SQLite backup mechanism. The example code rejects sidecars conservatively instead of deleting them.
- Use UNC paths, not interactive mapped drive letters, for Windows scheduled tasks. Test read-only SQLite opening and share locking behavior if choosing direct network reads; the example opener deliberately defers direct Windows UNC support until tested.
- Protect copies and rejected data according to corporate security requirements, monitor local disk capacity and retain source snapshots until recovery is no longer needed.

If the vendor cannot prove readiness, stable size/mtime, fingerprint and SQLite checks reduce risk but cannot establish full scan completeness. For an empty discovery list, missing folder or source replacement, alert and do not publish an empty successful scan.

## 9. Failure handling

| Failure | Handling |
|---|---|
| Stage contains prior published data | Wait with configurable timeout; return retryable scheduler result. |
| SQLite file unavailable / still changing | Retry with backoff or record a blocked input; do not silently skip. |
| SQLite corruption / schema mismatch | Record file failure, alert, preserve original, process remaining files. Request replacement or attempt isolated salvage; do not present salvage as a complete authoritative snapshot. |
| Invalid individual row | Capture rejection and continue the batch. Keep source sequence and error reason. |
| Row-specific bulk failure | If Python validation missed it, isolate by splitting the failing batch. Roll back failed writes; commit sub-batches only with their own durable accounting or within an appropriate recoverable transaction. |
| Target DB outage or lost lock | Abort/retry with bounded backoff; never classify systemic DB errors as bad source rows. |
| Crash during a file | Resume active run, replay only unfinished file. |
| Crash after batch COMMIT | Read durable batch status if replaying batch; whole-file attempt reset is also safe while unpublished. |
| Incomplete run | Retain stage in BLOCKED state; alert and explicitly recover/replace before publication. |
| Alert delivery failure | Log and retry separately; don't relabel a successfully committed batch as failed. |

Physical corruption is distinct from a single malformed value. SQLite .recover can salvage some data from a separate copy, but may miss rows or resurrect deleted records; this is an exceptional, explicitly flagged operation.

## 10. Python project organization and configuration

The companion file deliberately groups the suggested interfaces and core logic into one module. A later production package can be split into:

```text
di_ingestion/
  main.py
  config.py
  discovery.py
  sqlite_reader.py
  normalizer.py
  ingestion.py
  exceptions.py
  persistence/
    base.py
    postgres.py
    mssql.py
  migrations/
    postgres/
    mssql/
  tests/
  requirements.txt
  run_ingestion.bat
```

The Python standard library is sufficient for source reads and orchestration. Use a database-specific bulk writer, optionally SQLAlchemy for ordinary metadata operations. Define a secret provider interface with an environment implementation and later a Vault implementation. Fetch credentials under the scheduled service account's approved identity, and do not log secrets.

| Configuration key | Example / description |
|---|---|
| SOURCE_DIRECTORIES | Windows path-list separated by semicolons, UNC directories |
| COPY_TO_LOCAL | true, if approved |
| LOCAL_WORK_DIRECTORY | D:/di_ingestion/work |
| SOURCE_QUERY | Trusted actual source SELECT |
| QUERY_VERSION | Stable version for query and mapping |
| DB_ENGINE | postgres or mssql |
| DB_CONNECTION_STRING | Environment or Vault |
| BATCH_SIZE | 100000, benchmark and also bound memory by bytes |
| FILE_STABILITY_SECONDS | 30 (heuristic; tune) |
| RETRY_COUNT | 5 in adapter, configurable policy |
| STAGE_WAIT_SECONDS | 60 |
| STAGE_WAIT_TIMEOUT_SECONDS | 3600 |
| RETAIN_RAW_REJECTS | false unless approved |

Use Python logging with run_id, file_id, attempt_no and batch_no; redact sensitive content in logs. Provide alerts on permanent source failures, exhausted retries, unexpected absence, blocked runs and stage wait timeouts.

## 11. Windows Task Scheduler

Once a concrete composition root exists, the scheduled BAT file can be:

```batch
@echo off
cd /d C:\apps\di_ingestion
.venv\Scripts\python.exe -m main
exit /b %ERRORLEVEL%
```

- Run under a dedicated service account with the appropriate UNC share, local directory and database permissions.
- Run whether or not a user is logged in; configure the scheduler settings/credential handling accordingly.
- Do not start a new instance while a previous invocation is running.
- Set an appropriate maximum run time and retry policy, accounting for large files.
- Return 0 for successfully published/already published, nonzero for failure; distinguish stage-busy (e.g. 2) for the monitoring/retry wrapper.
- Use bounded waiting within the job and allow Task Scheduler to reinvoke it rather than running an endless loop.
- The supplied Python skeleton requires real adapters and a composition root; the BAT above is an example of the eventual deployment entry point, not yet a standalone runnable job.

## 12. Implementation sequence and acceptance tests

1. Inspect actual SQLite tables/joins, data types, source query and possible native row locators.
2. Confirm source delivery readiness, snapshot ownership, local disk capacity and retention.
3. Select target database; translate migrations and implement the gate and ingestion repository.
4. Agree the downstream publication/drain protocol; test the transition and race conditions.
5. Implement explicit row normalization/schema validation and target bulk writing.
6. Add bounded retries, atomic batch commits and source-level restart.
7. Add independent reconciliation and alerts. Ensure incomplete snapshots cannot trigger downstream self-resolution/deletion.
8. Add scheduler/configuration/secret integration and test under the actual Windows service account.
9. Load-test with realistic batch payloads, transaction log/WAL use and storage requirements.
10. Decide whether exact batch checkpointing or bounded read/write pipelining is worth the extra complexity.

Test scenarios:

- Multiple files with identical rows and nonunique vendor path_rowid.
- File contains zero rows; verify whether the domain permits it.
- Delayed file, missing folder, malformed database, schema change, sidecar present.
- Invalid value, oversized path, unsupported date, NULL versus empty string.
- SQL failure halfway through a bulk batch and lost COMMIT acknowledgement.
- Process termination after several batches, after file completion and before run publication.
- Concurrent scheduler invocation and producer lock loss.
- Previous run still draining, gate says EMPTY but rows exist, consumers attempting to read LOADING.
- File fingerprint changes before retry; prevent mixing different file versions.
- Reconcile actual database counts and verify duplicate/missing sequence detection.
- Secure cleanup of work copies/rejected rows after the agreed retention period.

## 13. References

- SQLite documentation — Rowid tables: https://sqlite.org/rowidtable.html
- SQLite documentation — PRAGMA quick_check and integrity_check: https://sqlite.org/pragma.html
- SQLite documentation — How to corrupt an SQLite database file: https://sqlite.org/howtocorrupt.html
- SQLite documentation — WAL: https://sqlite.org/wal.html
- SQLite documentation — Recovery: https://sqlite.org/recovery.html
- PostgreSQL documentation — Advisory locks: https://www.postgresql.org/docs/current/explicit-locking.html#ADVISORY-LOCKS
- SQL Server documentation — sp_getapplock: https://learn.microsoft.com/sql/relational-databases/system-stored-procedures/sp-getapplock-transact-sql

**Conclusion:** Use SQL to store both staged data and durable ingestion state; let the synchronous Python job orchestrate reading, validation and retry. Generate technical IDs during ingestion. Begin with file-level replay unless the actual source schema offers a reliable locator. Protect the shared staging surface with an explicit producer/consumer protocol. The outstanding risks are vendor snapshot completeness, source schema and consumer cooperation.
