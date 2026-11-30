# Data at Rest — SQLite to SQL Server ingestion optimization

## 1. Executive summary

The existing ingestion job orchestrates an immutable Data Insight SQLite snapshot import into SQL Server, with parsing, staging, deduplication, retries, leases and checkpoint-based recovery. The proposed optimization is to reconcile narrow record identities before transferring full records.

**Recommendation:** use bounded batches of source row identifiers and computed hashes, SQL Server-side reconciliation against an indexed target, and the existing full-record staging/persistence path for records requiring insertion or update. Keep the existing full ingestion path as a baseline and fallback. Do not introduce pandas or parallel writers initially.

The SQLite snapshots do not contain a precomputed hash column. This means every incoming identity must be read and hashed, but it does not prevent narrow reconciliation. Retaining source row identifiers eliminates the need for a source hash index or modifying the immutable snapshot.

This optimization is most valuable when a large proportion of incoming records already exist unchanged. If only a small fraction are duplicates and nearly all records are new, conventional full staging may be faster. The original discussion used both interpretations of duplicate rate; measure the actual overlap before enabling the optimization by default.

## 2. Current architecture and asynchronous execution

Based on the supplied screenshots of `data_at_rest/jobs/import_data.py`:

```mermaid
flowchart TD
    A[main: CLI arguments and settings] --> B[asyncio.run: run coroutine]
    B --> C[import_once]
    C --> D[DiConnectorContainer]
    C --> E[PersistenceContainer async context]
    D --> F[connector.run with ingestion store]
    E --> F
    F --> G[SQLite read, parse, stage and persist]
    F --> H[RunSummary or exception]
    H --> I[Alert and exit code, or restart]
```

The reader, parser, staging SQL, deduplication rules and transaction boundaries are not visible in the screenshots. Their internals must be reviewed before modifying production behavior.

### `asyncio.run`, `await` and `partial`

The entry point is effectively:

```python
raise SystemExit(
    asyncio.run(
        run(args, partial(import_once, args, settings), alerter)
    )
)
```

`asyncio.run()` runs the coroutine in an event loop and closes that loop when finished. `SystemExit` propagates the result to the scheduler or OS. `partial(import_once, args, settings)` binds arguments without executing the function. Its behavior here is roughly equivalent to:

```python
async def importer():
    return await import_once(args, settings)
```

The `run()` function receives an injected zero-argument callable returning an awaitable `RunSummary`. This makes retries and unit tests straightforward. It also accepts an injected sleep callable, so tests need not actually wait.

`async with PersistenceContainer(settings)` invokes asynchronous resource entry and cleanup. The connector receives the ingestion store rather than directly constructing the SQL Server connection.

An asynchronous API does not imply concurrent ingestion. For example:

```python
rows = await reader.read_batch()
parsed = parse_rows(rows)
await store.write_batch(parsed)
```

is sequential. Other tasks can run only while an operation genuinely yields control. Synchronous SQLite access, synchronous ODBC calls and CPU-heavy normalization can block the loop unless executed appropriately in workers. Inspect the actual drivers and connector implementation before assuming overlap.

### Reliability behavior visible in the job

| Setting | Default |
|---|---:|
| Operation retry attempts | 5 |
| Lease duration | 300 seconds |
| Maximum whole-run restarts | 3 |
| Default restart delay | 330 seconds (lease + 30) |
| Maximum importer invocations | 4 |

`TransientFailure` triggers a whole-import restart after operation retries are exhausted. Other exceptions lead to failure reporting. Successful runs return 0; failed runs return 1. Resume correctness depends on the unseen checkpoint implementation. The job also logs SHA-256 snapshot fingerprint verification; check whether each restart rereads the entire source. Do not weaken immutable-source validation merely to avoid this cost.

Alert delivery should be isolated from ingestion outcome so that an alert failure does not turn a committed import into an apparent ingestion failure. Validate restart delays and preserve cancellation semantics.

## 3. What changes without a source hash column?

Previously, the suggested source query was `SELECT row_id, row_hash FROM source_records`. That is not possible with the current source schema.

Instead:

```sql
SELECT rowid, identity_col_1, identity_col_2, identity_col_3
FROM source_records
WHERE rowid > ?
ORDER BY rowid
LIMIT ?;
```

Use a stable indexed primary key instead of `rowid` where appropriate. SQLite WITHOUT ROWID tables do not have a rowid; composite keys require a corresponding locator and keyset pagination. The example assumes an ordinary rowid table and an immutable snapshot. The initial cursor should be NULL/no lower bound unless the schema guarantees positive IDs.

Calculate the hash in Python using the same canonical representation as the target. Send the locator and hash to SQL Server. Retrieve full records by locator only when required.

Important consequences:

- Every source identity must be processed, including duplicates. Hash generation is an additional CPU cost unless the current parser already calculates the hash.
- A narrow SQLite projection reduces Python object creation and marshaling, but may still scan the same physical table pages as a full projection if no covering index exists.
- SHA-256 hashes are 32 bytes in binary form; avoid hexadecimal where compatible with the existing schema.
- A second source read may be expensive for many scattered rows, especially on slow storage. Benchmark it.
- No permanent index or hash column needs to be added to the supplied immutable snapshot.
- Do not use Python's built-in `hash()` for persisted identities.

## 4. Correctness contract: identity versus content

Establish what the existing three-column hash means before implementing any filtering.

| Target match | Correct action |
|---|---|
| Identity absent | Insert candidate |
| Identity present and data unchanged | Skip full payload, but preserve required snapshot membership/audit |
| Identity present and relevant data changed | Update/version candidate if supported |
| Identity absent from incoming complete snapshot | Potential deletion or membership removal, only after complete successful reconciliation |

An identity hash alone cannot detect changes to non-identity fields. If the application stores immutable identities and ignores non-key changes by design, it is sufficient. Otherwise compare a content hash or another trustworthy change indicator. Without a source content hash or change indicator, detecting arbitrary changes requires reading the relevant source columns for every row; a three-column-only first pass cannot safely skip those rows.

Define canonicalization explicitly: field order, types, Unicode normalization, case sensitivity, path semantics, whitespace, NULL versus empty string, serialization and encoding. Do not silently change the current identity algorithm. A new hash format requires a migration or versioned compatibility plan. Include scope (for example source system or tenant) in the identity or join predicate if the existing uniqueness contract requires it. SHA-256 collisions are extraordinarily unlikely, but retain/check the natural key if exact collision-proof semantics are required.

Example only, NOT a replacement for the existing algorithm:

```python
import hashlib
import json

def identity_hash(a: str | None, b: str | None, c: str | None) -> bytes:
    # Assumes the agreed domain is strings or NULL and exact case/spacing.
    payload = json.dumps(
        [a, b, c], ensure_ascii=False, separators=(',', ':')
    ).encode('utf-8')
    return hashlib.sha256(payload).digest()
```

Use golden test vectors to prove that source and target hashes match, including NULL, Unicode and separator-like characters. If SQL Server already stores a hash, verify its algorithm, encoding, data type and index. If it does not, backfill it once in controlled batches or compare the indexed natural key directly. Benchmark direct three-column comparison too, particularly if the keys are short.

## 5. Architecture options

| Option | Benefits | Tradeoffs |
|---|---|---|
| A. Existing full staging | One source pass; simple; handles full payload | Transfers and stages every record |
| B. Python set subtraction | Simple prototype; low target write activity | Reads target hashes over network; memory; second source pass; locator mapping |
| C. SQL Server hash-only staging | Narrow transfer; indexed server-side comparison; scalable as target grows | Extra phase and checkpoint design; source re-fetch |

### Python set alternative

For a bounded input, build `set[bytes]` from SQLite identities and subtract streamed SQL Server hashes with `difference_update`. If the source contains one million distinct binary SHA-256 hashes, raw digest data is 32 MB; actual CPython set memory may be around 100 MB or more, and peak RSS can be substantially higher with driver buffers and locator mappings. Hex strings consume more memory. Measure RSS rather than relying on estimates. No pandas is necessary.

Without a source hash column, a set of hashes alone is insufficient to retrieve full rows efficiently: either store a hash-to-locator mapping (extra memory; duplicate locators require a policy), or rescan and rehash source rows. Scanning the entire historical SQL Server target also becomes expensive as it grows. Scope the target query where possible. Do not use this as the default production architecture for an unbounded target.

### Recommended option C: bounded hash-only staging

```mermaid
flowchart TD
    A[Immutable SQLite snapshot] --> B[Read bounded batch: source ID and identity columns]
    B --> C[Normalize identity and calculate SHA-256]
    C --> D[Bulk write narrow SQL Server staging batch]
    D --> E[Indexed target reconciliation]
    E --> F[Persist candidate decisions and snapshot membership if required]
    F --> G[Read candidate full records by SQLite source ID]
    G --> H[Existing parser and full-record staging]
    H --> I[Atomic idempotent target write and checkpoint]
    I --> J{More source rows?}
    J -->|Yes| B
    J -->|No| K[Validate totals, finalize snapshot, alert]
```

Prefer processing a bounded batch end-to-end over accumulating a million or forty million hashes before writing. A starting batch size of 50,000–100,000 is a hypothesis, not a measured optimum. Bound by bytes as well as row count if payloads vary.

For snapshot-wide deletion detection, durable membership staging or a complete manifest of incoming identities may still be necessary. A per-batch scratch table alone cannot establish that an identity was absent from the whole snapshot.

## 6. Illustrative SQL Server schema and reconciliation

Adapt names and data types to actual DDL. This example assumes a BIGINT source locator, UUID run/input IDs, and a binary SHA-256 target identity. It assumes identity matches can safely skip full data. It is not a ready-to-run migration.

```sql
CREATE TABLE dbo.ingest_identity_stage (
    run_id UNIQUEIDENTIFIER NOT NULL,
    input_id UNIQUEIDENTIFIER NOT NULL,
    batch_id BIGINT NOT NULL,
    source_row_id BIGINT NOT NULL,
    identity_hash BINARY(32) NOT NULL,
    CONSTRAINT PK_ingest_identity_stage PRIMARY KEY
        (run_id, input_id, batch_id, source_row_id)
);

CREATE INDEX IX_ingest_identity_stage_hash
ON dbo.ingest_identity_stage
    (run_id, input_id, batch_id, identity_hash, source_row_id);

-- Only use UNIQUE if the domain requires globally unique hashes.
CREATE INDEX IX_target_identity_hash
ON dbo.target_records(identity_hash);
```

If target uniqueness is scoped, index and join on scope plus hash. Use a composite unique constraint/index where the domain permits it to enforce idempotency.

```sql
;WITH ranked AS (
    SELECT source_row_id, identity_hash,
           ROW_NUMBER() OVER (
               PARTITION BY identity_hash ORDER BY source_row_id
           ) AS rn
    FROM dbo.ingest_identity_stage
    WHERE run_id = @run_id
      AND input_id = @input_id
      AND batch_id = @batch_id
)
SELECT s.source_row_id, s.identity_hash
FROM ranked AS s
WHERE s.rn = 1
  AND NOT EXISTS (
      SELECT 1 FROM dbo.target_records AS t
      WHERE t.identity_hash = s.identity_hash
  )
ORDER BY s.source_row_id;
```

The `ROW_NUMBER()` example deliberately keeps the lowest source ID per identity within a batch. Use it only if duplicates are semantically interchangeable or this is the agreed policy. A malformed first row, conflicting metadata or valid distinct occurrences may require a different policy. Across batches, final target uniqueness and the agreed conflict rules remain essential. Preserve membership separately where required. `NOT EXISTS` is a candidate selection, not a concurrency guarantee; final writes must be safe if another writer inserts the same key between selection and commit.

Use the existing bulk transport if it performs well; benchmark driver bulk operations, `fast_executemany` where compatible, or approved bulk-copy methods. Avoid one SQL call per hash. Review actual execution plans, index seeks/scans, transaction log usage and blocking. An index is not automatically beneficial if its maintenance outweighs the workload benefit.

## 7. Fetching full records from SQLite

For small candidate sets, use parameterized `IN` queries in chunks below the runtime bind-variable limit. For larger sets, consider a connection-local temporary table:

```sql
CREATE TEMP TABLE candidate_ids (
    source_row_id INTEGER PRIMARY KEY
);

SELECT s.rowid AS source_row_id, s.*
FROM candidate_ids AS c
JOIN source_records AS s ON s.rowid = c.source_row_id
ORDER BY s.rowid;
```

Populate via parameterized `executemany` and clear/reuse per batch. A read-only main database can generally use temp tables, but a connection configured with `PRAGMA query_only=ON` can prohibit temp writes. Use the same connection for the temporary table and join. Verify with `EXPLAIN QUERY PLAN` that SQLite uses efficient locator lookups. Do not mutate the source file. Sorting IDs may improve locality. If most rows are candidates, use the conventional sequential full read instead of many random lookups.

## 8. Proposed Python interfaces and algorithm

Keep `jobs/import_data.py` substantially unchanged. Add the optimization behind existing DI connector and persistence interfaces. Names are illustrative:

```python
# Source port
reader.read_identity_batch(after_cursor, limit)
reader.read_records_by_ids(source_ids)

# Persistence port
store.stage_identities(run_id, input_id, batch_id, identities)
store.find_candidates(run_id, input_id, batch_id)
store.commit_batch(run_id, input_id, batch_id, records, next_cursor, stats)
```

Conceptual orchestration (not drop-in code):

```python
async def ingest_input(reader, store, context, batch_size):
    cursor = await store.load_checkpoint(context)
    while True:
        batch = await reader.read_identity_batch(cursor, batch_size)
        if not batch:
            break
        next_cursor = batch[-1].source_row_id
        batch_id = stable_batch_id(context, cursor, next_cursor)

        # Must use the existing canonicalization and rejection policy.
        identities, identity_rejects = normalize_and_hash(batch)
        await store.stage_identities(context, batch_id, identities)
        candidates = await store.find_candidates(context, batch_id)

        full_rows = await reader.read_records_by_ids(candidates)
        records, payload_rejects = parse_and_validate(full_rows)

        # Atomically persist effects, counts, membership and checkpoint.
        await store.commit_batch(
            context, batch_id, records, next_cursor,
            stats=build_stats(batch, candidates, identity_rejects,
                              payload_rejects),
        )
        cursor = next_cursor
```

The example omits concrete driver calls, lease fencing, rejection persistence and context-specific retry handling. The implementation must account for all rows, even those skipped, malformed, or duplicated, and must not weaken validation if the current reject policy requires checking every full row. An identity-only projection cannot discover malformed non-identity fields in skipped rows.

## 9. Checkpoints, recovery and consistency

- Retain the immutable snapshot manifest and fingerprint checks. Bind a checkpoint to the snapshot ID, input ID and relevant processing configuration/hash version.
- Use stable keyset pagination and record the last source row scanned, not merely the last inserted row. A batch with zero candidates must still advance its checkpoint.
- Stage identities idempotently using deterministic batch identity and source locator. Either retain staged decisions durably or recompute them safely after a crash. Never assume an in-memory set survives restart.
- Commit target effects, durable membership/required audit data, counters and checkpoint in one SQL Server transaction where possible. If an acknowledgement is lost after commit, resume by reading the durable checkpoint and replay idempotently.
- Keep lease renewal active throughout hashing and database operations; ensure a stale worker cannot commit after another worker has acquired ownership (fencing token or equivalent checked transactionally).
- Recheck correctness at final write time. Do not rely solely on prefiltering for deduplication. Coordinate concurrent deletion/update workloads or use a consistent reconciliation strategy.
- Finalize the snapshot only after all inputs and validation checks succeed. Never infer deletions from a failed or partial scan.
- Clean up staging only after its recovery role is complete. Define retention for diagnostics and abandoned runs.

Suggested counters: scanned, identity-rejected, duplicate within input, already present unchanged, candidates, payload-rejected, inserted, updated, snapshot membership count and committed cursor. Define mutually exclusive categories or clearly document overlaps.

## 10. Asynchronous pipelining (later optimization)

Start with one sequential writer. Once correct, overlap reading and writing via a bounded `asyncio.Queue(maxsize=2 or 3)` and structured task lifecycle. Keep checkpoint order deterministic. If using blocking SQLite or ODBC drivers, offload calls appropriately; do not share thread-affine connections across arbitrary worker threads. A dedicated SQLite worker or a compatible async wrapper may be suitable. CPU-heavy normalization may require a process worker if profiling shows it dominates; tiny hash operations and IPC overhead can make parallelization counterproductive.

Handle producer/consumer failure and cancellation together. A bounded queue prevents uncontrolled memory growth. Test that lease heartbeats and cancellation remain responsive. Avoid multiple concurrent writers until measurement demonstrates a need and recovery semantics support them.

## 11. Performance model and benchmark

Illustrative network payload (not measured): for one million rows, average full payload 800 bytes, binary hash 32 bytes, source ID 8 bytes, 2% new:

| Approach | Approximate payload |
|---|---:|
| Full staging | 800 MB |
| Narrow identity + candidate ID response + candidate payload | 56.16 MB |

This excludes staging metadata, protocol overhead, content hash, snapshot membership traffic, hashing, database I/O and additional source reads. At 98% new, the same narrow approach would transfer about 831.84 MB, more than full staging, before overhead. Network savings are not equivalent to elapsed-time savings.

Benchmark the existing full path and proposed path on the same immutable representative snapshots and equivalent target states. Include 0%, 2%, 10%, 50%, 98% and 100% new, intra-source duplicates, different record widths and target sizes, warm/cold cache where practical. Restore target state between runs. Record:

- End-to-end wall time, rows/sec, peak process RSS, CPU.
- SQLite projection/read time, normalization/hash time, full candidate retrieval time.
- Network bytes, identity staging time, SQL reconciliation time, full staging and target write time.
- SQL Server logical reads, query plans, transaction log growth, blocking, tempdb usage.
- Fingerprint verification cost, recovery time, and final row/membership equality.

Choose a crossover threshold empirically. Consider per-input strategy selection based on historical overlap or an unbiased sample, but preserve identical semantics in both paths. Do not hard-code a threshold from the illustrative arithmetic.

## 12. Implementation sequence

1. Inspect the existing SQLite schema, natural key, current hash generation, target DDL, deduplication rules, transaction/checkpoint logic and whether snapshot membership or updates are required.
2. Instrument the existing ingestion path and measure real overlap and bottlenecks. Establish a correctness oracle from existing output and agreed semantics.
3. Define hash compatibility, stable source locator and candidate-selection rules. Add golden hash tests. If needed, add/backfill an indexed target hash using a controlled migration.
4. Implement narrow identity batch reader and canonical hashing, preserving reject behavior. Test memory and SQLite query plans.
5. Implement narrow SQL staging and server-side reconciliation. Compare direct natural-key staging where applicable. Enforce final idempotency.
6. Implement candidate re-fetch by source locator and reuse existing full parser/staging path. Add feature flag for full vs narrow strategy.
7. Integrate atomic batch commit, lease fencing, counters and snapshot membership. Test resume from every failure boundary.
8. Benchmark representative data and tune batch size, indexes and bulk transport. Enable only when the benefit is demonstrated.
9. Introduce optional bounded async pipelining if profiling indicates I/O overlap will improve throughput.
10. Roll out in controlled environments, compare results, monitor metrics and preserve the full-path fallback.

### Required tests

- Same source imported twice; no unintended duplicate target records.
- All-new, all-existing and mixed records; zero-candidate checkpoint advance.
- Duplicates within and across batches; conflicting duplicate payloads and malformed first occurrence.
- NULL, empty strings, Unicode, case and path normalization; existing target hash compatibility.
- Same identity but changed metadata; full snapshot membership and deletion behavior, where relevant.
- Crash after identity stage, candidate selection, full stage, target commit and before commit acknowledgement.
- Lease expiry and stale writer; concurrent target insert/delete where supported.
- Snapshot mutation/fingerprint mismatch; invalid locator; sparse/negative IDs or WITHOUT ROWID schema if applicable.
- Reject thresholds and counter consistency; alert delivery failures.
- Bounded memory and correct cancellation under SQL Server outage.

## 13. Final decision and limitations

The absence of a source hash column is a reason to use source locators, not a reason to abandon hash-first reconciliation. A Python set remains a useful experiment, but SQL Server-side narrow staging avoids downloading a potentially huge historical hash index. Bounded batch processing makes resource use independent of the total snapshot size. Keep full staging as the preferred path when overlap is low or when full-row validation/change detection is unavoidable.

This recommendation is conditional on the identity/content contract and benchmark results. The actual reader, persistence SQL, table schemas, hash algorithm, driver behavior and checkpoint transaction boundaries were not provided in the screenshots; all example schemas and APIs require adaptation. No implementation or performance test has been executed against the real project.
