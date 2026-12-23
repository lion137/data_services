"""Data Insight -> SQL staging: database-independent ingestion skeleton.

Python 3.10+. Standard library only. Import this module and supply a concrete
Repository and a normalizer based on the verified vendor schema. It does NOT
connect to PostgreSQL/SQL Server or run an ingestion on its own.

The MVP generates a technical sequence during reading. It replays only an
unfinished file, not just its last batch, unless a stable source locator is
available. See the accompanying architecture document for repository contracts.
"""

from __future__ import annotations

import hashlib
import logging
import os
import sqlite3
import time
from contextlib import closing
from dataclasses import dataclass
from pathlib import Path
from typing import Callable, ContextManager, Iterator, Mapping, Protocol, Sequence

LOG = logging.getLogger(__name__)


class SourceError(Exception):
    """Missing, changed, unreadable or invalid source snapshot."""


class RowValidationError(ValueError):
    """A specific source row cannot be converted without data loss."""


class StageBusy(Exception):
    """The previous staging run is not yet drained."""


class SecretProvider(Protocol):
    def get(self, name: str) -> str: ...


class EnvironmentSecretProvider:
    def get(self, name: str) -> str:
        return os.environ[name]


@dataclass(frozen=True)
class Settings:
    source_directories: tuple[Path, ...]
    local_work_directory: Path
    copy_to_local: bool = True
    batch_size: int = 100_000
    wait_seconds: int = 60
    wait_timeout_seconds: int = 3600
    file_stability_seconds: int = 30
    query: str = "SELECT * FROM source_table"  # Replace after schema inspection.
    query_version: str = "v1"  # Change when query or normalization rules change.
    retain_raw_rejects: bool = False  # Enable only with appropriate controls.

    @classmethod
    def from_env(cls) -> Settings:
        # Windows path-list separator is ';' (os.pathsep).
        directories = tuple(
            Path(p) for p in os.environ["SOURCE_DIRECTORIES"].split(os.pathsep)
            if p
        )
        return cls(
            source_directories=directories,
            local_work_directory=Path(os.environ["LOCAL_WORK_DIRECTORY"]),
            copy_to_local=os.getenv("COPY_TO_LOCAL", "true").lower() == "true",
            batch_size=int(os.getenv("BATCH_SIZE", "100000")),
            wait_seconds=int(os.getenv("STAGE_WAIT_SECONDS", "60")),
            wait_timeout_seconds=int(os.getenv("STAGE_WAIT_TIMEOUT_SECONDS", "3600")),
            file_stability_seconds=int(os.getenv("FILE_STABILITY_SECONDS", "30")),
            query=os.environ["SOURCE_QUERY"],
            query_version=os.getenv("QUERY_VERSION", "v1"),
            retain_raw_rejects=os.getenv("RETAIN_RAW_REJECTS", "false").lower() == "true",
        )


@dataclass(frozen=True)
class SourceFile:
    file_id: str              # Application-generated UUID.
    source_path: Path
    local_path: Path | None = None
    sha256: str | None = None  # Persisted fingerprint of the bound snapshot.
    discovered_size: int | None = None
    discovered_mtime_ns: int | None = None


@dataclass(frozen=True)
class Snapshot:
    path: Path
    sha256: str
    size: int
    mtime_ns: int


@dataclass(frozen=True)
class RunClaim:
    run_id: str
    already_published: bool = False


@dataclass(frozen=True)
class AcceptedRow:
    sequence: int
    values: Mapping[str, object]


@dataclass(frozen=True)
class RejectedRow:
    sequence: int
    error_code: str
    error_message: str
    raw: tuple | None = None


@dataclass(frozen=True)
class Batch:
    number: int
    first_sequence: int
    last_sequence: int
    rows_read: int
    accepted: Sequence[AcceptedRow]
    rejected: Sequence[RejectedRow]


class Repository(Protocol):
    """Implement in PostgreSQL or MSSQL; all mutations require ownership.

    Never silently reconnect and continue writing after losing the producer
    lock. Use transactional gate/ownership checks and, if needed, fencing.
    """

    def ingestion_lock(self) -> ContextManager[None]: ...

    def claim_or_resume_run(
        self, run_key: str, query_version: str,
        discover: Callable[[], list[Path]],
    ) -> RunClaim:
        """Resume unfinished active run first; otherwise atomically claim EMPTY
        stage and register a frozen, nonempty file list. Raise StageBusy if a
        previous published run is draining. Do not rediscover on resume.
        Discover outside long-lived DB transactions and recheck when claiming.
        Return already_published=True for an already-published run_key.
        """
        ...

    def unfinished_files(self, run_id: str) -> Sequence[SourceFile]:
        """Do not return files successfully reconciled on an earlier attempt."""
        ...

    def bind_snapshot(self, file_id: str, snapshot: Snapshot) -> None:
        """Store fingerprint and prepared path; refuse a different fingerprint
        for an already-bound file. Replacements need explicit new identity."""
        ...

    def start_file_attempt(self, file_id: str, expected_rows: int) -> int:
        """One transaction: delete only this unfinished file's staging rows,
        increment attempt, reset counters, save expected count."""
        ...

    def commit_batch(self, file_id: str, attempt: int, batch: Batch) -> None:
        """One transaction: bulk insert, persist rejects, write batch audit,
        update counters. Retry transient errors; check the committed batch
        identity after ambiguous COMMIT. Never advance on uncertain outcome."""
        ...

    def complete_file(self, file_id: str, attempt: int, scanned: int) -> None:
        """Reconcile real staging counts and current-attempt rejects against
        expected/scanned counts and batch audit; mark completed or with rejects."""
        ...

    def fail_file(self, file_id: str, message: str) -> None:
        """Record source failure durably, outside any rolled-back batch."""
        ...

    def finalize_run(self, run_id: str) -> bool:
        """Verify all registered files, totals and unresolved failures; publish
        READY atomically only under approved rejection/completeness policy.
        Otherwise retain and mark BLOCKED. Return whether published."""
        ...


Normalizer = Callable[[tuple, Sequence[str]], Mapping[str, object]]


def discover_files(directories: Sequence[Path]) -> list[Path]:
    """Nonrecursive example; make recursive discovery explicit if required."""
    found: dict[str, Path] = {}
    for directory in directories:
        if not directory.is_dir():
            raise SourceError(f"Source directory unavailable: {directory}")
        for path in directory.iterdir():
            if path.is_file() and path.suffix.lower() in {".db", ".sqlite", ".sqlite3"}:
                path = path.resolve()
                found[os.path.normcase(str(path))] = path

    if not found:
        raise SourceError("No SQLite files discovered; refusing empty ingestion")
    return sorted(found.values(), key=str)


def stat_signature(path: Path) -> tuple[int, int]:
    s = path.stat()
    return s.st_size, s.st_mtime_ns


def reject_sidecars(path: Path) -> None:
    """Conservative MVP: don't copy/read a potentially live journal/WAL export.
    A valid checkpointed snapshot may still have sidecars; investigate rather
    than deleting them. Use a vendor-approved consistent export/backup instead.
    """
    for suffix in ("-wal", "-journal", "-shm"):
        if Path(str(path) + suffix).exists():
            raise SourceError(f"SQLite sidecar present: {path.name}{suffix}")


def fingerprint(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(8 * 1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def prepare_snapshot(source: SourceFile, settings: Settings) -> Snapshot:
    """Only for completed, static vendor exports.

    Size/mtime and sidecar checks are heuristics, not proof of completion.
    Do not copy a live SQLite database using plain file I/O. Protect local
    snapshots with appropriate filesystem access and retention controls.
    """
    if source.sha256 and source.local_path and source.local_path.is_file():
        path = source.local_path
        reject_sidecars(path)
        sig = stat_signature(path)
        sha = fingerprint(path)
        if stat_signature(path) != sig or sha != source.sha256:
            raise SourceError("Retained snapshot changed")
        return Snapshot(path, sha, *sig)

    path = source.source_path
    reject_sidecars(path)
    before = stat_signature(path)
    if source.discovered_size is not None and before[0] != source.discovered_size:
        raise SourceError("Source size changed since discovery")
    if source.discovered_mtime_ns is not None and before[1] != source.discovered_mtime_ns:
        raise SourceError("Source modification time changed since discovery")
    if settings.file_stability_seconds:
        time.sleep(settings.file_stability_seconds)
    if stat_signature(path) != before:
        raise SourceError("Source file is still changing")
    reject_sidecars(path)

    if settings.copy_to_local:
        # IDs must be valid UUIDs created by the application, not source values.
        import uuid
        name = str(uuid.UUID(source.file_id)) + ".db"
        settings.local_work_directory.mkdir(parents=True, exist_ok=True)
        local = settings.local_work_directory / name
        temporary = local.with_suffix(".partial")
        digest = hashlib.sha256()
        try:
            with path.open("rb") as src, temporary.open("wb") as dst:
                for chunk in iter(lambda: src.read(8 * 1024 * 1024), b""):
                    dst.write(chunk)
                    digest.update(chunk)
                dst.flush()
                os.fsync(dst.fileno())
            reject_sidecars(path)
            if stat_signature(path) != before or temporary.stat().st_size != before[0]:
                raise SourceError("Source changed during copy")
            sha = digest.hexdigest()
            if source.sha256 and sha != source.sha256:
                raise SourceError("Source differs from previously bound snapshot")
            os.replace(temporary, local)
        finally:
            temporary.unlink(missing_ok=True)
        return Snapshot(local, sha, *stat_signature(local))

    sha = fingerprint(path)
    reject_sidecars(path)
    if stat_signature(path) != before or (source.sha256 and sha != source.sha256):
        raise SourceError("Direct source does not match the bound snapshot")
    return Snapshot(path, sha, *before)


def verify_unchanged(snapshot: Snapshot) -> None:
    reject_sidecars(snapshot.path)
    before = stat_signature(snapshot.path)
    if before != (snapshot.size, snapshot.mtime_ns):
        raise SourceError("Snapshot changed while being ingested")
    if fingerprint(snapshot.path) != snapshot.sha256:
        raise SourceError("Snapshot fingerprint changed while being ingested")
    reject_sidecars(snapshot.path)
    if stat_signature(snapshot.path) != before:
        raise SourceError("Snapshot changed during fingerprint verification")


def open_source(path: Path) -> sqlite3.Connection:
    # URI mode=ro fails on nonexistent files rather than creating empty ones.
    # Direct Windows UNC reads need a tested platform-specific URI/opener.
    if os.name == "nt" and str(path).startswith("\\\\"):
        raise SourceError("Direct UNC SQLite opener not configured; use local copy")
    return sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True)


def validate_database(conn: sqlite3.Connection) -> None:
    result = conn.execute("PRAGMA quick_check").fetchall()
    if result != [("ok",)]:
        raise SourceError(f"SQLite integrity check failed: {result!r}")


def read_batches(cursor: sqlite3.Cursor, batch_size: int) -> Iterator[list[tuple]]:
    if batch_size <= 0:
        raise ValueError("Batch size must be positive")
    while rows := cursor.fetchmany(batch_size):
        yield rows


def example_normalizer(row: tuple, columns: Sequence[str]) -> Mapping[str, object]:
    """Illustration only: map columns and check one field.

    Replace with explicit mapping of all vendor fields, date formats, nulls,
    precision, Unicode and destination limits before production use.
    Never silently truncate or convert invalid data to NULL.
    """
    record = dict(zip(columns, row, strict=True))
    for field in ("path_rowid", "path_id"):
        if field in record and record[field] is not None:
            value = record[field]
            if isinstance(value, bool) or not isinstance(value, int):
                raise RowValidationError(f"{field} must be an integer")
            if not -(2**63) <= value < 2**63:
                raise RowValidationError(f"{field} exceeds BIGINT")
    return record


def ingest_file(
    repo: Repository,
    source: SourceFile,
    settings: Settings,
    normalizer: Normalizer,
) -> None:
    snapshot = prepare_snapshot(source, settings)
    repo.bind_snapshot(source.file_id, snapshot)

    # Source SELECT is trusted configuration, not user-supplied SQL. A stable,
    # nonvolatile projection and a verified vendor schema are required.
    query = settings.query.strip().rstrip(";")
    if not query:
        raise SourceError("No source query configured")

    with closing(open_source(snapshot.path)) as conn:
        conn.execute("BEGIN")  # Count and stream within the same read snapshot.
        validate_database(conn)
        expected = conn.execute(
            f"SELECT COUNT(*) FROM ({query}) AS source_data"
        ).fetchone()[0]

        cursor = conn.execute(query)
        columns = tuple(c[0].lower() for c in cursor.description)
        if len(set(columns)) != len(columns):
            raise SourceError("Source projection contains duplicate column names")

        # A production normalizer must validate required columns even for an
        # empty result. Add a schema validator here based on the source mapping.
        attempt = repo.start_file_attempt(source.file_id, expected)
        sequence = 0

        for batch_no, rows in enumerate(
            read_batches(cursor, settings.batch_size), start=1
        ):
            first = sequence + 1
            accepted: list[AcceptedRow] = []
            rejected: list[RejectedRow] = []

            for row in rows:
                sequence += 1
                try:
                    accepted.append(AcceptedRow(sequence, normalizer(row, columns)))
                except RowValidationError as exc:
                    rejected.append(RejectedRow(
                        sequence, "ROW_VALIDATION", str(exc),
                        row if settings.retain_raw_rejects else None,
                    ))

            repo.commit_batch(source.file_id, attempt, Batch(
                number=batch_no, first_sequence=first, last_sequence=sequence,
                rows_read=len(rows), accepted=accepted, rejected=rejected,
            ))

        if sequence != expected:
            raise SourceError(f"Source count mismatch: {sequence} != {expected}")

    # Rehashing is expensive but detects changes; benchmark on 30–40 GB files.
    verify_unchanged(snapshot)
    repo.complete_file(source.file_id, attempt, sequence)


def run_ingestion(
    repo: Repository,
    settings: Settings,
    run_key: str,
    normalizer: Normalizer,
) -> int:
    """Scheduler invokes the composed job; 0=published/already published,
    2=stage busy (retry later), 1=blocked/incomplete. Unexpected DB or code
    failures propagate and must cause a nonzero process exit.
    """
    deadline = time.monotonic() + settings.wait_timeout_seconds
    with repo.ingestion_lock():
        while True:
            try:
                run = repo.claim_or_resume_run(
                    run_key, settings.query_version,
                    lambda: discover_files(settings.source_directories),
                )
                break
            except StageBusy:
                if time.monotonic() >= deadline:
                    return 2
                time.sleep(min(settings.wait_seconds, max(0, deadline - time.monotonic())))

        if run.already_published:
            return 0

        for source in repo.unfinished_files(run.run_id):
            try:
                ingest_file(repo, source, settings, normalizer)
            except (SourceError, sqlite3.Error, OSError) as exc:
                # Repository adapters should wrap their own I/O exceptions
                # as persistence failures; those must abort, not be classified
                # as source errors. Do not move to next file after lock loss.
                LOG.error("Source failed: run=%s file=%s error=%s",
                          run.run_id, source.file_id, type(exc).__name__)
                repo.fail_file(source.file_id, f"{type(exc).__name__}: {exc}")
                # Continue processing other available source files.

        return 0 if repo.finalize_run(run.run_id) else 1


# Composition root (to implement once DB engine and actual schema are chosen):
# settings = Settings.from_env()
# secrets = EnvironmentSecretProvider()  # Or Vault-backed implementation.
# repo = PostgresRepository(secrets.get("DB_CONNECTION_STRING"))
# OR: repo = MssqlRepository(secrets.get("DB_CONNECTION_STRING"))
# raise SystemExit(run_ingestion(repo, settings, scheduled_run_key, normalize))
