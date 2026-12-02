"""Archive recheck: validate every mounted shard file from scratch.

The normal startup path refuses to serve when any shard is unusable.  That is
safe but leaves an operator with only a crash log.  This module turns the same
strict checks into a *report* instead of an exception:

* every configured shard file is read again on each check (never cached), so a
  recheck reflects exactly the files mounted at that moment;
* record format, per-record latency bound and cross-shard request-id
  uniqueness are each reported per shard (or archive-wide for duplicates);
* the wall-clock cost of the check is recorded and compared with a configured
  budget.

Only when every check passes is a fresh ``ShardStore`` built and handed back.
"""

from __future__ import annotations

import dataclasses
import datetime as _dt
import hashlib
import pathlib
import time
from collections.abc import Iterable

from .config import ShardConfig
from .store import (
    LogRecord,
    ShardDataError,
    ShardStore,
    find_cross_shard_duplicates,
    parse_record_line,
)

# Per shard we report at most this many individual problems; the count of the
# rest is kept so the operator still knows the file is badly broken.
MAX_MESSAGES_PER_SHARD = 8


@dataclasses.dataclass(frozen=True)
class ShardCheck:
    shard_id: str
    label: str
    path: str
    latency_bound_ms: int
    ok: bool
    records: int = 0
    max_duration_ms: float | None = None
    size_bytes: int | None = None
    mtime: str | None = None
    sha256: str | None = None
    messages: tuple[str, ...] = ()
    truncated_messages: int = 0

    def to_dict(self) -> dict:
        return dataclasses.asdict(self)


@dataclasses.dataclass(frozen=True)
class ArchiveCheck:
    check_id: str
    started_at: str
    elapsed_ms: float
    time_budget_ms: int
    ok: bool
    shards: tuple[ShardCheck, ...]
    problems: tuple[str, ...] = ()
    total_records: int = 0

    def to_dict(self) -> dict:
        data = dataclasses.asdict(self)
        data["shards"] = [s.to_dict() for s in self.shards]
        return data


@dataclasses.dataclass(frozen=True)
class ArchiveResult:
    check: ArchiveCheck
    store: ShardStore | None


def new_check_id(prefix: str = "chk") -> str:
    stamp = _dt.datetime.now().strftime("%Y%m%dT%H%M%S")
    return f"{prefix}-{stamp}-{time.time_ns() % 1_000_000:06d}"


def _mtime_text(path: pathlib.Path) -> str | None:
    try:
        st = path.stat()
    except OSError:
        return None
    return _dt.datetime.fromtimestamp(st.st_mtime).strftime("%Y-%m-%d %H:%M:%S")


def _check_shard(cfg: ShardConfig) -> tuple[ShardCheck, tuple[LogRecord, ...]]:
    messages: list[str] = []
    truncated = 0

    def problem(message: str) -> None:
        nonlocal truncated
        if len(messages) < MAX_MESSAGES_PER_SHARD:
            messages.append(message)
        else:
            truncated += 1

    def failed(**kwargs) -> tuple[ShardCheck, tuple[LogRecord, ...]]:
        return (
            ShardCheck(
                shard_id=cfg.id,
                label=cfg.label,
                path=str(cfg.path),
                latency_bound_ms=cfg.latency_bound_ms,
                ok=False,
                messages=tuple(messages),
                truncated_messages=truncated,
                **kwargs,
            ),
            (),
        )

    try:
        data = cfg.path.read_bytes()
    except OSError as exc:
        problem(f"shard {cfg.id!r}: cannot read {cfg.path}: {exc}")
        return failed(mtime=_mtime_text(cfg.path))

    size = len(data)
    digest = hashlib.sha256(data).hexdigest()
    try:
        text = data.decode("utf-8")
    except UnicodeDecodeError as exc:
        problem(
            f"shard {cfg.id!r}: file is not valid UTF-8 "
            f"(byte {exc.start}: {exc.reason})"
        )
        return failed(size_bytes=size, sha256=digest, mtime=_mtime_text(cfg.path))

    records: list[LogRecord] = []
    seen_ids: set[str] = set()
    max_duration: float | None = None
    for lineno, line in enumerate(text.splitlines(), start=1):
        if not line.strip():
            continue
        try:
            record = parse_record_line(line, shard_id=cfg.id, lineno=lineno)
        except ShardDataError as exc:
            problem(str(exc))
            continue
        if record.request_id in seen_ids:
            problem(
                f"shard {cfg.id!r} line {lineno}: duplicate request_id "
                f"{record.request_id!r} within the shard"
            )
            continue
        seen_ids.add(record.request_id)
        if record.duration_ms > cfg.latency_bound_ms:
            problem(
                f"shard {cfg.id!r} line {lineno}: request {record.request_id!r} took "
                f"{record.duration_ms:g} ms, above the declared bound of "
                f"{cfg.latency_bound_ms} ms"
            )
        records.append(record)
        if max_duration is None or record.duration_ms > max_duration:
            max_duration = record.duration_ms

    ok = not messages and not truncated
    return (
        ShardCheck(
            shard_id=cfg.id,
            label=cfg.label,
            path=str(cfg.path),
            latency_bound_ms=cfg.latency_bound_ms,
            ok=ok,
            records=len(records),
            max_duration_ms=max_duration,
            size_bytes=size,
            mtime=_mtime_text(cfg.path),
            sha256=digest,
            messages=tuple(messages),
            truncated_messages=truncated,
        ),
        tuple(records),
    )


def validate_archive(
    shards: Iterable[ShardConfig],
    *,
    check_id: str | None = None,
    time_budget_ms: int,
) -> ArchiveResult:
    """Read every shard file *now* and decide whether the archive is usable.

    Everything happens in one synchronous call so the caller can move it to a
    worker thread; the returned ``ArchiveResult`` is the immutable record of
    that single check.
    """
    started = time.monotonic()
    started_at = _dt.datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    shards = list(shards)
    checks: list[ShardCheck] = []
    records_by_shard: dict[str, tuple[LogRecord, ...]] = {}
    for cfg in shards:
        shard_check, records = _check_shard(cfg)
        checks.append(shard_check)
        records_by_shard[cfg.id] = records

    problems: list[str] = []
    duplicates = find_cross_shard_duplicates(records_by_shard)
    problems.extend(duplicates)

    elapsed_ms = (time.monotonic() - started) * 1000.0
    if elapsed_ms > time_budget_ms:
        problems.append(
            f"recheck took {elapsed_ms:.0f} ms, above the configured budget of "
            f"{time_budget_ms} ms"
        )

    ok = all(c.ok for c in checks) and not problems
    check = ArchiveCheck(
        check_id=check_id or new_check_id(),
        started_at=started_at,
        elapsed_ms=round(elapsed_ms, 3),
        time_budget_ms=time_budget_ms,
        ok=ok,
        shards=tuple(checks),
        problems=tuple(problems),
        total_records=sum(c.records for c in checks),
    )
    store = ShardStore(records_by_shard) if ok else None
    return ArchiveResult(check=check, store=store)
