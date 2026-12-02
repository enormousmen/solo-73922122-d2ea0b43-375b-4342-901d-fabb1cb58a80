"""In-memory shard storage with a small, deterministic simulated fault model.

Each shard is a JSONL file.  Every line is a record::

    {"request_id": "req-0001", "path": "/api/orders", "duration_ms": 123.4, ...}

Loading is strict: a malformed line aborts the whole load instead of silently
skipping data, because a query page that silently drops log lines would
produce a "complete" answer that is wrong.

The fault model used by the demo lives *outside* the data pipeline: the
``ShardRuntime`` wraps a loaded shard and produces a ``ShardResult`` after an
optional delay, raising ``ShardFailure`` for injected faults or simply never
returning when the shard is told to hang.
"""

from __future__ import annotations

import asyncio
import dataclasses
import json
import pathlib
from collections.abc import Iterable

from .config import ShardConfig


class ShardDataError(ValueError):
    """Raised when a shard file cannot be parsed or violates the schema."""


@dataclasses.dataclass(frozen=True)
class LogRecord:
    request_id: str
    path: str
    duration_ms: float

    def sort_key(self) -> tuple[float, str]:
        # Slowest first, ties broken by ascending request id.
        return (-self.duration_ms, self.request_id)

    def to_dict(self) -> dict:
        return {
            "request_id": self.request_id,
            "path": self.path,
            "duration_ms": self.duration_ms,
        }


@dataclasses.dataclass(frozen=True)
class ShardResult:
    shard_id: str
    latency_bound_ms: int
    records: tuple[LogRecord, ...]


class ShardFailure(Exception):
    """Injected or real failure while fetching a shard."""


def load_shard_records(cfg: ShardConfig) -> tuple[LogRecord, ...]:
    return parse_shard_lines(cfg.path, cfg.id)


def parse_record_line(line: str, *, shard_id: str, lineno: int) -> LogRecord:
    """Parse and validate a single JSONL record line.

    Shared by the strict loader and the archive validator so a recheck applies
    exactly the same record-format rules as normal startup.
    """
    try:
        obj = json.loads(line)
    except json.JSONDecodeError as exc:
        raise ShardDataError(f"shard {shard_id!r} line {lineno}: invalid JSON: {exc}") from exc
    if not isinstance(obj, dict):
        raise ShardDataError(f"shard {shard_id!r} line {lineno}: expected a JSON object")
    request_id = obj.get("request_id")
    path_value = obj.get("path")
    duration = obj.get("duration_ms")
    if not isinstance(request_id, str) or not request_id:
        raise ShardDataError(f"shard {shard_id!r} line {lineno}: request_id must be a string")
    if not isinstance(path_value, str) or not path_value:
        raise ShardDataError(f"shard {shard_id!r} line {lineno}: path must be a string")
    if not isinstance(duration, (int, float)) or isinstance(duration, bool):
        raise ShardDataError(f"shard {shard_id!r} line {lineno}: duration_ms must be a number")
    if duration < 0:
        raise ShardDataError(f"shard {shard_id!r} line {lineno}: duration_ms must be >= 0")
    return LogRecord(request_id=request_id, path=path_value, duration_ms=float(duration))


def parse_shard_lines(path: pathlib.Path, shard_id: str) -> tuple[LogRecord, ...]:
    try:
        text = path.read_text(encoding="utf-8")
    except OSError as exc:
        raise ShardDataError(f"shard {shard_id!r}: cannot read {path}: {exc}") from exc

    records: list[LogRecord] = []
    seen_ids: set[str] = set()
    for lineno, line in enumerate(text.splitlines(), start=1):
        if not line.strip():
            continue
        record = parse_record_line(line, shard_id=shard_id, lineno=lineno)
        if record.request_id in seen_ids:
            raise ShardDataError(
                f"shard {shard_id!r} line {lineno}: duplicate request_id {record.request_id!r}"
            )
        seen_ids.add(record.request_id)
        records.append(record)
    return tuple(records)


def find_cross_shard_duplicates(
    records_by_shard: dict[str, tuple[LogRecord, ...]],
) -> list[str]:
    """Return one message per request id seen in more than one shard."""
    seen: dict[str, str] = {}
    duplicates: list[str] = []
    for shard_id, records in records_by_shard.items():
        for record in records:
            first_shard = seen.get(record.request_id)
            if first_shard is None:
                seen[record.request_id] = shard_id
            elif first_shard != shard_id:
                duplicates.append(
                    f"request id {record.request_id!r} appears in both "
                    f"{first_shard!r} and {shard_id!r}"
                )
            # A request id duplicated *within* one shard is caught by the
            # per-shard parser, so we only need cross-shard pairs here.
    return duplicates


class ShardStore:
    """Loads every shard once and exposes read-only snapshots."""

    def __init__(self, records_by_shard: dict[str, tuple[LogRecord, ...]]):
        self._records = records_by_shard

    @classmethod
    def load(cls, shards: Iterable[ShardConfig]) -> ShardStore:
        records_by_shard = {cfg.id: load_shard_records(cfg) for cfg in shards}
        # The declared latency bound is used to *prove* that a late shard
        # cannot change the ranking.  If the data violates the promise, every
        # pruning decision is unsound, so refuse to serve at all.
        for cfg in shards:
            for record in records_by_shard[cfg.id]:
                if record.duration_ms > cfg.latency_bound_ms:
                    raise ShardDataError(
                        f"shard {cfg.id!r}: request {record.request_id!r} took "
                        f"{record.duration_ms:g} ms, above the declared bound of "
                        f"{cfg.latency_bound_ms} ms"
                    )
        duplicates = find_cross_shard_duplicates(records_by_shard)
        if duplicates:
            raise ShardDataError(duplicates[0])
        return cls(records_by_shard)

    def records_for(self, shard_id: str) -> tuple[LogRecord, ...]:
        return self._records[shard_id]

    def __len__(self) -> int:
        return sum(len(v) for v in self._records.values())


async def fetch_shard(
    cfg: ShardConfig,
    store: ShardStore,
    *,
    query_timeout_ms: int,
) -> ShardResult:
    """Simulate one shard call.

    The injected ``delay_ms`` is honoured in full; the query engine's own
    deadline is what stops the wait, so a delayed shard behaves like a real
    slow backend rather than a magically time-boxed one.
    """
    if cfg.hang:
        # Never answer; the caller's deadline (or cancellation) ends the wait.
        await asyncio.Event().wait()

    if cfg.delay_ms:
        await asyncio.sleep(cfg.delay_ms / 1000.0)

    if cfg.fail:
        raise ShardFailure(cfg.id)

    return ShardResult(
        shard_id=cfg.id,
        latency_bound_ms=cfg.latency_bound_ms,
        records=store.records_for(cfg.id),
    )
