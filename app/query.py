"""Top-N slowest request queries over horizontally sharded logs.

Correctness rules
-----------------
* Rows are ranked by ``duration_ms`` descending, ties by ``request_id``
  ascending.
* A shard declares ``latency_bound_ms``: no record inside it is slower than
  that.  The bound is the only thing that lets us stop early; we never trust
  "it's probably fast enough".
* While shards are still outstanding we may return a **complete** ranking
  early only if *both* hold:

  1. at least ``N`` records have been received, and
  2. every outstanding shard's upper bound is strictly **lower** than the
     current N-th record's duration.

  The comparison is strict because a shard bounded at exactly the cutoff can
  still hold a record with the same duration but a smaller request id, which
  would legally displace the current N-th row.
* Shards that fail (or hang) are still ``outstanding``: we know nothing about
  their contents, so their bound is still what decides whether they can change
  the ranking.  A failed shard whose bound is below the cutoff can be ignored
  and the ranking is still complete.
* At the deadline we stop waiting.  Whatever was received is kept and ranked;
  the result is flagged incomplete, and every outstanding shard whose bound is
  not below the cutoff (or every outstanding shard, if fewer than N rows were
  received) is reported as still able to change the ranking.
"""

from __future__ import annotations

import asyncio
import dataclasses
import time
from collections.abc import Awaitable, Callable, Iterable

from .config import ShardConfig
from .store import LogRecord, ShardFailure, ShardResult, ShardStore, fetch_shard

Fetcher = Callable[..., Awaitable[ShardResult]]

# Shard states used in the result table.
STATE_RECEIVED = "received"
STATE_FAILED = "failed"
STATE_TIMEOUT = "timeout"  # still running when the deadline hit
STATE_PRUNED = "pruned"  # still running when we returned a complete answer early
STATE_PENDING = "pending"  # no reply yet


@dataclasses.dataclass
class ShardOutcome:
    shard_id: str
    label: str
    latency_bound_ms: int
    state: str
    records_received: int = 0
    error: str = ""

    def to_dict(self) -> dict:
        return dataclasses.asdict(self)


@dataclasses.dataclass
class UndecidedShard:
    shard_id: str
    label: str
    latency_bound_ms: int
    state: str
    reason: str

    def to_dict(self) -> dict:
        return dataclasses.asdict(self)


@dataclasses.dataclass
class QueryOutcome:
    complete: bool
    rows: tuple[LogRecord, ...]
    requested_top_n: int
    received_count: int
    elapsed_ms: float
    shards: tuple[ShardOutcome, ...]
    undecided: tuple[UndecidedShard, ...]
    # "early"     -- stopped with shards still running, answer provably complete
    # "all_shards"-- every shard answered / failed, answer complete
    # "settled"   -- every shard answered / failed, but some failed shard can
    #                still change the ranking, so the answer is incomplete
    # "deadline"  -- the query timeout expired
    stop_reason: str
    cutoff_ms: float | None
    notes: tuple[str, ...] = ()


def rank_records(records: Iterable[LogRecord]) -> list[LogRecord]:
    """Slowest first, ties by ascending request id."""
    return sorted(records, key=LogRecord.sort_key)


def _top_n(rows: dict[str, LogRecord], n: int) -> list[LogRecord]:
    return rank_records(rows.values())[:n]


class _Tracker:
    def __init__(self, shards: list[ShardConfig]):
        self.shards = shards
        self.states: dict[str, str] = {cfg.id: STATE_PENDING for cfg in shards}
        self.errors: dict[str, str] = {}
        self.received: dict[str, int] = {}
        self.rows: dict[str, LogRecord] = {}

    def mark_received(self, shard_id: str, result: ShardResult) -> None:
        self.states[shard_id] = STATE_RECEIVED
        self.received[shard_id] = len(result.records)
        for record in result.records:
            # Request ids are validated as unique at load time; ``setdefault``
            # is only a safety net against silent double counting.
            self.rows.setdefault(record.request_id, record)

    def mark_failed(self, shard_id: str, exc: BaseException) -> None:
        self.states[shard_id] = STATE_FAILED
        if isinstance(exc, ShardFailure):
            self.errors[shard_id] = "shard reported a failure"
        else:
            self.errors[shard_id] = f"{type(exc).__name__}: {exc}"

    def outstanding(self) -> list[ShardConfig]:
        """Shards whose records we have not read, including failed ones."""
        return [cfg for cfg in self.shards if self.states[cfg.id] != STATE_RECEIVED]

    def outcomes(self) -> tuple[ShardOutcome, ...]:
        return tuple(
            ShardOutcome(
                shard_id=cfg.id,
                label=cfg.label,
                latency_bound_ms=cfg.latency_bound_ms,
                state=self.states[cfg.id],
                records_received=self.received.get(cfg.id, 0),
                error=self.errors.get(cfg.id, ""),
            )
            for cfg in self.shards
        )


def _undecided_reason(threshold: float | None) -> str:
    if threshold is None:
        return (
            "fewer than N rows received, so any record from this shard can still "
            "enter the ranking"
        )
    return f"upper bound is not below the current cutoff of {threshold:g} ms"


async def top_requests(
    shards: list[ShardConfig],
    store: ShardStore,
    *,
    top_n: int,
    timeout_ms: int,
    fetcher: Fetcher = fetch_shard,
) -> QueryOutcome:
    """Query all shards concurrently and return as soon as the answer is safe.

    ``timeout_ms`` is a hard wall-clock budget for the whole query.
    """
    if top_n < 1:
        raise ValueError("top_n must be >= 1")
    if timeout_ms < 1:
        raise ValueError("timeout_ms must be >= 1")
    return await _run_query(
        shards, store, top_n=top_n, timeout_ms=timeout_ms, fetcher=fetcher
    )


async def _run_query(
    shards: list[ShardConfig],
    store: ShardStore,
    *,
    top_n: int,
    timeout_ms: int,
    fetcher: Fetcher,
) -> QueryOutcome:
    started = time.monotonic()
    deadline = started + timeout_ms / 1000.0
    tracker = _Tracker(shards)

    async def call(cfg: ShardConfig) -> ShardResult:
        return await fetcher(cfg, store, query_timeout_ms=timeout_ms)

    tasks: dict[asyncio.Task, ShardConfig] = {
        asyncio.create_task(call(cfg), name=f"shard:{cfg.id}"): cfg for cfg in shards
    }
    pending: set[asyncio.Task] = set(tasks)
    stop_reason = "deadline"

    def evaluate() -> tuple[bool, float | None]:
        top = _top_n(tracker.rows, top_n)
        threshold = top[-1].duration_ms if len(top) >= top_n else None
        outstanding = tracker.outstanding()
        if not outstanding:
            return True, threshold
        if len(top) < top_n or threshold is None:
            return False, threshold
        # Strict: a bound equal to the cutoff can still reorder the tail.
        return all(cfg.latency_bound_ms < threshold for cfg in outstanding), threshold

    try:
        while True:
            complete, _ = evaluate()
            if complete:
                stop_reason = "early" if pending else "all_shards"
                break
            if not pending:
                # Every shard has answered or failed; nothing left to wait for.
                stop_reason = "settled"
                break
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                stop_reason = "deadline"
                break

            done, pending = await asyncio.wait(
                pending, timeout=remaining, return_when=asyncio.FIRST_COMPLETED
            )
            for task in done:
                cfg = tasks[task]
                exc = task.exception()
                if exc is not None:
                    tracker.mark_failed(cfg.id, exc)
                else:
                    tracker.mark_received(cfg.id, task.result())
    finally:
        # Label and cancel everything that never answered.
        for task in pending:
            tracker.states[tasks[task].id] = (
                STATE_TIMEOUT if stop_reason == "deadline" else STATE_PRUNED
            )
            task.cancel()
        if pending:
            await asyncio.gather(*pending, return_exceptions=True)
        pending_at_stop = len(pending)

    elapsed_ms = (time.monotonic() - started) * 1000.0
    complete, threshold = evaluate()
    top_rows = tuple(_top_n(tracker.rows, top_n))

    undecided: list[UndecidedShard] = []
    notes: list[str] = []
    if complete:
        if stop_reason == "early":
            notes.append(
                f"Returned early after {elapsed_ms:.0f} ms with {pending_at_stop} shard(s) "
                f"still running: every outstanding shard is bounded strictly below the "
                f"{threshold:g} ms cutoff."
            )
        elif any(o.state == STATE_FAILED for o in tracker.outcomes()):
            # ``complete`` already implies every failed shard was bounded below
            # the cutoff (otherwise evaluate() would be False).
            failed = [o.shard_id for o in tracker.outcomes() if o.state == STATE_FAILED]
            notes.append(
                f"Shard(s) {', '.join(failed)} failed, but their latency bounds are "
                "strictly below the cutoff, so they cannot change the ranking."
            )
    else:
        for cfg in tracker.outstanding():
            if threshold is not None and cfg.latency_bound_ms < threshold:
                # Provably below the cutoff: cannot change the ranking, so it
                # is not reported as undecided even though it never answered.
                continue
            undecided.append(
                UndecidedShard(
                    shard_id=cfg.id,
                    label=cfg.label,
                    latency_bound_ms=cfg.latency_bound_ms,
                    state=tracker.states[cfg.id],
                    reason=_undecided_reason(threshold),
                )
            )
        if threshold is None:
            notes.append(
                f"Only {len(tracker.rows)} of the {top_n} requested rows arrived before "
                "the query stopped; no cutoff could be established."
            )
        else:
            notes.append(
                f"Ranking cutoff is {threshold:g} ms; the shards below are not provably "
                "below it."
            )
            if any(tracker.states[u.shard_id] != STATE_TIMEOUT for u in undecided):
                notes.append(
                    "Some of those shards are known to be unavailable; their records were "
                    "never read, so the ranking cannot be proven complete."
                )
        if stop_reason == "settled":
            notes.append("All shards have answered or failed; the result is still incomplete.")

    return QueryOutcome(
        complete=complete,
        rows=top_rows,
        requested_top_n=top_n,
        received_count=len(tracker.rows),
        elapsed_ms=round(elapsed_ms, 3),
        shards=tracker.outcomes(),
        undecided=tuple(undecided),
        stop_reason=stop_reason,
        cutoff_ms=threshold,
        notes=tuple(notes),
    )
