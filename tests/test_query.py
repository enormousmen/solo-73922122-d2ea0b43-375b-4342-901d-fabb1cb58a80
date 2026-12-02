"""Unit tests for the top-N pruning rules.

These tests use a fake fetcher so timing is controlled precisely and the
strict/equality boundary can be exercised deterministically.
"""

from __future__ import annotations

import asyncio
import pathlib
import time

import pytest

from app.config import ShardConfig
from app.query import (
    STATE_FAILED,
    STATE_PRUNED,
    STATE_TIMEOUT,
    rank_records,
    top_requests,
)
from app.store import LogRecord, ShardFailure, ShardResult, ShardStore


def make_shard(shard_id: str, bound: int, *, delay_ms: int = 0) -> ShardConfig:
    return ShardConfig(
        id=shard_id,
        label=shard_id,
        path=pathlib.Path("/nonexistent"),
        latency_bound_ms=bound,
        delay_ms=delay_ms,
    )


def rec(request_id: str, duration: float) -> LogRecord:
    return LogRecord(request_id=request_id, path="/api/x", duration_ms=duration)


def store_with(**records_by_shard: list[LogRecord]) -> ShardStore:
    return ShardStore({k: tuple(v) for k, v in records_by_shard.items()})


def make_fetcher(
    plan: dict[str, tuple[int, list[LogRecord] | BaseException]],
):
    """plan: shard id -> (delay ms, records or exception to raise)."""

    async def fetch(cfg: ShardConfig, store: ShardStore, *, query_timeout_ms: int):
        delay, payload = plan[cfg.id]
        if delay:
            await asyncio.sleep(delay / 1000.0)
        if isinstance(payload, BaseException):
            raise payload
        return ShardResult(
            shard_id=cfg.id, latency_bound_ms=cfg.latency_bound_ms, records=tuple(payload)
        )

    return fetch


def run(shards, store, plan, *, top_n=2, timeout_ms=1000):
    return asyncio.run(
        top_requests(
            shards,
            store,
            top_n=top_n,
            timeout_ms=timeout_ms,
            fetcher=make_fetcher(plan),
        )
    )


def test_ranking_tie_breaks_by_request_id():
    rows = [rec("b", 10), rec("a", 10), rec("c", 20)]
    assert [r.request_id for r in rank_records(rows)] == ["c", "a", "b"]


def test_slow_shard_below_cutoff_is_skipped_early():
    fast = make_shard("fast", bound=100)
    slow = make_shard("slow", bound=50)
    store = store_with(fast=[rec("f2", 100), rec("f1", 90)], slow=[rec("s1", 45)])
    started = time.monotonic()
    out = run(
        [fast, slow],
        store,
        {"fast": (0, store.records_for("fast")), "slow": (800, store.records_for("slow"))},
        top_n=2,
        timeout_ms=3000,
    )
    elapsed = time.monotonic() - started
    assert out.complete is True
    assert out.stop_reason == "early"
    assert out.elapsed_ms < 300  # did not wait for the 800 ms shard
    assert elapsed < 0.5
    assert [r.request_id for r in out.rows] == ["f2", "f1"]
    slow_outcome = next(s for s in out.shards if s.shard_id == "slow")
    assert slow_outcome.state == STATE_PRUNED
    assert out.undecided == ()


def test_bound_equal_to_cutoff_blocks_early_return_and_tie_matters():
    """A shard bounded exactly at the cutoff may hold a same-duration record
    with a smaller request id, so it must not be pruned."""
    fast = make_shard("fast", bound=100)
    tie = make_shard("tie", bound=80)
    store = store_with(
        fast=[rec("m", 80), rec("n", 80), rec("z", 50)], tie=[rec("a", 80)]
    )
    out = run(
        [fast, tie],
        store,
        {"fast": (0, store.records_for("fast")), "tie": (100, store.records_for("tie"))},
        top_n=2,
        timeout_ms=2000,
    )
    assert out.complete is True
    assert out.stop_reason != "early"
    assert [r.request_id for r in out.rows] == ["a", "m"]
    assert all(s.state != STATE_PRUNED for s in out.shards)


def test_bound_equal_to_cutoff_times_out_as_incomplete():
    fast = make_shard("fast", bound=100)
    tie = make_shard("tie", bound=80)
    store = store_with(
        fast=[rec("m", 80), rec("n", 80), rec("z", 50)], tie=[rec("a", 80)]
    )
    started = time.monotonic()
    out = run(
        [fast, tie],
        store,
        {"fast": (0, store.records_for("fast")), "tie": (900, store.records_for("tie"))},
        top_n=2,
        timeout_ms=150,
    )
    assert time.monotonic() - started < 0.8
    assert out.complete is False
    assert out.stop_reason == "deadline"
    assert out.cutoff_ms == 80
    assert [r.request_id for r in out.rows] == ["m", "n"]
    assert [u.shard_id for u in out.undecided] == ["tie"]
    assert out.undecided[0].state == STATE_TIMEOUT
    assert "not below" in out.undecided[0].reason


def test_bound_strictly_below_cutoff_is_safe_even_if_just_below():
    fast = make_shard("fast", bound=100)
    near = make_shard("near", bound=79)
    store = store_with(
        fast=[rec("m", 80), rec("n", 80), rec("z", 50)], near=[rec("a", 79)]
    )
    out = run(
        [fast, near],
        store,
        {"fast": (0, store.records_for("fast")), "near": (900, store.records_for("near"))},
        top_n=2,
        timeout_ms=150,
    )
    assert out.complete is True
    assert out.stop_reason == "early"
    assert [r.request_id for r in out.rows] == ["m", "n"]
    assert next(s for s in out.shards if s.shard_id == "near").state == STATE_PRUNED


def test_fewer_than_n_cannot_return_early():
    fast = make_shard("fast", bound=100)
    slow = make_shard("slow", bound=50)
    store = store_with(fast=[rec("m", 80)], slow=[rec("a", 10)])
    out = run(
        [fast, slow],
        store,
        {"fast": (0, store.records_for("fast")), "slow": (900, store.records_for("slow"))},
        top_n=5,
        timeout_ms=150,
    )
    assert out.complete is False
    assert out.cutoff_ms is None
    assert [u.shard_id for u in out.undecided] == ["slow"]
    assert [r.request_id for r in out.rows] == ["m"]


def test_all_shards_return_fewer_than_n_is_still_complete():
    a = make_shard("a", bound=100)
    b = make_shard("b", bound=100)
    store = store_with(a=[rec("a1", 10)], b=[rec("b1", 20)])
    out = run(
        [a, b],
        store,
        {"a": (0, store.records_for("a")), "b": (0, store.records_for("b"))},
        top_n=5,
        timeout_ms=1000,
    )
    assert out.complete is True
    assert out.stop_reason == "all_shards"
    assert [r.request_id for r in out.rows] == ["b1", "a1"]


def test_failed_shard_below_cutoff_does_not_invalidate_result():
    fast = make_shard("fast", bound=100)
    dead = make_shard("dead", bound=50)
    store = store_with(fast=[rec("f2", 100), rec("f1", 90)], dead=[])
    out = run(
        [fast, dead],
        store,
        {"fast": (0, store.records_for("fast")), "dead": (0, ShardFailure("boom"))},
        top_n=2,
        timeout_ms=1000,
    )
    assert out.complete is True
    assert out.stop_reason == "all_shards"
    dead_outcome = next(s for s in out.shards if s.shard_id == "dead")
    assert dead_outcome.state == STATE_FAILED
    assert out.undecided == ()


def test_failed_shard_above_cutoff_makes_result_incomplete():
    fast = make_shard("fast", bound=100)
    dead = make_shard("dead", bound=200)
    store = store_with(fast=[rec("f2", 100), rec("f1", 90)], dead=[])
    out = run(
        [fast, dead],
        store,
        {"fast": (0, store.records_for("fast")), "dead": (0, ShardFailure("boom"))},
        top_n=2,
        timeout_ms=1000,
    )
    assert out.complete is False
    assert out.stop_reason == "settled"
    assert [u.shard_id for u in out.undecided] == ["dead"]
    assert out.undecided[0].state == STATE_FAILED
    assert [r.request_id for r in out.rows] == ["f2", "f1"]


def test_deadline_keeps_received_rows_and_reports_only_relevant_shards():
    fast = make_shard("fast", bound=100)
    slow_low = make_shard("slow-low", bound=40)
    slow_high = make_shard("slow-high", bound=200)
    store = store_with(
        fast=[rec("f3", 100), rec("f2", 95), rec("f1", 90)],
        **{"slow-low": [rec("l1", 1)], "slow-high": [rec("h1", 190)]},
    )
    out = run(
        [fast, slow_low, slow_high],
        store,
        {
            "fast": (0, store.records_for("fast")),
            "slow-low": (900, store.records_for("slow-low")),
            "slow-high": (900, store.records_for("slow-high")),
        },
        top_n=2,
        timeout_ms=150,
    )
    assert out.complete is False
    assert out.stop_reason == "deadline"
    # slow-low's bound is below the 95 ms cutoff, so it cannot change the
    # ranking and must not be listed as undecided.
    assert [u.shard_id for u in out.undecided] == ["slow-high"]
    assert [r.request_id for r in out.rows] == ["f3", "f2"]
    states = {s.shard_id: s.state for s in out.shards}
    # It did time out (we waited until the deadline), but its bound makes it
    # irrelevant to the ranking, so it is not "undecided".
    assert states["slow-low"] == STATE_TIMEOUT
    assert states["slow-high"] == STATE_TIMEOUT
    assert out.received_count == 3


def test_global_tie_across_shards_sorted_by_id():
    a = make_shard("a", bound=100)
    b = make_shard("b", bound=100)
    store = store_with(a=[rec("zz", 50), rec("aa", 50)], b=[rec("mm", 50), rec("bb", 60)])
    out = run(
        [a, b],
        store,
        {"a": (0, store.records_for("a")), "b": (0, store.records_for("b"))},
        top_n=3,
        timeout_ms=1000,
    )
    assert [r.request_id for r in out.rows] == ["bb", "aa", "mm"]


def test_invalid_arguments():
    a = make_shard("a", bound=100)
    store = store_with(a=[])
    with pytest.raises(ValueError):
        asyncio.run(top_requests([a], store, top_n=0, timeout_ms=100))
    with pytest.raises(ValueError):
        asyncio.run(top_requests([a], store, top_n=1, timeout_ms=0))


def test_engine_matches_brute_force_on_seeded_random_data():
    import random

    rng = random.Random(7)
    shards = [make_shard(f"s{i}", bound=rng.randint(20, 200)) for i in range(6)]
    store = store_with(
        **{
            cfg.id: [
                rec(f"{cfg.id}-{j}", float(rng.randint(0, cfg.latency_bound_ms)))
                for j in range(25)
            ]
            for cfg in shards
        }
    )
    plan = {
        cfg.id: (rng.choice([0, 0, 5, 30]), store.records_for(cfg.id)) for cfg in shards
    }
    out = run(shards, store, plan, top_n=12, timeout_ms=2000)
    brute = rank_records([r for cfg in shards for r in store.records_for(cfg.id)])[:12]
    assert [(r.request_id, r.duration_ms) for r in out.rows] == [
        (r.request_id, r.duration_ms) for r in brute
    ]
