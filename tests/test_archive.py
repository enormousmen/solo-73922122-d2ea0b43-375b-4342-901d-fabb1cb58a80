"""Unit tests for archive validation (the recheck engine itself)."""

from __future__ import annotations

import pathlib

import pytest

from app.archive import MAX_MESSAGES_PER_SHARD, validate_archive
from app.config import ShardConfig


def shard(tmp_path: pathlib.Path, shard_id: str, bound: int, text: str) -> ShardConfig:
    path = tmp_path / f"{shard_id}.jsonl"
    path.write_text(text, encoding="utf-8")
    return ShardConfig(
        id=shard_id,
        label=shard_id,
        path=path,
        latency_bound_ms=bound,
    )


def row(request_id: str, duration: float = 1.0) -> str:
    return f'{{"request_id": "{request_id}", "path": "/api/x", "duration_ms": {duration}}}\n'


def test_all_good_archive_returns_store(tmp_path):
    shards = [
        shard(tmp_path, "a", 100, row("a-1", 50)),
        shard(tmp_path, "b", 100, row("b-1", 60)),
    ]
    result = validate_archive(shards, time_budget_ms=10_000)
    assert result.check.ok is True
    assert result.store is not None
    assert len(result.store) == 2
    assert [s.ok for s in result.check.shards] == [True, True]
    assert result.check.total_records == 2
    assert result.check.time_budget_ms == 10_000
    assert result.check.elapsed_ms >= 0


def test_missing_file_names_shard(tmp_path):
    missing = ShardConfig(
        id="gone", label="gone", path=tmp_path / "gone.jsonl", latency_bound_ms=10
    )
    result = validate_archive([missing], time_budget_ms=10_000)
    assert result.check.ok is False
    assert result.store is None
    check = result.check.shards[0]
    assert check.ok is False
    assert "cannot read" in check.messages[0]
    assert "gone" in check.messages[0]


def test_bad_json_reports_line_number(tmp_path):
    text = row("ok-1") + "not json\n" + row("ok-2")
    result = validate_archive([shard(tmp_path, "s", 100, text)], time_budget_ms=10_000)
    assert result.check.ok is False
    check = result.check.shards[0]
    assert "line 2" in check.messages[0]
    assert "invalid JSON" in check.messages[0]
    # Good lines are still counted in the report.
    assert check.records == 2


def test_over_bound_detected_at_exact_and_above(tmp_path):
    text = row("at", 100) + row("over", 101)
    result = validate_archive([shard(tmp_path, "s", 100, text)], time_budget_ms=10_000)
    check = result.check.shards[0]
    assert check.ok is False
    # Exactly on the bound is fine; only the 101 ms record is a problem.
    assert len(check.messages) == 1
    assert "above the declared bound" in check.messages[0]
    assert check.max_duration_ms == 101


def test_within_shard_duplicate_detected(tmp_path):
    text = row("dup") + row("dup")
    result = validate_archive([shard(tmp_path, "s", 100, text)], time_budget_ms=10_000)
    assert result.check.ok is False
    assert "duplicate request_id" in result.check.shards[0].messages[0]


def test_cross_shard_duplicate_detected(tmp_path):
    shards = [
        shard(tmp_path, "a", 100, row("shared")),
        shard(tmp_path, "b", 100, row("shared")),
    ]
    result = validate_archive(shards, time_budget_ms=10_000)
    assert result.check.ok is False
    assert result.store is None
    assert any("appears in both" in p for p in result.check.problems)
    # Per-shard checks themselves are fine.
    assert all(s.ok for s in result.check.shards)


def test_invalid_utf8_reported(tmp_path):
    path = tmp_path / "s.jsonl"
    path.write_bytes(b'{"request_id": "\xff", "path": "/x", "duration_ms": 1}\n')
    cfg = ShardConfig(id="s", label="s", path=path, latency_bound_ms=100)
    result = validate_archive([cfg], time_budget_ms=10_000)
    assert result.check.ok is False
    assert "not valid UTF-8" in result.check.shards[0].messages[0]


def test_budget_exceeded_fails(tmp_path):
    result = validate_archive(
        [shard(tmp_path, "s", 100, row("a"))],
        time_budget_ms=0,
    )
    assert result.check.ok is False
    assert any("above the configured budget" in p for p in result.check.problems)


def test_messages_capped_and_counted(tmp_path):
    text = "".join(f"bad line {i}\n" for i in range(MAX_MESSAGES_PER_SHARD + 3))
    result = validate_archive([shard(tmp_path, "s", 100, text)], time_budget_ms=10_000)
    check = result.check.shards[0]
    assert len(check.messages) == MAX_MESSAGES_PER_SHARD
    assert check.truncated_messages == 3


def test_check_serializes_to_json_safe_dict(tmp_path):
    import json

    result = validate_archive([shard(tmp_path, "s", 100, row("a"))], time_budget_ms=1000)
    payload = json.loads(json.dumps(result.check.to_dict()))
    assert payload["ok"] is True
    assert payload["shards"][0]["sha256"]
    assert payload["shards"][0]["size_bytes"] > 0
