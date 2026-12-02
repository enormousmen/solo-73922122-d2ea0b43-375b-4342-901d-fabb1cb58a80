"""Tests for config loading and shard parsing / invariant checks."""

from __future__ import annotations

import pathlib

import pytest

from app.config import ConfigError, load_config
from app.store import ShardDataError, ShardStore, parse_shard_lines


def write(tmp_path: pathlib.Path, name: str, text: str) -> pathlib.Path:
    path = tmp_path / name
    path.write_text(text, encoding="utf-8")
    return path


def test_default_config_loads():
    shards, limits = load_config()
    assert len(shards) == 6
    assert all(s.latency_bound_ms > 0 for s in shards)
    assert limits.max_top_n >= 1


def test_parse_rejects_bad_json(tmp_path):
    path = write(tmp_path, "s.jsonl", '{"request_id": "a", "path": "/x", "duration_ms": 1}\nnot json\n')
    with pytest.raises(ShardDataError, match="invalid JSON"):
        parse_shard_lines(path, "s")


def test_parse_rejects_missing_fields(tmp_path):
    path = write(tmp_path, "s.jsonl", '{"request_id": "a", "path": "/x"}\n')
    with pytest.raises(ShardDataError, match="duration_ms"):
        parse_shard_lines(path, "s")


def test_parse_rejects_negative_duration(tmp_path):
    path = write(tmp_path, "s.jsonl", '{"request_id": "a", "path": "/x", "duration_ms": -1}\n')
    with pytest.raises(ShardDataError, match=">= 0"):
        parse_shard_lines(path, "s")


def test_parse_rejects_duplicate_request_id(tmp_path):
    row = '{"request_id": "a", "path": "/x", "duration_ms": 1}\n'
    path = write(tmp_path, "s.jsonl", row + row)
    with pytest.raises(ShardDataError, match="duplicate"):
        parse_shard_lines(path, "s")


def test_store_rejects_record_above_declared_bound(tmp_path):
    cfg_text = """
shards:
  - id: s1
    file: s1.jsonl
    latency_bound_ms: 100
"""
    write(tmp_path, "shards.yaml", cfg_text)
    write(tmp_path, "s1.jsonl", '{"request_id": "a", "path": "/x", "duration_ms": 101}\n')
    shards, _ = load_config(tmp_path / "shards.yaml")
    with pytest.raises(ShardDataError, match="above the declared bound"):
        ShardStore.load(shards)


def test_store_rejects_cross_shard_duplicate_id(tmp_path):
    cfg_text = """
shards:
  - id: s1
    file: s1.jsonl
    latency_bound_ms: 100
  - id: s2
    file: s2.jsonl
    latency_bound_ms: 100
"""
    write(tmp_path, "shards.yaml", cfg_text)
    write(tmp_path, "s1.jsonl", '{"request_id": "a", "path": "/x", "duration_ms": 1}\n')
    write(tmp_path, "s2.jsonl", '{"request_id": "a", "path": "/x", "duration_ms": 2}\n')
    shards, _ = load_config(tmp_path / "shards.yaml")
    with pytest.raises(ShardDataError, match="appears in both"):
        ShardStore.load(shards)


def test_config_rejects_duplicate_shard_id(tmp_path):
    cfg_text = """
shards:
  - id: s1
    file: a.jsonl
    latency_bound_ms: 10
  - id: s1
    file: b.jsonl
    latency_bound_ms: 10
"""
    write(tmp_path, "shards.yaml", cfg_text)
    with pytest.raises(ConfigError, match="duplicate shard id"):
        load_config(tmp_path / "shards.yaml")


def test_config_rejects_unknown_fault_shard(tmp_path):
    cfg_text = """
shards:
  - id: s1
    file: a.jsonl
    latency_bound_ms: 10
fault_injection:
  ghost:
    delay_ms: 10
"""
    write(tmp_path, "shards.yaml", cfg_text)
    with pytest.raises(ConfigError, match="unknown shards"):
        load_config(tmp_path / "shards.yaml")


def test_config_rejects_fail_and_hang(tmp_path):
    cfg_text = """
shards:
  - id: s1
    file: a.jsonl
    latency_bound_ms: 10
fault_injection:
  s1:
    fail: true
    hang: true
"""
    write(tmp_path, "shards.yaml", cfg_text)
    with pytest.raises(ConfigError, match="mutually exclusive"):
        load_config(tmp_path / "shards.yaml")
