"""Helpers for building an app against a temporary shard archive."""

from __future__ import annotations

import pathlib

import pytest
from fastapi.testclient import TestClient

import app.main as main_module
from app.main import app

SHARD_IDS = ("api-edge", "search", "checkout", "billing", "notify", "audit")


def make_shard_file(path: pathlib.Path, bound: int, count: int, prefix: str) -> str:
    rows = [
        f'{{"request_id": "{prefix}-{i:04d}", "path": "/api/x", "duration_ms": {bound / 2}}}'
        for i in range(1, count + 1)
    ]
    rows.append(
        f'{{"request_id": "{prefix}-top", "path": "/api/x", "duration_ms": {bound}}}'
    )
    path.write_text("\n".join(rows) + "\n", encoding="utf-8")
    return str(path)


def build_archive(tmp_path: pathlib.Path) -> pathlib.Path:
    """Copy ``config/`` and built shard files into ``tmp_path``.

    Every shard has a distinct request-id prefix so the archive passes
    cross-shard uniqueness out of the box.
    """
    shard_dir = tmp_path / "shards"
    shard_dir.mkdir()
    config_dir = tmp_path / "config"
    config_dir.mkdir()

    lines = [
        "limits:",
        "  max_top_n: 500",
        "  max_query_timeout_ms: 30000",
        "  max_injected_delay_ms: 30000",
        "  max_recheck_ms: 8000",
        "shards:",
    ]
    for index, shard_id in enumerate(SHARD_IDS):
        bound = 900 - index * 50
        count = 30
        file_path = make_shard_file(
            shard_dir / f"{shard_id}.jsonl", bound, count, shard_id
        )
        lines.extend([
            f"  - id: {shard_id}",
            f"    label: {shard_id}",
            f"    file: ../shards/{shard_id}.jsonl",
            f"    latency_bound_ms: {bound}",
        ])
    (config_dir / "shards.yaml").write_text("\n".join(lines) + "\n", encoding="utf-8")
    return config_dir / "shards.yaml"


@pytest.fixture()
def archive(tmp_path, monkeypatch):
    config_path = build_archive(tmp_path)
    real_load_config = main_module.load_config
    # ``app.main`` calls ``load_config()`` with no argument, so rebind the
    # name inside that module to load the temporary archive instead.
    monkeypatch.setattr(
        main_module, "load_config", lambda: real_load_config(config_path)
    )
    return config_path


@pytest.fixture()
def client(archive):
    with TestClient(app) as c:
        yield c
    main_module.STATE.update(shards=[], limits=None, coordinator=None, config_error=None)
