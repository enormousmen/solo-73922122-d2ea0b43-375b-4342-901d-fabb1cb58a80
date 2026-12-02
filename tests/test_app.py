"""End-to-end tests against the FastAPI app (in-process, no network)."""

from __future__ import annotations

import pytest
from fastapi.testclient import TestClient

from app.main import app


@pytest.fixture()
def client():
    with TestClient(app) as c:
        yield c


def test_index_renders_shard_controls(client):
    resp = client.get("/")
    assert resp.status_code == 200
    body = resp.text
    for shard in ("api-edge", "search", "checkout", "billing", "notify", "audit"):
        assert f'name="delay_{shard}"' in body
    assert "榜单" in body


def test_api_query_complete_and_sorted(client):
    resp = client.get("/api/query", params={"top_n": 20, "timeout_ms": 5000})
    assert resp.status_code == 200
    data = resp.json()
    assert data["complete"] is True
    rows = data["rows"]
    assert len(rows) == 20
    assert rows == sorted(rows, key=lambda r: (-r["duration_ms"], r["request_id"]))


def test_api_query_failed_shard_below_cutoff_stays_complete(client):
    resp = client.get(
        "/api/query",
        params={"top_n": 3, "timeout_ms": 2000, "fail": "notify,audit"},
    )
    assert resp.status_code == 200
    data = resp.json()
    assert data["complete"] is True
    assert data["undecided"] == []


def test_api_query_slow_low_bound_shard_pruned_early(client):
    resp = client.get(
        "/api/query",
        params={"top_n": 3, "timeout_ms": 4000, "delay": "notify:2000,audit:2000"},
    )
    data = resp.json()
    assert data["complete"] is True
    assert data["stop_reason"] == "early"
    assert data["elapsed_ms"] < 1500
    states = {s["shard_id"]: s["state"] for s in data["shards"]}
    assert states["notify"] == "pruned"
    assert states["audit"] == "pruned"


def test_api_query_hung_high_bound_shard_incomplete(client):
    resp = client.get(
        "/api/query",
        params={"top_n": 50, "timeout_ms": 300, "hang": "api-edge"},
    )
    data = resp.json()
    assert data["complete"] is False
    assert data["stop_reason"] == "deadline"
    assert [u["shard_id"] for u in data["undecided"]] == ["api-edge"]
    assert data["undecided"][0]["state"] == "timeout"
    assert len(data["rows"]) == 50
    assert data["elapsed_ms"] < 1500


def test_api_query_rejects_bad_parameters(client):
    assert client.get("/api/query", params={"top_n": 0}).status_code == 400
    assert client.get("/api/query", params={"timeout_ms": 999999}).status_code == 400
    assert client.get("/api/query", params={"delay": "nope:10"}).status_code == 400
    assert client.get("/api/query", params={"delay": "notify:-1"}).status_code == 400


def test_form_query_renders_incomplete_banner(client):
    form = {"top_n": "50", "timeout_ms": "300"}
    for shard in ("api-edge", "search", "checkout", "billing", "notify", "audit"):
        form[f"delay_{shard}"] = "0"
    form["hang_api-edge"] = "on"
    resp = client.post("/query", data=form)
    assert resp.status_code == 200
    assert "榜单不完整" in resp.text
    assert "仍可能改变榜单的分片" in resp.text
    assert "api-edge" in resp.text


def test_form_query_renders_complete_pruned_banner(client):
    form = {"top_n": "3", "timeout_ms": "4000"}
    for shard in ("api-edge", "search", "checkout", "billing", "notify", "audit"):
        form[f"delay_{shard}"] = "0"
    form["delay_notify"] = "2000"
    form["delay_audit"] = "2000"
    resp = client.post("/query", data=form)
    assert resp.status_code == 200
    assert "榜单完整" in resp.text
    assert "上界剪枝提前返回" in resp.text


def test_form_query_rejects_hang_and_fail_together(client):
    form = {"top_n": "3", "timeout_ms": "1000"}
    for shard in ("api-edge", "search", "checkout", "billing", "notify", "audit"):
        form[f"delay_{shard}"] = "0"
    form["fail_notify"] = "on"
    form["hang_notify"] = "on"
    resp = client.post("/query", data=form)
    assert resp.status_code == 400
    assert "参数有误" in resp.text


def test_healthz(client):
    data = client.get("/healthz").json()
    assert data["ok"] is True and data["records"] > 0
