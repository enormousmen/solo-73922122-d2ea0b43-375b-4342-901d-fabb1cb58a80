"""Diagnostics page, recheck single-flight, and readiness-gate tests."""

from __future__ import annotations

import asyncio
import contextlib
import pathlib
import threading

import httpx2 as httpx
import pytest
from fastapi.testclient import TestClient

import app.main as main_module
from app.main import app
from tests.archive_helpers import archive, build_archive, client  # noqa: F401 - fixtures


def _reset_state() -> None:
    main_module.STATE.update(shards=[], limits=None, coordinator=None, config_error=None)


@pytest.fixture()
def broken_client(tmp_path, monkeypatch):
    """App whose archive is broken *before* startup, so it starts not ready."""
    config_path = build_archive(tmp_path)
    search = tmp_path / "shards" / "search.jsonl"
    search.write_text(search.read_text(encoding="utf-8") + "this is not json\n", encoding="utf-8")
    real_load_config = main_module.load_config
    monkeypatch.setattr(main_module, "load_config", lambda: real_load_config(config_path))
    with TestClient(app) as c:
        yield c
    _reset_state()


def _force(client, path: str, seen_check_id: str | None = None):
    """Submit a deliberate recheck (the diagnostics page's button)."""
    data = {"force": "1"}
    if seen_check_id is not None:
        data["seen_check_id"] = seen_check_id
    return client.post(path, data=data, follow_redirects=True)


def test_startup_with_missing_file_still_serves_diagnostics(tmp_path, monkeypatch):
    config_path = build_archive(tmp_path)
    (tmp_path / "shards" / "audit.jsonl").unlink()
    real_load_config = main_module.load_config
    monkeypatch.setattr(main_module, "load_config", lambda: real_load_config(config_path))
    with TestClient(app) as c:
        resp = c.get("/")
        assert resp.status_code == 200
        assert "档案诊断" in resp.text
        assert "未就绪" in resp.text
        assert "audit" in resp.text
        assert "cannot read" in resp.text
        assert c.get("/healthz").status_code == 503
        assert c.get("/api/query").status_code == 503
    _reset_state()


def test_bad_line_diagnostics_names_shard_and_line(broken_client):
    resp = broken_client.get("/")
    assert resp.status_code == 200
    assert "invalid JSON" in resp.text
    assert "search" in resp.text
    # The exact line number must be shown so the operator can fix it.
    assert "line 32" in resp.text
    assert broken_client.get("/healthz").status_code == 503


def test_recheck_failure_then_fix_then_ready(broken_client, tmp_path):
    search = tmp_path / "shards" / "search.jsonl"
    # First recheck: still broken, must fail and stay 503.
    resp = _force(broken_client, "/recheck")
    assert resp.status_code == 200
    assert "校验未通过" in resp.text
    assert broken_client.get("/healthz").status_code == 503

    # Operator fixes the mounted file on the host.
    search.write_text(
        search.read_text(encoding="utf-8").rsplit("this is not json", 1)[0],
        encoding="utf-8",
    )

    resp = _force(broken_client, "/recheck")
    assert resp.status_code == 200
    assert "校验通过" in resp.text
    assert "已就绪" in resp.text
    assert broken_client.get("/healthz").status_code == 200
    assert broken_client.get("/api/query").status_code == 200
    assert "查询可用" in broken_client.get("/").text


def test_recheck_uses_current_mount_not_cached_data(client, tmp_path):
    """A recheck must see a file replaced after startup."""
    path = tmp_path / "shards" / "billing.jsonl"
    path.write_text("this is not json\n", encoding="utf-8")
    resp = _force(client, "/recheck")
    assert "校验未通过" in resp.text
    assert client.get("/healthz").status_code == 503

    # Replace with fully valid content (different from startup data).
    path.write_text(
        '{"request_id": "billing-new", "path": "/api/new", "duration_ms": 1.0}\n',
        encoding="utf-8",
    )
    resp = _force(client, "/recheck")
    assert "校验通过" in resp.text
    data = client.get("/api/status").json()
    assert data["status"] == "ready"
    check = data["check"]
    billing = next(s for s in check["shards"] if s["shard_id"] == "billing")
    assert billing["records"] == 1


def test_over_bound_and_cross_shard_duplicate_reported(client, tmp_path):
    path = tmp_path / "shards" / "checkout.jsonl"
    # checkout's configured bound is 800 in the temporary archive.
    path.write_text(
        path.read_text(encoding="utf-8")
        + '{"request_id": "too-slow", "path": "/api/x", "duration_ms": 801}\n',
        encoding="utf-8",
    )
    resp = _force(client, "/recheck")
    assert "校验未通过" in resp.text
    assert "above the declared bound" in resp.text
    data = client.get("/api/status").json()
    assert data["status"] == "failed"
    assert data["ready"] is False

    # Fix the bound violation, introduce a cross-shard duplicate instead.
    path.write_text(
        '{"request_id": "notify-0001", "path": "/api/x", "duration_ms": 1.0}\n',
        encoding="utf-8",
    )
    resp = _force(client, "/recheck")
    assert "校验未通过" in resp.text
    assert "appears in both" in resp.text


def test_elapsed_time_is_reported_against_budget(client):
    resp = _force(client, "/recheck")
    assert "校验通过" in resp.text
    check = client.get("/api/status").json()["check"]
    assert check["elapsed_ms"] >= 0
    assert check["time_budget_ms"] == 8000
    assert "耗时" in resp.text


def test_ready_recheck_from_old_diagnostics_page_is_immediate(client, tmp_path):
    """After recovery, resubmitting the stale page must not re-read files."""
    _force(client, "/recheck")
    check_id = client.get("/api/status").json()["check"]["check_id"]

    # Make the file unreadable *after* ready.  An old diagnostics page (its
    # ``seen_check_id`` is the failed pre-recovery check, not the successful
    # one) must answer "already ready" from the existing result instead of
    # re-reading.
    path = tmp_path / "shards" / "api-edge.jsonl"
    path.rename(path.with_suffix(".gone"))
    resp = client.post(
        "/recheck", data={"seen_check_id": "startup-old-page"}, follow_redirects=True
    )
    assert resp.status_code == 200
    assert "已就绪" in resp.text
    assert "校验通过" in resp.text
    assert client.get("/api/status").json()["check"]["check_id"] == check_id
    path.with_suffix(".gone").rename(path)


def test_current_page_recheck_while_ready_re_reads_mount(client, tmp_path):
    """A page rendered from the current successful check re-reads on submit."""
    _force(client, "/recheck")
    check_id = client.get("/api/status").json()["check"]["check_id"]
    path = tmp_path / "shards" / "api-edge.jsonl"
    path.write_text("this is not json\n", encoding="utf-8")
    resp = client.post(
        "/recheck", data={"seen_check_id": check_id}, follow_redirects=True
    )
    assert "校验未通过" in resp.text
    assert client.get("/healthz").status_code == 503


def test_forced_recheck_re_reads_even_without_seen_id(client, tmp_path):
    """The 复检 button (force=1) re-reads even when already ready."""
    path = tmp_path / "shards" / "api-edge.jsonl"
    path.write_text("this is not json\n", encoding="utf-8")
    resp = _force(client, "/recheck")
    assert "校验未通过" in resp.text
    assert client.get("/healthz").status_code == 503


# ---------------------------------------------------------------------------
# Concurrency: drive the real ASGI app from one event loop.
# ---------------------------------------------------------------------------


@contextlib.asynccontextmanager
async def _async_app(tmp_path, monkeypatch):
    config_path = build_archive(tmp_path)
    real_load_config = main_module.load_config
    monkeypatch.setattr(main_module, "load_config", lambda: real_load_config(config_path))
    transport = httpx.ASGITransport(app=app)
    try:
        async with app.router.lifespan_context(app):
            async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
                yield client
    finally:
        _reset_state()


def test_concurrent_rechecks_execute_once_and_share_result(tmp_path, monkeypatch):
    calls = 0
    gate = threading.Event()

    def slow_validate(shards, *, check_id, time_budget_ms):
        from app.archive import validate_archive

        nonlocal calls
        calls += 1
        gate.wait(timeout=5)
        return validate_archive(shards, check_id=check_id, time_budget_ms=time_budget_ms)

    async def scenario():
        async with _async_app(tmp_path, monkeypatch) as client:
            # Break the archive after startup.
            (tmp_path / "shards" / "audit.jsonl").unlink()
            monkeypatch.setattr("app.recheck.validate_archive", slow_validate)
            coordinator = main_module.STATE["coordinator"]

            handles = await asyncio.gather(
                coordinator.request_recheck(force=True),
                coordinator.request_recheck(force=True),
                coordinator.request_recheck(force=True),
            )
            started = [h for h in handles if h.status == "started"]
            joined = [h for h in handles if h.status == "running"]
            assert len(started) == 1
            assert len(joined) == 2
            assert {h.check_id for h in handles} == {started[0].check_id}
            assert all(h.task is started[0].task for h in handles)

            # The diagnostics page must stay reachable while the worker
            # blocks in its worker thread.
            resp = await client.get("/")
            assert resp.status_code == 200
            assert "复检进行中" in resp.text
            # ...and the JSON status shows the same in-flight check.
            resp = await client.get("/api/status")
            assert resp.json()["status"] == "running"
            assert resp.json()["running_check_id"] == started[0].check_id
            # Queries stay gated while validation runs.
            assert (await client.get("/healthz")).status_code == 503

            gate.set()
            results = await asyncio.gather(*(coordinator.wait(h) for h in handles))
            assert calls == 1
            assert all(r is results[0] for r in results)
            assert results[0].check.ok is False

            # Same check id is retrievable afterwards.
            resp = await client.get(f"/api/recheck/{started[0].check_id}")
            assert resp.status_code == 200
            assert resp.json()["check"]["check_id"] == started[0].check_id
            assert (await client.get("/healthz")).status_code == 503

    asyncio.run(scenario())


def test_http_requests_during_recheck_all_join_the_same_check(tmp_path, monkeypatch):
    """Two browsers posting ``/recheck`` at the same time get one execution."""
    calls = 0
    gate = threading.Event()

    def slow_validate(shards, *, check_id, time_budget_ms):
        from app.archive import validate_archive

        nonlocal calls
        calls += 1
        gate.wait(timeout=5)
        return validate_archive(shards, check_id=check_id, time_budget_ms=time_budget_ms)

    async def scenario():
        async with _async_app(tmp_path, monkeypatch) as client:
            (tmp_path / "shards" / "audit.jsonl").unlink()
            monkeypatch.setattr("app.recheck.validate_archive", slow_validate)

            first = asyncio.create_task(
                client.post("/recheck", data={"force": "1"}, follow_redirects=False)
            )
            # Let the first request reach the coordinator and start the worker.
            await asyncio.sleep(0.05)
            second = asyncio.create_task(
                client.post("/recheck", data={"force": "1"}, follow_redirects=False)
            )
            await asyncio.sleep(0.05)

            coordinator = main_module.STATE["coordinator"]
            running_id = coordinator.status()["running_check_id"]
            assert running_id is not None
            assert (await client.get("/api/status")).json()["status"] == "running"
            assert (await client.get("/")).status_code == 200

            gate.set()
            r1, r2 = await asyncio.gather(first, second)
            assert calls == 1
            assert r1.status_code == 303 and r2.status_code == 303
            # Both redirect to the same check id -- one shared result.
            loc1 = r1.headers["location"]
            loc2 = r2.headers["location"]
            assert loc1 == loc2 == f"/diag?check={running_id}"
            page = await client.get(loc1)
            assert "校验未通过" in page.text
            assert (await client.get("/healthz")).status_code == 503

    asyncio.run(scenario())


def test_query_and_health_503_until_recheck_passes(tmp_path, monkeypatch):
    async def scenario():
        async with _async_app(tmp_path, monkeypatch) as client:
            assert (await client.get("/api/query")).status_code == 200
            assert (await client.get("/healthz")).status_code == 200
            (tmp_path / "shards" / "audit.jsonl").unlink()
            resp = await client.post("/recheck", data={"force": "1"})
            assert resp.status_code == 303
            assert (await client.get("/healthz")).status_code == 503

            # Fix it and recheck again from a fresh request.
            build_audit = next(
                s for s in (await client.get("/api/status")).json()["check"]["shards"]
                if s["shard_id"] == "audit"
            )
            pathlib.Path(build_audit["path"]).write_text(
                '{"request_id": "audit-new", "path": "/api/x", "duration_ms": 1.0}\n',
                encoding="utf-8",
            )
            resp = await client.post("/recheck", data={"force": "1"})
            assert resp.status_code == 303
            assert (await client.get("/healthz")).status_code == 200
            assert (await client.get("/api/query")).status_code == 200

    asyncio.run(scenario())
