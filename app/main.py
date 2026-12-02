"""FastAPI entry point for the slow-request triage page.

Startup no longer aborts when the mounted archive is broken.  Instead the app
starts in a *not ready* state, serves a diagnostics page that names the broken
shard and the reason, and only restores the slow-request query once a recheck of
the files currently mounted has passed.

Gate summary:

* ``GET /``            diagnostics when not ready, query form when ready.
* ``POST /recheck``    starts one recheck (or joins the running one), then
                       redirects to the diagnostics page for that check.
* ``GET /diag``        diagnostics page; keeps working while a recheck runs.
* ``POST /query``      slow-request query; 503 until ready.
* ``GET /api/query``   JSON query; 503 until ready.
* ``GET /healthz``     200 when ready, 503 otherwise.
"""

from __future__ import annotations

import pathlib
from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import HTMLResponse, JSONResponse, RedirectResponse
from fastapi.staticfiles import StaticFiles
from fastapi.templating import Jinja2Templates

from .config import ConfigError, Limits, ShardConfig, load_config
from .query import QueryOutcome, top_requests
from .recheck import ArchiveCoordinator

BASE_DIR = pathlib.Path(__file__).resolve().parent.parent
TEMPLATES_DIR = BASE_DIR / "app" / "templates"
STATIC_DIR = BASE_DIR / "app" / "static"

templates = Jinja2Templates(directory=str(TEMPLATES_DIR))

STATE: dict = {
    "shards": [],
    "limits": None,
    "coordinator": None,
    "config_error": None,
}


@asynccontextmanager
async def lifespan(app: FastAPI):
    try:
        shards, limits = load_config()
    except ConfigError as exc:
        # Even a broken config should still yield a diagnostics page.
        STATE.update(shards=[], limits=None, coordinator=None, config_error=str(exc))
        yield
        return
    coordinator = ArchiveCoordinator(shards, limits)
    coordinator.initial_validation()
    STATE.update(
        shards=shards, limits=limits, coordinator=coordinator, config_error=None
    )
    try:
        yield
    finally:
        await coordinator.shutdown()


app = FastAPI(title="慢请求排查 / Slow request triage", lifespan=lifespan)
app.mount("/static", StaticFiles(directory=str(STATIC_DIR)), name="static")


def _coordinator() -> ArchiveCoordinator:
    coordinator = STATE.get("coordinator")
    if coordinator is None:
        raise HTTPException(
            status_code=503,
            detail=STATE.get("config_error") or "shard configuration not loaded",
        )
    return coordinator


def _shards() -> list[ShardConfig]:
    shards = STATE.get("shards")
    if not shards:
        raise HTTPException(
            status_code=503,
            detail=STATE.get("config_error") or "shard configuration not loaded",
        )
    return shards


def _limits() -> Limits:
    limits = STATE.get("limits")
    if limits is None:
        raise HTTPException(
            status_code=503,
            detail=STATE.get("config_error") or "shard configuration not loaded",
        )
    return limits


def _require_ready(coordinator: ArchiveCoordinator) -> None:
    if coordinator.ready:
        return
    status = coordinator.status()
    detail = {
        "error": "archive not validated; slow-request queries are disabled",
        "status": status["status"],
        "last_error": status["last_error"],
        "check_id": (status["check"] or {}).get("check_id"),
    }
    raise HTTPException(status_code=503, detail=detail)


def _store(coordinator: ArchiveCoordinator):
    store = coordinator.store
    if store is None:
        raise HTTPException(status_code=503, detail="shard data not loaded")
    return store


def _parse_bool(raw: object) -> bool:
    return str(raw).lower() in {"1", "true", "on", "yes"}


def apply_overrides(
    shards: list[ShardConfig],
    delays: dict[str, int],
    fails: dict[str, bool],
    hangs: dict[str, bool],
) -> list[ShardConfig]:
    """Overlay per-request simulated faults onto the configured shards."""
    out: list[ShardConfig] = []
    for cfg in shards:
        if fails.get(cfg.id) and hangs.get(cfg.id):
            raise ValueError(f"shard {cfg.id}: cannot both fail and hang")
        out.append(
            cfg.with_faults(
                delay_ms=delays.get(cfg.id, cfg.delay_ms),
                fail=fails.get(cfg.id, cfg.fail),
                hang=hangs.get(cfg.id, cfg.hang),
            )
        )
    return out


def _validate(top_n: int, timeout_ms: int, delays: dict[str, int]) -> None:
    limits = _limits()
    if not 1 <= top_n <= limits.max_top_n:
        raise ValueError(f"top_n must be between 1 and {limits.max_top_n}")
    if not 1 <= timeout_ms <= limits.max_query_timeout_ms:
        raise ValueError(f"timeout_ms must be between 1 and {limits.max_query_timeout_ms}")
    for shard_id, delay in delays.items():
        if not 0 <= delay <= limits.max_injected_delay_ms:
            raise ValueError(
                f"delay for {shard_id} must be between 0 and {limits.max_injected_delay_ms} ms"
            )


async def run_query(
    coordinator: ArchiveCoordinator,
    *,
    top_n: int,
    timeout_ms: int,
    delays: dict[str, int],
    fails: dict[str, bool],
    hangs: dict[str, bool],
) -> QueryOutcome:
    _require_ready(coordinator)
    _validate(top_n, timeout_ms, delays)
    shards = apply_overrides(_shards(), delays, fails, hangs)
    return await top_requests(
        shards,
        _store(coordinator),
        top_n=top_n,
        timeout_ms=timeout_ms,
    )


def _form_state(shards: list[ShardConfig], form) -> dict:
    return {
        "top_n": form.get("top_n", "10") if form is not None else 10,
        "timeout_ms": form.get("timeout_ms", "3000") if form is not None else 3000,
        "delays": {
            cfg.id: (form.get(f"delay_{cfg.id}", "0") if form is not None else cfg.delay_ms)
            for cfg in shards
        },
        "fails": {
            cfg.id: (
                _parse_bool(form.get(f"fail_{cfg.id}")) if form is not None else cfg.fail
            )
            for cfg in shards
        },
        "hangs": {
            cfg.id: (
                _parse_bool(form.get(f"hang_{cfg.id}")) if form is not None else cfg.hang
            )
            for cfg in shards
        },
    }


def _diagnostics_context(request: Request, check_id: str | None) -> dict:
    coordinator: ArchiveCoordinator | None = STATE.get("coordinator")
    status = (
        coordinator.status()
        if coordinator is not None
        else {
            "status": "unknown",
            "ready": False,
            "validated": False,
            "generation": 0,
            "last_error": STATE.get("config_error"),
            "check": None,
            "running_check_id": None,
            "running_elapsed_ms": None,
        }
    )
    check = status["check"]
    selected = check
    selected_running = False
    stale = False
    if check_id:
        if check is not None and check["check_id"] == check_id:
            selected = check
            selected_running = status["status"] == "running"
        elif status.get("running_check_id") == check_id:
            selected = None
            selected_running = True
        elif check is not None:
            # The requested check is gone (e.g. process restart); show the
            # latest known result rather than a blank page.
            selected = check
            stale = True
        else:
            selected = None
            selected_running = False
    return {
        "request": request,
        "shards": STATE.get("shards", []),
        "limits": STATE.get("limits"),
        "status": status,
        "check": selected,
        "running": status["status"] == "running" or selected_running,
        "stale": stale,
        "config_error": STATE.get("config_error"),
    }


@app.get("/", response_class=HTMLResponse)
async def index(request: Request):
    coordinator: ArchiveCoordinator | None = STATE.get("coordinator")
    if coordinator is None or not coordinator.ready:
        return templates.TemplateResponse(
            request, "diagnostics.html", _diagnostics_context(request, None)
        )
    return templates.TemplateResponse(
        request,
        "index.html",
        {
            "shards": _shards(),
            "limits": _limits(),
            "form": _form_state(_shards(), None),
            "outcome": None,
            "error": None,
            "recheck": {"status": coordinator.status()["status"], "check_id": None},
        },
    )


@app.get("/diag", response_class=HTMLResponse)
async def diagnostics(request: Request, check: str | None = None):
    return templates.TemplateResponse(
        request, "diagnostics.html", _diagnostics_context(request, check)
    )


@app.post("/recheck")
async def recheck_form(request: Request):
    form = await request.form()
    # The submitting page records which check it was rendered from.  A page
    # rendered before recovery is stale; submitting it shows "already ready"
    # without re-reading.  A page rendered from the current successful check,
    # or an explicit ``force``, re-reads the current mount.
    seen = str(form.get("seen_check_id") or "") or None
    force = _parse_bool(form.get("force"))
    coordinator = _coordinator()
    handle = await coordinator.request_recheck(force=force, seen_check_id=seen)
    if handle.status != "ready":
        await coordinator.wait(handle)
    return RedirectResponse(f"/diag?check={handle.check_id}", status_code=303)


def _status_json(status: dict) -> dict:
    """Status payload with the query gate reported separately from the check.

    ``check.ok`` describes the last completed check; ``ready``/``status``
    describe whether queries are served *right now* (a running recheck closes
    the gate).  ``validated`` reports the last completed check's verdict so a
    diagnostics page can still show "already ready" while nothing runs.
    """
    return {
        "status": status["status"],
        "ready": status["ready"],
        "validated": status.get("validated", False),
        "running_check_id": status["running_check_id"],
        "running_elapsed_ms": status["running_elapsed_ms"],
        "last_error": status["last_error"],
        "generation": status["generation"],
        "check": status["check"],
        "record_count": status["record_count"],
    }


@app.get("/api/status")
async def api_status():
    coordinator = _coordinator()
    return JSONResponse(_status_json(coordinator.status()))


@app.post("/api/recheck")
async def api_recheck(force: bool = False, seen_check_id: str | None = None):
    coordinator = _coordinator()
    handle = await coordinator.request_recheck(force=force, seen_check_id=seen_check_id)
    payload = _status_json(coordinator.status())
    payload["check_id"] = handle.check_id
    payload["joined"] = handle.status
    return JSONResponse(payload, status_code=202 if handle.status != "ready" else 200)


@app.get("/api/recheck/{check_id}")
async def api_recheck_result(check_id: str):
    coordinator = _coordinator()
    status = _status_json(coordinator.status())
    running_id = status.get("running_check_id")
    if running_id == check_id:
        return JSONResponse(
            {"status": "running", "check_id": check_id, "check": None}, status_code=202
        )
    check = status.get("check")
    if check is not None and check["check_id"] == check_id:
        result_status = "ready" if status["validated"] else "failed"
        return JSONResponse(
            {"status": result_status, "check_id": check_id, "check": check}
        )
    raise HTTPException(status_code=404, detail=f"unknown check id {check_id!r}")


@app.post("/query", response_class=HTMLResponse)
async def query_form(request: Request):
    form = await request.form()
    shards = _shards()
    limits = _limits()
    coordinator = _coordinator()
    try:
        _require_ready(coordinator)
        top_n = int(form.get("top_n", "10"))
        timeout_ms = int(form.get("timeout_ms", "3000"))
        delays = {}
        fails = {}
        hangs = {}
        for cfg in shards:
            delays[cfg.id] = int(form.get(f"delay_{cfg.id}", "0") or 0)
            fails[cfg.id] = _parse_bool(form.get(f"fail_{cfg.id}"))
            hangs[cfg.id] = _parse_bool(form.get(f"hang_{cfg.id}"))
        outcome = await run_query(
            coordinator,
            top_n=top_n,
            timeout_ms=timeout_ms,
            delays=delays,
            fails=fails,
            hangs=hangs,
        )
    except HTTPException:
        return templates.TemplateResponse(
            request, "diagnostics.html", _diagnostics_context(request, None), status_code=503
        )
    except (ValueError, ConfigError) as exc:
        return templates.TemplateResponse(
            request,
            "index.html",
            {
                "shards": shards,
                "limits": limits,
                "form": _form_state(shards, form),
                "outcome": None,
                "error": str(exc),
                "recheck": {"status": coordinator.status()["status"], "check_id": None},
            },
            status_code=400,
        )
    return templates.TemplateResponse(
        request,
        "index.html",
        {
            "shards": shards,
            "limits": limits,
            "form": {
                "top_n": top_n,
                "timeout_ms": timeout_ms,
                "delays": delays,
                "fails": fails,
                "hangs": hangs,
            },
            "outcome": outcome,
            "error": None,
            "recheck": {"status": coordinator.status()["status"], "check_id": None},
        },
    )


@app.get("/api/query")
async def api_query(
    top_n: int = 10,
    timeout_ms: int = 3000,
    delay: str | None = None,
    fail: str | None = None,
    hang: str | None = None,
):
    """JSON API.

    ``delay``/``fail``/``hang`` accept comma separated shard ids, e.g.
    ``?delay=search:800,audit:200&fail=billing``.
    """
    coordinator = _coordinator()
    _require_ready(coordinator)
    delays: dict[str, int] = {}
    fails: dict[str, bool] = {}
    hangs: dict[str, bool] = {}
    known = {cfg.id for cfg in _shards()}
    try:
        for item in (delay or "").split(","):
            item = item.strip()
            if not item:
                continue
            shard_id, _, value = item.partition(":")
            if shard_id not in known:
                raise ValueError(f"unknown shard {shard_id!r}")
            delays[shard_id] = int(value or "0")
        for name, target in ((fail, fails), (hang, hangs)):
            for shard_id in (name or "").split(","):
                shard_id = shard_id.strip()
                if not shard_id:
                    continue
                if shard_id not in known:
                    raise ValueError(f"unknown shard {shard_id!r}")
                target[shard_id] = True
        outcome = await run_query(
            coordinator,
            top_n=top_n,
            timeout_ms=timeout_ms,
            delays=delays,
            fails=fails,
            hangs=hangs,
        )
    except (ValueError, ConfigError) as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    return JSONResponse(_outcome_json(outcome))


def _outcome_json(outcome: QueryOutcome) -> dict:
    return {
        "complete": outcome.complete,
        "stop_reason": outcome.stop_reason,
        "cutoff_ms": outcome.cutoff_ms,
        "elapsed_ms": outcome.elapsed_ms,
        "requested_top_n": outcome.requested_top_n,
        "received_count": outcome.received_count,
        "rows": [row.to_dict() for row in outcome.rows],
        "shards": [s.to_dict() for s in outcome.shards],
        "undecided": [u.to_dict() for u in outcome.undecided],
        "notes": list(outcome.notes),
    }


@app.get("/healthz")
async def healthz():
    coordinator: ArchiveCoordinator | None = STATE.get("coordinator")
    if coordinator is None:
        return JSONResponse(
            {
                "ok": False,
                "status": "unknown",
                "error": STATE.get("config_error") or "shard configuration not loaded",
            },
            status_code=503,
        )
    status = coordinator.status()
    if not coordinator.ready:
        return JSONResponse(
            {
                "ok": False,
                "status": status["status"],
                "error": status["last_error"],
                "check_id": (status["check"] or {}).get("check_id"),
                "generation": status["generation"],
            },
            status_code=503,
        )
    return {
        "ok": True,
        "records": len(coordinator.store),
        "generation": status["generation"],
    }
