"""FastAPI entry point for the slow-request triage page."""

from __future__ import annotations

import pathlib
from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import HTMLResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from fastapi.templating import Jinja2Templates

from .config import ConfigError, ShardConfig, load_config
from .query import QueryOutcome, top_requests
from .store import ShardDataError, ShardStore

BASE_DIR = pathlib.Path(__file__).resolve().parent.parent
TEMPLATES_DIR = BASE_DIR / "app" / "templates"
STATIC_DIR = BASE_DIR / "app" / "static"

templates = Jinja2Templates(directory=str(TEMPLATES_DIR))

STATE: dict = {"shards": [], "limits": None, "store": None}


@asynccontextmanager
async def lifespan(app: FastAPI):
    shards, limits = load_config()
    try:
        store = ShardStore.load(shards)
    except ShardDataError as exc:
        raise RuntimeError(f"cannot start: {exc}") from exc
    STATE.update(shards=shards, limits=limits, store=store)
    yield


app = FastAPI(title="慢请求排查 / Slow request triage", lifespan=lifespan)
app.mount("/static", StaticFiles(directory=str(STATIC_DIR)), name="static")


def _shards() -> list[ShardConfig]:
    shards = STATE.get("shards")
    if not shards:
        raise HTTPException(status_code=503, detail="shard configuration not loaded")
    return shards


def _limits():
    limits = STATE.get("limits")
    if limits is None:
        raise HTTPException(status_code=503, detail="shard configuration not loaded")
    return limits


def _store() -> ShardStore:
    store = STATE.get("store")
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
    *,
    top_n: int,
    timeout_ms: int,
    delays: dict[str, int],
    fails: dict[str, bool],
    hangs: dict[str, bool],
) -> QueryOutcome:
    _validate(top_n, timeout_ms, delays)
    shards = apply_overrides(_shards(), delays, fails, hangs)
    return await top_requests(
        shards,
        _store(),
        top_n=top_n,
        timeout_ms=timeout_ms,
    )


@app.get("/", response_class=HTMLResponse)
async def index(request: Request):
    return templates.TemplateResponse(
        request,
        "index.html",
        {
            "shards": _shards(),
            "limits": _limits(),
            "form": {
                "top_n": 10,
                "timeout_ms": 3000,
                "delays": {cfg.id: cfg.delay_ms for cfg in _shards()},
                "fails": {cfg.id: cfg.fail for cfg in _shards()},
                "hangs": {cfg.id: cfg.hang for cfg in _shards()},
            },
            "outcome": None,
            "error": None,
        },
    )


@app.post("/query", response_class=HTMLResponse)
async def query_form(request: Request):
    form = await request.form()
    shards = _shards()
    limits = _limits()
    try:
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
            top_n=top_n,
            timeout_ms=timeout_ms,
            delays=delays,
            fails=fails,
            hangs=hangs,
        )
    except (ValueError, ConfigError) as exc:
        return templates.TemplateResponse(
            request,
            "index.html",
            {
                "shards": shards,
                "limits": limits,
                "form": {
                    "top_n": form.get("top_n", "10"),
                    "timeout_ms": form.get("timeout_ms", "3000"),
                    "delays": {
                        cfg.id: form.get(f"delay_{cfg.id}", "0") for cfg in shards
                    },
                    "fails": {
                        cfg.id: _parse_bool(form.get(f"fail_{cfg.id}")) for cfg in shards
                    },
                    "hangs": {
                        cfg.id: _parse_bool(form.get(f"hang_{cfg.id}")) for cfg in shards
                    },
                },
                "outcome": None,
                "error": str(exc),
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
    return {"ok": True, "records": len(_store())}
