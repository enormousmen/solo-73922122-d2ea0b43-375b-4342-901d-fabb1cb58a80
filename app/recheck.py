"""Single-flight archive rechecks and the readiness gate.

State machine
-------------
``ready``    -- the last validation passed; queries and ``/healthz`` work.
``failed``   -- the last validation failed; queries and ``/healthz`` are 503,
               but the diagnostics page is always available and can be
               re-submitted after the mount is fixed.
``running``  -- a validation is in progress; queries and ``/healthz`` are 503,
               the diagnostics page stays available, and any further recheck
               request *joins* the running one instead of starting another.

A successful recheck replaces the in-memory shard snapshot and bumps
``generation``.  A failed recheck never keeps serving a stale snapshot: the
whole archive must pass before queries are restored.

Once ``ready``, a re-submit from a diagnostics page rendered **before** the
successful check is answered from the existing result instead of re-reading
the files, so an old page left open shows "already ready" immediately.  A
recheck from the page rendered *after* recovery deliberately re-reads the
mount, so a later breakage can still be caught.
"""

from __future__ import annotations

import asyncio
import dataclasses
import time

from .archive import ArchiveCheck, ArchiveResult, ShardCheck, new_check_id, validate_archive
from .config import Limits, ShardConfig
from .store import ShardStore


@dataclasses.dataclass(frozen=True)
class RecheckHandle:
    """What a recheck request got: a running task, the current result, or ready."""

    status: str  # "started" | "running" | "ready"
    check_id: str
    task: asyncio.Task[ArchiveResult] | None = None


class ArchiveCoordinator:
    def __init__(self, shards: list[ShardConfig], limits: Limits):
        self.shards = shards
        self.limits = limits
        self._store: ShardStore | None = None
        self._check: ArchiveCheck | None = None
        self._generation = 0
        self._task: asyncio.Task[ArchiveResult] | None = None
        self._running_check_id: str | None = None
        self._running_started = 0.0
        self._lock = asyncio.Lock()
        self._last_error: str | None = None
        # True from the moment a recheck is accepted until its result has been
        # published.  ``task.done()`` flips before ``_apply`` runs, so using
        # only the task would briefly open the gate between finish and publish.
        self._in_flight = False

    # ---- startup ---------------------------------------------------------
    def initial_validation(self) -> None:
        """Synchronous startup check with the same rules as a recheck."""
        result = validate_archive(
            self.shards,
            check_id=new_check_id("startup"),
            time_budget_ms=self.limits.max_recheck_ms,
        )
        self._apply(result)

    def _apply(self, result: ArchiveResult) -> None:
        self._check = result.check
        self._store = result.store
        if result.check.ok:
            self._generation += 1
            self._last_error = None
        else:
            self._last_error = (
                result.check.problems[0]
                if result.check.problems
                else next(
                    (m for c in result.check.shards for m in c.messages),
                    "archive validation failed",
                )
            )

    # ---- reads -----------------------------------------------------------
    @property
    def ready(self) -> bool:
        """The gate for queries and ``/healthz``.

        A running recheck keeps the gate closed even if an earlier check
        passed: the files may have changed since, and serving a snapshot while
        a new validation is in flight would contradict "only when the whole
        archive validates".
        """
        return (
            not self.running
            and self._store is not None
            and self._check is not None
            and self._check.ok
        )

    @property
    def running(self) -> bool:
        return self._in_flight

    @property
    def _validated(self) -> bool:
        return self._store is not None and self._check is not None and self._check.ok

    @property
    def store(self) -> ShardStore | None:
        return self._store

    @property
    def generation(self) -> int:
        return self._generation

    @property
    def check(self) -> ArchiveCheck | None:
        return self._check

    @property
    def last_error(self) -> str | None:
        return self._last_error

    def status(self) -> dict:
        """A JSON-safe snapshot; never blocks on the recheck."""
        check = self._check
        running_elapsed = (
            round((time.monotonic() - self._running_started) * 1000.0, 3)
            if self.running
            else None
        )
        if self.running:
            state = "running"
        elif self._validated:
            state = "ready"
        elif check is not None:
            state = "failed"
        else:
            state = "unknown"
        return {
            "status": state,
            "ready": self.ready,
            "validated": self._validated,
            "generation": self._generation,
            "running_check_id": self._running_check_id if self.running else None,
            "running_elapsed_ms": running_elapsed,
            "last_error": self._last_error,
            "check": check.to_dict() if check is not None else None,
            "record_count": len(self._store) if self._store is not None else 0,
        }

    # ---- recheck ---------------------------------------------------------
    async def request_recheck(
        self, *, force: bool = False, seen_check_id: str | None = None
    ) -> RecheckHandle:
        """Start a recheck, join a running one, or answer from a ready archive.

        ``seen_check_id`` is the check id the submitting page was rendered
        from.  When the archive is currently validated and no recheck is
        running:

        * a page rendered *before* the successful check (its id differs from
          the current one) is stale; it is answered immediately with
          "already ready" and does not re-read the mount;
        * a page rendered from the current successful check (matching id), or
          ``force=True``, deliberately re-reads the mounted files.

        An API caller that supplies neither gets the shortcut when ready and
        must pass ``force=True`` to force a new read.
        """
        async with self._lock:
            if self.running and self._task is not None:
                assert self._running_check_id is not None
                return RecheckHandle("running", self._running_check_id, self._task)
            if self._validated and not force:
                assert self._check is not None
                if seen_check_id is None or seen_check_id != self._check.check_id:
                    return RecheckHandle("ready", self._check.check_id)
            check_id = new_check_id()
            self._running_check_id = check_id
            self._running_started = time.monotonic()
            self._in_flight = True
            task = asyncio.create_task(self._run(check_id), name=f"recheck:{check_id}")
            self._task = task
            return RecheckHandle("started", check_id, task)

    async def _run(self, check_id: str) -> ArchiveResult:
        error: str | None = None
        result: ArchiveResult | None = None
        try:
            result = await asyncio.to_thread(
                validate_archive,
                self.shards,
                check_id=check_id,
                time_budget_ms=self.limits.max_recheck_ms,
            )
        except Exception as exc:  # pragma: no cover - defensive
            error = f"{type(exc).__name__}: {exc}"
        async with self._lock:
            # Publish completion and the new state atomically with respect to
            # ``request_recheck`` so a second browser never starts a duplicate.
            self._task = None
            self._running_check_id = None
            self._in_flight = False
            if result is not None:
                self._apply(result)
            else:
                self._store = None
                self._last_error = f"recheck crashed: {error}"
                self._check = ArchiveCheck(
                    check_id=check_id,
                    started_at="",
                    elapsed_ms=0.0,
                    time_budget_ms=self.limits.max_recheck_ms,
                    ok=False,
                    shards=tuple(
                        ShardCheck(
                            shard_id=cfg.id,
                            label=cfg.label,
                            path=str(cfg.path),
                            latency_bound_ms=cfg.latency_bound_ms,
                            ok=False,
                            messages=(f"recheck crashed: {error}",),
                        )
                        for cfg in self.shards
                    ),
                    problems=(f"recheck crashed: {error}",),
                )
                result = ArchiveResult(check=self._check, store=None)
        return result

    async def wait(self, handle: RecheckHandle) -> ArchiveResult | None:
        if handle.task is None:
            return None
        try:
            return await asyncio.shield(handle.task)
        except (asyncio.CancelledError, Exception):
            return None

    async def shutdown(self) -> None:
        task = self._task
        if task is not None and not task.done():
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
        self._in_flight = False
