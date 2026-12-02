"""Acceptance self-test for the two pruning edge cases.

Runs the real query engine over the real shard data with deterministic fault
injection, then asserts the two behaviours that matter:

A. A slow shard whose upper bound is below the cutoff is skipped: the answer is
   returned complete *before* the slow shard replies.
B. A shard whose upper bound is *equal* to the cutoff must not be skipped: the
   result is returned incomplete (or after the shard answers), never silently
   claiming a complete ranking that an equal-duration, smaller request id could
   displace.

Usage:  python scripts/selftest.py        (exit code 0 = all assertions hold)
"""

from __future__ import annotations

import asyncio
import pathlib
import sys
import time

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent.parent))

from app.config import load_config
from app.query import top_requests
from app.store import ShardFailure, ShardResult, ShardStore


def make_fetcher(delays: dict[str, int], fails: set[str], hangs: set[str]):
    async def fetch(cfg, store, *, query_timeout_ms: int) -> ShardResult:
        if cfg.id in hangs:
            await asyncio.Event().wait()
        delay = delays.get(cfg.id, 0)
        if delay:
            await asyncio.sleep(delay / 1000.0)
        if cfg.id in fails:
            raise ShardFailure(cfg.id)
        return ShardResult(
            shard_id=cfg.id,
            latency_bound_ms=cfg.latency_bound_ms,
            records=store.records_for(cfg.id),
        )

    return fetch


def run_case(store, shards, *, top_n, timeout_ms, delays=None, fails=None, hangs=None):
    async def go():
        started = time.monotonic()
        out = await top_requests(
            shards,
            store,
            top_n=top_n,
            timeout_ms=timeout_ms,
            fetcher=make_fetcher(delays or {}, fails or set(), hangs or set()),
        )
        return out, (time.monotonic() - started) * 1000.0

    return asyncio.run(go())


def main() -> int:
    shards, _ = load_config()
    store = ShardStore.load(shards)
    by_id = {s.id: s for s in shards}
    print(f"loaded {len(store)} records from {len(shards)} shards\n")
    failures: list[str] = []

    # --- Case A: slow shard with a low bound must be pruned -----------------
    out, wall = run_case(
        store, shards, top_n=10, timeout_ms=3000, delays={"notify": 2000, "audit": 2000}
    )
    print("A. 慢分片上界低于榜尾 -> 可跳过")
    print(f"   complete={out.complete} stop={out.stop_reason} "
          f"engine={out.elapsed_ms:.0f}ms wall={wall:.0f}ms cutoff={out.cutoff_ms}")
    for s in out.shards:
        print(f"   {s.shard_id:<9} state={s.state:<8} bound={s.latency_bound_ms:>3}")
    if not (out.complete and out.stop_reason == "early" and wall < 1000):
        failures.append("A: expected a complete, early answer without waiting for the slow shards")
    states = {s.shard_id: s.state for s in out.shards}
    if states.get("notify") != "pruned" or states.get("audit") != "pruned":
        failures.append(f"A: expected notify/audit pruned, got {states}")
    if out.cutoff_ms is None or not (
        by_id["notify"].latency_bound_ms < out.cutoff_ms
        and by_id["audit"].latency_bound_ms < out.cutoff_ms
    ):
        failures.append("A: cutoff does not exceed the pruned shards' bounds")

    # --- Case B: bound equal to cutoff must NOT be pruned -------------------
    # N=78 makes the 78th row land on checkout-0097 at exactly 420 ms, equal
    # to billing's declared bound, while billing is deliberately slow.
    out_b, wall_b = run_case(
        store, shards, top_n=78, timeout_ms=400, delays={"billing": 1200}
    )
    print("\nB. 未返回分片上界恰等于榜尾 -> 不可跳过（保守判不完整）")
    print(f"   complete={out_b.complete} stop={out_b.stop_reason} "
          f"engine={out_b.elapsed_ms:.0f}ms wall={wall_b:.0f}ms cutoff={out_b.cutoff_ms}")
    for s in out_b.shards:
        print(f"   {s.shard_id:<9} state={s.state:<8} bound={s.latency_bound_ms:>3}")
    for u in out_b.undecided:
        print(f"   undecided {u.shard_id:<9} bound={u.latency_bound_ms:>3} state={u.state} :: {u.reason}")
    if out_b.complete:
        failures.append("B: equality case was (wrongly) reported complete")
    if [u.shard_id for u in out_b.undecided] != ["billing"]:
        failures.append(f"B: expected only billing undecided, got {[u.shard_id for u in out_b.undecided]}")
    if out_b.cutoff_ms != by_id["billing"].latency_bound_ms:
        failures.append(
            f"B: expected cutoff == billing bound ({by_id['billing'].latency_bound_ms}), got {out_b.cutoff_ms}"
        )
    if len(out_b.rows) != 78:
        failures.append(f"B: expected 78 rows, got {len(out_b.rows)}")

    # ...and the same equality case resolves once the shard answers.
    out_b2, _ = run_case(store, shards, top_n=78, timeout_ms=3000)
    print(f"   同一 N 全部分片返回后: complete={out_b2.complete} "
          f"cutoff={out_b2.cutoff_ms} rows={len(out_b2.rows)}")
    if not out_b2.complete or len(out_b2.rows) != 78:
        failures.append("B: equality case did not resolve to a complete answer once billing replied")

    # --- Case C: failed shard above the cutoff keeps the result incomplete --
    out_c, _ = run_case(
        store, shards, top_n=10, timeout_ms=2000, fails={"api-edge"}, delays={}
    )
    print("\nC. 高上界分片故障 -> 保留已收到结果并标为不完整")
    print(f"   complete={out_c.complete} stop={out_c.stop_reason} cutoff={out_c.cutoff_ms} rows={len(out_c.rows)}")
    print(f"   undecided={[u.shard_id for u in out_c.undecided]}")
    if out_c.complete or [u.shard_id for u in out_c.undecided] != ["api-edge"]:
        failures.append("C: failed high-bound shard must keep the result incomplete")
    if len(out_c.rows) != 10:
        failures.append("C: received rows must be kept")

    print()
    if failures:
        for f in failures:
            print("FAIL:", f)
        return 1
    print("ALL CHECKS PASSED")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
