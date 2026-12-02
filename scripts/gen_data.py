import pathlib
import random

SHARDS = [
    ("api-edge", "API 边缘网关", 900, 140, "edge"),
    ("search", "搜索服务", 700, 120, "search"),
    ("checkout", "结算服务", 550, 110, "checkout"),
    ("billing", "计费服务", 420, 100, "billing"),
    ("notify", "通知服务", 300, 90, "notify"),
    ("audit", "审计归档", 180, 70, "audit"),
]
PATHS = {
    "edge": ["/api/orders", "/api/users/{id}", "/api/catalog", "/api/cart"],
    "search": ["/api/search", "/api/search/suggest"],
    "checkout": ["/api/checkout", "/api/checkout/confirm"],
    "billing": ["/api/invoices", "/api/payments"],
    "notify": ["/api/notify/email", "/api/notify/sms"],
    "audit": ["/api/audit/events"],
}

ROOT = pathlib.Path(__file__).resolve().parent.parent
OUT_DIR = ROOT / "data" / "shards"


def main() -> None:
    rng = random.Random(20261202)
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    for shard_id, label, bound, count, family in SHARDS:
        rows = []
        paths = PATHS[family]
        for i in range(count):
            # Most traffic is quick; a minority is near the bound.
            if i % 11 == 0:
                duration = bound - rng.randint(0, max(1, bound // 40))
            else:
                duration = int(rng.triangular(8, bound * 0.92, 35))
            duration = round(float(duration) + rng.choice([0.0, 0.5]), 1)
            duration = min(duration, float(bound))
            rows.append(
                {
                    "request_id": f"{shard_id}-{i + 1:04d}",
                    "path": rng.choice(paths),
                    "duration_ms": duration,
                    "status": rng.choices([200, 201, 400, 500], [88, 5, 4, 3])[0],
                }
            )
        # A deliberate cross-shard tie: equal durations must fall back to
        # ascending request id.  ids are chosen so lexical order is stable.
        tie_at = bound / 2
        if shard_id in ("search", "checkout"):
            rows.append(
                {
                    "request_id": f"{shard_id}-tie-b",
                    "path": paths[0],
                    "duration_ms": tie_at,
                    "status": 200,
                }
            )
            rows.append(
                {
                    "request_id": f"{shard_id}-tie-a",
                    "path": paths[-1],
                    "duration_ms": tie_at,
                    "status": 503,
                }
            )
        # One record sitting exactly on the shard's declared bound.  This is
        # the edge case that makes the *strict* comparison in the pruning rule
        # necessary: another shard bounded at exactly this value could still
        # hold an equal-duration record with a smaller request id.
        if shard_id == "checkout":
            rows.append(
                {
                    "request_id": "checkout-bound-edge",
                    "path": paths[0],
                    "duration_ms": float(bound),
                    "status": 200,
                }
            )
        rows.sort(key=lambda r: r["request_id"])
        out = OUT_DIR / f"{shard_id}.jsonl"
        with out.open("w", encoding="utf-8") as fh:
            for row in rows:
                fh.write(
                    '{{"request_id": "{}", "path": "{}", "duration_ms": {}, '
                    '"status": {}}}\n'.format(
                        row["request_id"], row["path"], row["duration_ms"], row["status"]
                    )
                )
        print(f"wrote {out} ({len(rows)} records, bound {bound} ms)")


if __name__ == "__main__":
    main()
