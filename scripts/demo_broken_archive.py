"""End-to-end demo: broken read-only mount -> diagnostics -> fix -> recheck.

Run against a server started with::

    docker compose up --build
    # or: uvicorn app.main:app --port 8000

The script never edits the running container.  It prepares a *host* directory,
mounts/copies it as the archive, and zips through the operator workflow:

1. Show a broken shard file (a bad JSON line and a missing file).
2. ``GET /`` -> diagnostics page names the broken shard and line.
3. Fix the files in the host directory (simulating the operator).
4. ``POST /recheck`` -> archive validates, queries and ``/healthz`` recover.

Usage::

    python scripts/demo_broken_archive.py --base-url http://127.0.0.1:8000

With Docker Compose, prepare the host directory first and start the service
with ``SHARD_ARCHIVE_DIR`` pointing at it::

    python scripts/demo_broken_archive.py --prepare-only --archive-dir ./demo-shards
    SHARD_ARCHIVE_DIR=./demo-shards docker compose up --build
    python scripts/demo_broken_archive.py --base-url http://127.0.0.1:8000 \\
        --archive-dir ./demo-shards

Exit code 0 means every step behaved as documented.
"""

from __future__ import annotations

import argparse
import json
import pathlib
import shutil
import sys
import urllib.error
import urllib.parse
import urllib.request

ROOT = pathlib.Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    """Keep the 303 from ``POST /recheck`` so the script can inspect it."""

    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


_OPENER = urllib.request.build_opener(_NoRedirect)


def _http(method: str, url: str, data: dict | None = None) -> tuple[int, str]:
    body = urllib.parse.urlencode(data).encode() if data is not None else None
    req = urllib.request.Request(url, data=body, method=method)
    try:
        with _OPENER.open(req, timeout=10) as resp:
            return resp.status, resp.read().decode()
    except urllib.error.HTTPError as exc:
        return exc.code, exc.read().decode()


def _json(url: str) -> tuple[int, dict]:
    status, body = _http("GET", url)
    try:
        return status, json.loads(body)
    except json.JSONDecodeError:
        return status, {}


def prepare_archive(archive_dir: pathlib.Path) -> None:
    """Copy the shipped archives, then break two shards on purpose."""
    if archive_dir.exists():
        shutil.rmtree(archive_dir)
    archive_dir.mkdir(parents=True)
    src = ROOT / "data" / "shards"
    for path in sorted(src.glob("*.jsonl")):
        shutil.copy2(path, archive_dir / path.name)

    # 1) A bad JSON line in search.jsonl (operator must delete/fix it).
    search = archive_dir / "search.jsonl"
    with search.open("a", encoding="utf-8") as fh:
        fh.write("{this is not valid json\n")
    # 2) A mount that lost a file entirely.
    (archive_dir / "audit.jsonl").unlink()

    print(f"prepared broken archive in {archive_dir}")
    print("  search.jsonl: appended one invalid JSON line")
    print("  audit.jsonl:  file missing")


def fix_archive(archive_dir: pathlib.Path) -> None:
    """Repair both problems exactly as an operator would."""
    search = archive_dir / "search.jsonl"
    lines = search.read_text(encoding="utf-8").splitlines()
    search.write_text("\n".join(line for line in lines if "not valid json" not in line) + "\n")
    audit = archive_dir / "audit.jsonl"
    if not audit.exists():
        shutil.copy2(ROOT / "data" / "shards" / "audit.jsonl", audit)
    print(f"fixed archive in {archive_dir}")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base-url", default="http://127.0.0.1:8000")
    parser.add_argument("--archive-dir", type=pathlib.Path)
    parser.add_argument(
        "--prepare-only",
        action="store_true",
        help="only create the broken archive for a Compose volume mount",
    )
    args = parser.parse_args()

    if args.archive_dir is not None:
        prepare_archive(args.archive_dir)
        if args.prepare_only:
            return 0
        print(
            "\nNow start the service against that directory, e.g.\n"
            f"  SHARD_ARCHIVE_DIR={args.archive_dir} docker compose up --build\n"
            "then re-run this script without --prepare-only.\n"
        )

    base = args.base_url.rstrip("/")
    failures: list[str] = []

    def expect(label: str, condition: bool, detail: str = "") -> None:
        print(("  OK   " if condition else "  FAIL ") + label + (f"  [{detail}]" if detail else ""))
        if not condition:
            failures.append(label)

    print(f"\n1. diagnostics page at {base}/")
    status, page = _http("GET", f"{base}/")
    expect("page opens (200)", status == 200, str(status))
    expect("names the broken shard 'search'", "search" in page)
    expect("reports invalid JSON", "invalid JSON" in page)
    expect("reports the missing shard 'audit'", "cannot read" in page)

    status, health = _json(f"{base}/healthz")
    expect("/healthz is 503 while broken", status == 503, str(status))
    status, _ = _http("GET", f"{base}/api/query")
    expect("/api/query is 503 while broken", status == 503, str(status))

    print(f"\n2. recheck before fixing ({base}/recheck)")
    status, page = _http("POST", f"{base}/recheck", data={"force": "1"})
    follow = _http("GET", f"{base}/diag")[1]
    body = page if "档案诊断" in page else follow
    expect("recheck reported as failed", "校验未通过" in body)

    print("\n3. operator fixes the host-mounted files")
    if args.archive_dir is None:
        print("  (no --archive-dir given; assuming you already fixed the volume)")
    else:
        fix_archive(args.archive_dir)

    print(f"\n4. recheck after fixing ({base}/recheck)")
    status, page = _http("POST", f"{base}/recheck", data={"force": "1"})
    follow = _http("GET", f"{base}/diag")[1]
    body = page if "档案诊断" in page else follow
    expect("recheck passed", "校验通过" in body)
    status, health = _json(f"{base}/healthz")
    expect("/healthz recovered", status == 200, str(status))
    status, _ = _http("GET", f"{base}/api/query?top_n=5")
    expect("/api/query recovered", status == 200, str(status))

    print()
    if failures:
        print("FAILURES:", *failures, sep="\n  - ")
        return 1
    print("DEMO PASSED")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
