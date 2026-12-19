#!/usr/bin/env python3
"""Multi-repo Delta Audit generator & runner for agent-pool.

Scans configured repositories for production files added or modified within a
recent time window (`--since`, default `48 hours ago`), pre-inlines both the
recent git diff and the current numbered file content, and emits an
empty-sandbox single-turn audit manifest ready for `agent-pool run`.

Examples:
  python3 scripts/agent_pool_delta.py --code-root ~/code --repos "repo-a:origin/main" --since "48 hours ago" --dry-run
  python3 scripts/agent_pool_delta.py --code-root ~/code --repos "repo-a:origin/main" --out-dir /tmp/delta_today --run
"""

from __future__ import annotations

import argparse
import datetime
import json
import os
import pathlib
import subprocess
import sys

DEFAULT_CODE_ROOT = pathlib.Path(os.environ.get("AGENT_POOL_CODE_ROOT", ".")).expanduser()
DEFAULT_MEMORY = pathlib.Path.home() / ".config/agent-pool/memory.jsonl"

# Populate via --repos "repo-a:origin/main,repo-b:origin/master" or AGENT_POOL_REPOS env var.
DEFAULT_REPOS: list[tuple[str, str]] = []

PROD_EXTENSIONS = frozenset({".go", ".py", ".ts", ".tsx", ".vue", ".rs", ".c", ".cc", ".cpp", ".h", ".hpp", ".sh"})
SKIP_PARTS = frozenset(
    {
        "tests",
        "test",
        "__tests__",
        "testdata",
        "fixtures",
        "generated",
        "vendor",
        "third_party",
        "node_modules",
        ".venv",
        "__pycache__",
        "dist",
        "build",
        "benchmarks",
        "examples",
        "experiments",
        "archive",
        "legacy",
        "docs",
    }
)


def _is_prod_file(rel: str) -> bool:
    p = pathlib.Path(rel)
    if p.suffix not in PROD_EXTENSIONS:
        return False
    if set(p.parts) & SKIP_PARTS:
        return False
    name = p.name
    if (
        name.startswith("test_")
        or name.endswith("_test.go")
        or name.endswith("_test.py")
        or ".test." in name
        or ".spec." in name
        or name.endswith(".d.ts")
        or name == "conftest.py"
    ):
        return False
    return True


def _resolve_ref(repo_path: pathlib.Path, preferred: str) -> str | None:
    for ref in (preferred, "origin/master", "origin/main", "HEAD"):
        proc = subprocess.run(
            ["git", "-C", str(repo_path), "rev-parse", "--verify", ref],
            capture_output=True,
            text=True,
            timeout=10,
            check=False,
        )
        if proc.returncode == 0:
            return ref
    return None


def _changed_files(repo_path: pathlib.Path, ref: str, since: str) -> list[str]:
    proc = subprocess.run(
        [
            "git",
            "-C",
            str(repo_path),
            "log",
            ref,
            f"--since={since}",
            "--name-only",
            "--diff-filter=ACMR",
            "--pretty=format:",
        ],
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )
    if proc.returncode != 0:
        return []
    seen: set[str] = set()
    out: list[str] = []
    for line in proc.stdout.splitlines():
        rel = line.strip()
        if not rel or rel in seen or not _is_prod_file(rel):
            continue
        seen.add(rel)
        out.append(rel)
    return sorted(out)


def _recent_diff(repo_path: pathlib.Path, ref: str, since: str, rel: str, max_chars: int = 12000) -> str:
    proc = subprocess.run(
        [
            "git",
            "-C",
            str(repo_path),
            "log",
            ref,
            f"--since={since}",
            "-p",
            "-n",
            "5",
            "--",
            rel,
        ],
        capture_output=True,
        text=True,
        timeout=20,
        check=False,
    )
    txt = proc.stdout if proc.returncode == 0 else ""
    if len(txt) > max_chars:
        txt = txt[:max_chars] + f"\n... [diff truncated at {max_chars} chars]"
    return txt


def _numbered_show(repo_path: pathlib.Path, ref: str, rel: str, max_lines: int = 700) -> str:
    proc = subprocess.run(
        ["git", "-C", str(repo_path), "show", f"{ref}:{rel}"],
        capture_output=True,
        text=True,
        timeout=15,
        check=False,
    )
    if proc.returncode != 0:
        return ""
    lines = proc.stdout.splitlines()
    truncated = False
    if len(lines) > max_lines:
        lines = lines[:max_lines]
        truncated = True
    out = [f"{i + 1:4d}: {line}" for i, line in enumerate(lines)]
    if truncated:
        out.append(f"... [source truncated at {max_lines} lines]")
    return "\n".join(out)


def build_delta_tasks(
    code_root: pathlib.Path,
    repos: list[tuple[str, str]],
    since: str,
    out_dir: pathlib.Path,
    max_per_repo: int,
) -> tuple[list[dict], dict[str, int]]:
    sandbox = out_dir / "empty_sandbox"
    sandbox.mkdir(parents=True, exist_ok=True)
    (out_dir / "outputs").mkdir(parents=True, exist_ok=True)
    (out_dir / "logs").mkdir(parents=True, exist_ok=True)

    tasks: list[dict] = []
    counts: dict[str, int] = {}

    for repo_name, pref_ref in repos:
        rp = code_root / repo_name
        if not rp.is_dir():
            continue
        ref = _resolve_ref(rp, pref_ref)
        if not ref:
            continue
        changed = _changed_files(rp, ref, since)[:max_per_repo]
        counts[repo_name] = len(changed)
        for idx, rel in enumerate(changed, 1):
            src = _numbered_show(rp, ref, rel)
            if not src:
                continue
            diff = _recent_diff(rp, ref, since, rel)
            tid = f"delta_{repo_name.replace('-', '_')}_{idx:03d}"
            prompt = f"""You are running a high-precision incremental Delta Audit in an EMPTY sandbox. Do NOT call any shell or file tools; both the recent git diff (`--since="{since}"`) and the current file source are inlined below.

Target: `{repo_name}:{rel}` (ref `{ref}`)

Audit ONLY concrete, high-confidence P0/P1/P2 defects introduced or exposed by the recent changes:
- `correctness` / `concurrency`: race conditions, nil/None dereference, off-by-one, broken state machine, resource leak
- `security` / `authz_bypass`: missing Actor v4 gate, tenant/project scope leak, injection, credential/TLS bypass
- `data_honesty`: missing/null/error silently coerced to `0` or healthy, denominator 0 mishandling, wrong unit/provenance
- `contract_drift` / `error_handling`: silent exception swallowing, missing subprocess/HTTP timeout, broken API/DTO schema

Return an empty JSON array `[]` if the recent changes are clean. Never invent speculative issues.
Return ONLY a valid JSON array of objects with keys: `id`, `priority` ("P0"|"P1"|"P2"), `category`, `files`, `problem`, `root_cause`, `recommendation`.

=== RECENT GIT DIFF ({repo_name}:{rel}) ===
{diff}

=== CURRENT SOURCE ({repo_name}:{rel}) ===
{src}
"""
            tasks.append(
                {
                    "id": tid,
                    "cwd": str(sandbox),
                    "out": str(out_dir / "outputs" / f"{tid}.json"),
                    "output_mode": "json-array",
                    "min_items": 0,
                    "max_items": 8,
                    "required_keys": ["id", "priority", "category", "files", "problem", "root_cause", "recommendation"],
                    "prompt": prompt,
                }
            )
    return tasks, counts


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Multi-repo incremental Delta Audit for agent-pool.")
    parser.add_argument("--since", default="48 hours ago", help="Git log --since window (default: '48 hours ago')")
    parser.add_argument("--code-root", default=str(DEFAULT_CODE_ROOT), help="Root directory containing repositories")
    parser.add_argument("--repos", default="", help="Comma-separated repo subset (default: all 10 core repos)")
    parser.add_argument("--max-per-repo", type=int, default=60, help="Max changed files per repo (default: 60)")
    parser.add_argument("--out-dir", default="", help="Output directory for manifest/logs/report")
    parser.add_argument("--concurrency", type=int, default=48, help="agent-pool concurrency when --run is passed")
    parser.add_argument("--timeout", type=int, default=360, help="Per-task timeout seconds when --run is passed")
    parser.add_argument("--memory", default=str(DEFAULT_MEMORY), help="Organizational memory JSONL path")
    parser.add_argument("--dry-run", action="store_true", help="Print changed file counts without writing or running")
    parser.add_argument("--run", action="store_true", help="Immediately run agent-pool on the generated manifest")
    args = parser.parse_args(argv)

    code_root = pathlib.Path(args.code_root)
    if args.repos.strip():
        wanted = {r.strip() for r in args.repos.split(",") if r.strip()}
        repos = [(r, ref) for r, ref in DEFAULT_REPOS if r in wanted]
        for w in sorted(wanted - {r for r, _ in repos}):
            repos.append((w, "origin/master"))
    else:
        repos = list(DEFAULT_REPOS)

    if args.dry_run:
        total = 0
        print(f"Delta Audit dry-run (since={args.since!r}, code_root={code_root}):")
        for repo_name, pref_ref in repos:
            rp = code_root / repo_name
            if not rp.is_dir():
                continue
            ref = _resolve_ref(rp, pref_ref)
            if not ref:
                continue
            changed = _changed_files(rp, ref, args.since)[: args.max_per_repo]
            total += len(changed)
            print(f"  {repo_name:22s} ({ref:13s}): {len(changed):3d} prod files")
        print(f"Total delta audit tasks: {total}")
        return 0

    stamp = datetime.datetime.now().strftime("%Y%m%d_%H%M%S")
    out_dir = pathlib.Path(args.out_dir) if args.out_dir else pathlib.Path(f"/tmp/agent_pool_delta_{stamp}")
    tasks, counts = build_delta_tasks(code_root, repos, args.since, out_dir, args.max_per_repo)
    manifest = out_dir / "tasks.json"
    manifest.write_text(json.dumps(tasks, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"Delta Audit manifest: {len(tasks)} tasks -> {manifest}")
    for repo_name, cnt in sorted(counts.items()):
        if cnt:
            print(f"  {repo_name:22s}: {cnt}")

    if not args.run:
        return 0
    if not tasks:
        print("No changed production files in window; nothing to run.")
        return 0

    cmd = [
        "agent-pool",
        "run",
        "--model-pool",
        "default",
        "--mode",
        "readonly",
        "--tasks",
        str(manifest),
        "--concurrency",
        str(args.concurrency),
        "--timeout",
        str(args.timeout),
        "--retries",
        "2",
        "--log-dir",
        str(out_dir / "logs"),
        "--report",
        str(out_dir / "report.json"),
    ]
    if args.memory and pathlib.Path(args.memory).is_file():
        cmd.extend(["--memory", args.memory])
    return subprocess.call(cmd)


if __name__ == "__main__":
    raise SystemExit(main())
