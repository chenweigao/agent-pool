"""Receipts for completed worker outputs. Unverified legacy files are cache misses."""

from __future__ import annotations

import hashlib
import json
import os
import re
import subprocess
from pathlib import Path


def digest(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def sha(path):
    with Path(path).open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def _commit(cwd, ref):
    proc = subprocess.run(
        ["git", "-C", cwd, "rev-parse", "--verify", "--end-of-options", f"{ref}^{{commit}}"],
        capture_output=True,
        text=True,
        timeout=10,
    )
    return proc.stdout.strip() if not proc.returncode else None


def identity(task, memory=None):
    cwd = Path(task["cwd"]).resolve()
    ref = task.get("worktree_base") or "HEAD"
    try:
        base = _commit(cwd, ref)
        if not base and (
            task.get("worktree_base")
            or task.get("worktree", "none") != "none"
            or any((p / ".git").exists() for p in [cwd, *cwd.parents])
        ):
            return None
        if task.get("worktree", "none") == "none" and ref != "HEAD":
            # In-place workers run at cwd HEAD, so bind it alongside the pinned base.
            head = _commit(cwd, "HEAD")
            if not head:
                return None
            base = [base, head]
    except (OSError, subprocess.TimeoutExpired):
        return None
    data = dict(task, cwd=str(cwd))
    if task.get("model_pool"):
        for key in ("backend", "model", "timeout", "idle_timeout"):
            data.pop(key, None)
    return digest([1, data, base, memory or []])


def _receipt(task):
    out = Path(task["out"])
    return out.with_name("." + out.name + ".verified.json")


def _patch(task):
    slug = re.sub(r"[^A-Za-z0-9_.-]+", "_", task["id"])
    return Path(task["patch_dir"]) / (slug + ".patch")


def save(task, key, result, write):
    if not key:
        return
    record = {"key": key, "output": sha(task["out"]), "files": result.get("changed_files", [])}
    if result.get("patch"):
        record["patch"] = sha(result["patch"])
    write(_receipt(task), json.dumps(record))


def lookup(task, key, validate):
    out = Path(task["out"])
    if not key or out.is_symlink():
        return None
    try:
        rec = json.loads(_receipt(task).read_text())
        if not isinstance(rec, dict) or rec.get("key") != key or rec.get("output") != sha(out):
            return None
        valid, size = validate(
            out,
            output_mode=task["output_mode"],
            min_items=task["min_items"],
            max_items=task.get("max_items"),
            min_chars=task["min_chars"],
            required_keys=task["required_keys"],
        )
        if not valid:
            return None
        result = dict(
            id=task["id"],
            backend=task["backend"],
            model=task["model"],
            ok=True,
            skipped=True,
            attempts=0,
            sec=0.0,
            out=str(out),
            size=size,
        )
        if task.get("patch_dir"):
            patch = _patch(task)
            if rec.get("patch"):
                if patch.is_symlink() or sha(patch) != rec["patch"]:
                    return None
                result.update(patch=str(patch), changed_files=rec["files"])
            elif patch.exists():
                return None
        return result
    except (OSError, KeyError, ValueError, TypeError):
        return None


def stamp(path):
    try:
        st = os.lstat(path)
        return st.st_ino, st.st_size, st.st_mtime_ns, st.st_ctime_ns
    except FileNotFoundError:
        return None
