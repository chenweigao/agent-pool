"""Acceptance gates: measure a reviewed candidate tree against a pinned base."""

from __future__ import annotations

import json
import math
import re
import subprocess
from collections import Counter
from functools import partial
from pathlib import Path

if __package__:
    from . import delivery as d
else:
    import delivery as d

OUTCOMES = ("passed", "failed", "skipped")


def validate(checks):
    """Reject malformed check configuration before any measurement runs."""
    if not isinstance(checks, list) or not checks:
        raise ValueError("Expected a nonempty list of checks")
    seen, rows = set(), []
    for check in checks:
        if not isinstance(check, dict) or set(check) - {"name", "mode", "argv", "retries"}:
            raise ValueError("Each check must be an object")
        name = check.get("name")
        if not isinstance(name, str) or not re.fullmatch(r"[A-Za-z0-9_-]+", name):
            raise ValueError("Check name must be a safe unique path component")
        if name in seen:
            raise ValueError("Duplicate check name: " + name)
        seen.add(name)
        argv = check.get("argv")
        if (
            not isinstance(argv, list)
            or not argv
            or any(not isinstance(a, str) or not a.strip() for a in argv)
        ):
            raise ValueError(name + ": argv must be a nonempty list of nonempty strings")
        mode = check.get("mode", "strict")
        if mode not in ("strict", "no_regression"):
            raise ValueError(name + ": mode must be strict or no_regression")
        retries = check.get("retries", 0)
        if type(retries) is not int or not 0 <= retries <= 2:
            raise ValueError(name + ": retries must be an integer in 0..2")
        rows.append({"name": name, "argv": list(argv), "mode": mode, "retries": retries})
    return rows


def _text(value):
    return value.decode("utf-8", "replace") if isinstance(value, bytes) else value or ""


def _pairs(items):
    obj = {}
    for key, value in items:
        if key in obj:
            raise ValueError("duplicate JSON key")
        obj[key] = value
    return obj


def _parse(name, text):
    try:
        obj = json.loads(text, object_pairs_hook=_pairs)
    except ValueError as exc:
        raise ValueError(name + ": malformed measurement output") from exc
    if (
        not isinstance(obj, dict)
        or set(obj) != {"tests", "diagnostics"}
        or not isinstance(obj["tests"], dict)
        or not isinstance(obj["diagnostics"], list)
        or any(not key.strip() or value not in OUTCOMES for key, value in obj["tests"].items())
        or any(not isinstance(item, str) or not item.strip() for item in obj["diagnostics"])
    ):
        raise ValueError(name + ": malformed measurement output")
    return obj


def _snapshot(root):
    return d.git(root, "write-tree"), d.resolve(root, "HEAD"), d.git(root, "diff", "--name-only")


def _guard(root, before, name):
    if _snapshot(root) != before:
        raise ValueError(name + ": measurement changed the checked-out tree")


def _measure(check, cwd, dest, timeout, guard):
    name = check["name"]
    for attempt in range(check["retries"] + 1):
        try:
            proc = subprocess.run(
                check["argv"], cwd=cwd, capture_output=True, text=True, timeout=timeout, check=False
            )
            rc, out, err = proc.returncode, proc.stdout, proc.stderr
        except subprocess.TimeoutExpired as exc:
            rc, out, err = None, _text(exc.stdout), _text(exc.stderr)
        except OSError as exc:
            raise ValueError(name + ": measurement command could not run") from exc
        except UnicodeDecodeError as exc:
            raise ValueError(name + ": malformed measurement output") from exc
        d.save(dest / f"attempt_{attempt}.json", {"rc": rc, "stdout": out, "stderr": err})
        guard()
        if rc == 0:
            return _parse(name, out)
        if rc not in (None, 75) or attempt == check["retries"]:
            reason = "timed out" if rc is None else f"exit code {rc}"
            raise ValueError(f"{name}: measurement {reason}")


def _counts(result):
    values = Counter(result["tests"].values())
    return {
        "passed": values["passed"],
        "failed": values["failed"],
        "skipped": values["skipped"],
        "diagnostics": len(result["diagnostics"]),
    }


def _delta(mode, baseline, result):
    tests, diags = result["tests"], result["diagnostics"]
    if mode == "strict":
        return {
            "failed": sorted(k for k, v in tests.items() if v == "failed"),
            "skipped": sorted(k for k, v in tests.items() if v == "skipped"),
            "diagnostics": list(diags),
            "no_tests": not tests,
        }
    old = baseline["tests"]
    return {
        "lost": sorted(set(old) - set(tests)),
        "regressed": sorted(
            k for k, v in old.items() if v == "passed" and k in tests and tests[k] != "passed"
        ),
        "worsened": sorted(
            k for k, v in old.items() if v != "passed" and k in tests and tests[k] not in (v, "passed")
        ),
        "new_failed": sorted(k for k, v in tests.items() if k not in old and v == "failed"),
        "new_skipped": sorted(k for k, v in tests.items() if k not in old and v == "skipped"),
        "extra_diagnostics": sorted((Counter(diags) - Counter(baseline["diagnostics"])).elements()),
    }


def compare(repo, base, candidate, checks, folder, timeout):
    """Run each check on the candidate and, for no_regression, on a fresh base checkout."""
    checks = validate(checks)
    if not isinstance(repo, str) or not Path(repo).is_absolute():
        raise ValueError("repo must be an absolute path string")
    if type(timeout) not in (int, float) or not math.isfinite(timeout) or timeout <= 0:
        raise ValueError("timeout must be a positive finite number")
    try:
        base = d.resolve(repo, base)
    except subprocess.CalledProcessError as exc:
        raise ValueError("base does not resolve to a commit in repo") from exc
    candidate, folder = Path(candidate), Path(folder)
    folder.mkdir(mode=0o700, parents=True, exist_ok=True)
    before = _snapshot(candidate)
    results = {}
    for check in checks:
        name, mode = check["name"], check["mode"]
        dest = folder / name
        dest.mkdir(mode=0o700, exist_ok=True)
        baseline = None
        if mode == "no_regression":
            with d.checkout(repo, base) as root:
                snap = _snapshot(root)
                baseline = _measure(
                    check, root, dest / "baseline", timeout, partial(_guard, root, snap, name)
                )
        result = _measure(
            check, candidate, dest / "candidate", timeout, partial(_guard, candidate, before, name)
        )
        delta = _delta(mode, baseline, result)
        d.save(dest / "delta.json", delta)
        reasons = [key for key, value in delta.items() if value]
        if reasons:
            raise ValueError(name + ": " + ", ".join(reasons))
        row = dict(ok=True, mode=mode, **_counts(result))
        if baseline is not None:
            row["baseline"] = _counts(baseline)
            row["delta"] = {key: len(value) for key, value in delta.items()}
        results[name] = row
    d.save(folder / "report.json", results)
    return results
