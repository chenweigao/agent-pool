#!/usr/bin/env python3
"""agent-pool: High-concurrency headless worker pool for Kimi Code and Qoder CLI.

Designed for 10-100+ parallel fan-out tasks (read-only code audits, adversarial
verification, batch research, or isolated edits) without hitting ACP session
limits or shared ~/.qoder / ~/.kimi-code lock contention.

Key reliability & observability features (v2.0.0):
- Per-worker isolated config directories (full copy of auth/mutable state,
  read-only symlinks for heavy binaries, 0700 permissions, automatic cleanup).
- Process-group execution (`start_new_session=True`) with clean SIGTERM->SIGKILL
  teardown on timeout or Ctrl-C (zero orphan processes).
- Native streaming (`stream-json`) for BOTH Kimi Code and Qoder CLI with live
  non-blocking pipe draining and separate `--idle-timeout` (hang watchdog) vs
  `--timeout` (hard total ceiling), preserving partial stdout/stderr on kills.
- Per-`(backend, model)` independent AIMD concurrency buckets (`--bucket-limits`),
  optional `--probe-up` auto-scaling, live `--control-file` tuning, and
  automatic last-attempt `--fallback-backend` / `--fallback-model` failover.
- Real-time incremental report persistence (`in_flight`, ETA, p50/p95 latency,
  credits/cost/tool-calls telemetry) + append-only `events.jsonl` +
  `agent-pool status` & `agent-pool merge` subcommands.
- Flexible validation (`--min-items 0` clean-module support, `--max-items`,
  `--required-keys`, and post-run `--verify-cmd` hook).
"""
from __future__ import annotations

import argparse
import atexit
import collections
import concurrent.futures
import fnmatch
import hashlib
import http.client
import http.server
import json
import os
import random
import re
import select
import selectors
import shutil
import signal
import socket
import ssl
import subprocess
import sys
import tempfile
import threading
import time
import tomllib
import urllib.parse
from dataclasses import dataclass, field
from pathlib import Path, PurePosixPath
from typing import Any, Callable

if __package__:
    from . import checkpoints, delivery, evolution, pipeline
else:
    sys.path.insert(0, str(Path(__file__).resolve().parent))
    import checkpoints, delivery, evolution, pipeline

VERSION = "3.0.0"

try:
    from . import quota_ledger as _quota_ledger
except ImportError:
    try:
        _SCRIPT_DIR = str(Path(__file__).resolve().parent)
        if _SCRIPT_DIR not in sys.path:
            sys.path.insert(0, _SCRIPT_DIR)
        import quota_ledger as _quota_ledger
    except Exception:
        _quota_ledger = None
except Exception:
    _quota_ledger = None

# ---------------------------------------------------------------------------
# Backend & model definitions
# ---------------------------------------------------------------------------

DEFAULT_MODELS: dict[str, str] = {
    "kimi": "openai/gpt-4.1",
    "qoder": "auto",
}

# Default ordered multi-channel failover pool (`--model-pool default`):
# 1) kimi/openai/gpt-4.1 -> 2) kimi/anthropic/claude-sonnet-4
# -> 3) capped qoder/auto -> 4) kimi/qwen/qwen-max
DEFAULT_MODEL_POOL: tuple[tuple[str, str], ...] = (
    ("kimi", "openai/gpt-4.1"),
    ("kimi", "anthropic/claude-sonnet-4"),
    ("qoder", "auto"),
    ("kimi", "qwen/qwen-max"),
)
DEFAULT_POOL_BUCKET_MAX_TASKS: dict[str, int] = {
    "qoder/auto": 120,
}

MODEL_ALIASES: dict[str, dict[str, str]] = {
    "kimi": {
        "gpt-4.1": "openai/gpt-4.1",
        "openai/gpt-4.1": "openai/gpt-4.1",
        "claude-sonnet": "anthropic/claude-sonnet-4",
        "claude-sonnet-4": "anthropic/claude-sonnet-4",
        "anthropic/claude-sonnet-4": "anthropic/claude-sonnet-4",
        "qwen-max": "qwen/qwen-max",
        "qwen/qwen-max": "qwen/qwen-max",
        "deepseek-chat": "deepseek/deepseek-chat",
        "deepseek/deepseek-chat": "deepseek/deepseek-chat",
        "deepseek-r1": "deepseek/deepseek-reasoner",
        "deepseek/deepseek-reasoner": "deepseek/deepseek-reasoner",
    },
    "qoder": {
        "auto": "auto",
        "ultimate": "ultimate",
        "fast": "fast",
        "efficient": "efficient",
    },
}

QODER_COPY_ITEMS = (
    ".auth",
    ".models",
    "installation_id",
    "settings.json",
    "settings.local.json",
    "umid-cache.json",
)
QODER_LINK_ITEMS = (
    ".bin",
    "bin",
    "enterprise",
    "security",
    "security-resources",
)
QODER_EMPTY_DIRS = (
    "logs",
    "projects",
    "tasks",
    "tmp",
    "session-env",
    "shell-snapshots",
)

KIMI_COPY_FILES = (
    "config.toml",
    "tui.toml",
    "region.json",
    "device_id",
    "mcp.json",
)
KIMI_COPY_DIRS = (
    "credentials",
    "oauth",
)
KIMI_LINK_DIRS = (
    "bin",
)

KIMI_READONLY_AGENT_MD = """---
name: agent-pool-readonly
description: Read-only analysis and verification worker for agent-pool
tools: [Read, Glob, Grep]
---
You are a read-only analysis and verification worker.
Inspect the repository using only read-only tools (Read, Glob, Grep).
Never modify repository files, never read or echo credentials/secrets/.env files, and follow the requested output format strictly.
"""

# ---------------------------------------------------------------------------
# Process & temporary directory registry for clean signal shutdown
# ---------------------------------------------------------------------------

_CLEANUP_LOCK = threading.Lock()
_ACTIVE_PROCS: set[subprocess.Popen[bytes]] = set()
_ACTIVE_PROXIES: set[Any] = set()
_ACTIVE_WORKTREES: set[tuple[str, str]] = set()  # (repo_root, worktree_path)
_TEMP_ROOTS: set[Path] = set()
_SHUTDOWN_EVENT = threading.Event()


def _terminate_proc_group(proc: subprocess.Popen[Any], grace_s: float = 2.0) -> None:
    if proc.poll() is not None:
        return
    try:
        pgid = os.getpgid(proc.pid)
        os.killpg(pgid, signal.SIGTERM)
    except (ProcessLookupError, PermissionError, OSError):
        try:
            proc.terminate()
        except OSError:
            return
    deadline = time.monotonic() + grace_s
    while time.monotonic() < deadline:
        if proc.poll() is not None:
            return
        time.sleep(0.05)
    try:
        pgid = os.getpgid(proc.pid)
        os.killpg(pgid, signal.SIGKILL)
    except (ProcessLookupError, PermissionError, OSError):
        try:
            proc.kill()
        except OSError:
            pass


def _cleanup_all() -> None:
    with _CLEANUP_LOCK:
        procs = list(_ACTIVE_PROCS)
        proxies = list(_ACTIVE_PROXIES)
        worktrees = list(_ACTIVE_WORKTREES)
        roots = list(_TEMP_ROOTS)
    for p in procs:
        _terminate_proc_group(p, grace_s=1.0)
    for px in proxies:
        try:
            px.stop()
        except Exception:
            pass
    for repo_root, wt_path in worktrees:
        _remove_task_worktree(repo_root, Path(wt_path))
    for root in roots:
        shutil.rmtree(root, ignore_errors=True)


def _signal_handler(signum: int, _frame: Any) -> None:
    _SHUTDOWN_EVENT.set()
    sys.stderr.write(f"\n[agent-pool] Received signal {signum}; terminating active workers...\n")
    sys.stderr.flush()
    _cleanup_all()
    raise SystemExit(128 + signum)


atexit.register(_cleanup_all)


# ---------------------------------------------------------------------------
# Error taxonomy & adaptive AIMD controller (single & multi-bucket)
# ---------------------------------------------------------------------------

RETRYABLE_ERRORS = frozenset({
    "RATE_LIMIT",
    "NETWORK_TRANSIENT",
    "TIMEOUT",
    "IDLE_TIMEOUT",
    "PROCESS_CRASH",
    "INVALID_OUTPUT",
    "VERIFY_FAILED",
    "SCOPE_VIOLATION",
    "ANTI_CHEAT_VIOLATION",
})
FATAL_ERRORS = frozenset({
    "QUOTA_EXHAUSTED",
    "AUTH_ERROR",
    "BAD_CONFIG",
    "INVALID_CWD",
    "SHUTDOWN",
    "BUDGET_ABORTED",
    "POOL_EXHAUSTED",
})

BUCKET_FATAL_ERRORS = frozenset({
    "QUOTA_EXHAUSTED",
    "AUTH_ERROR",
    "BAD_CONFIG",
})

BUCKET_HEALTH_ERRORS = frozenset({
    "NETWORK_TRANSIENT",
    "RATE_LIMIT",
    "IDLE_TIMEOUT",
    "PROCESS_CRASH",
})

_QUOTA_HARD_MARKERS = (
    "insufficient_quota",
    "insufficient quota",
    "exceeded your current quota",
    "quota has been exceeded",
    "arrearage",
    "arrears",
    "account overdue",
    "payment required",
    "billing hard limit",
    "credit balance is too low",
    "insufficient balance",
    "insufficient_balance",
    "free tier exhausted",
    "allocationquota",
    "daily quota",
    "monthly quota",
    "daily limit exceeded",
    "monthly limit exceeded",
    "quota_exhausted",
    "quota exhausted",
    "欠费",
    "余额不足",
    "额度已用完",
    "额度不足",
    "配额已用完",
    "配额不足",
    "超出当日额度",
    "超出本月额度",
)

_TRANSIENT_RATE_QUALIFIERS = (
    "rate",
    "rpm",
    "tpm",
    "qps",
    "concurrency",
    "throttl",
    "per minute",
    "per second",
)

# Some OpenAI-compatible gateways return HTTP 429 with code="insufficient_quota" and
# message="Workspace allocated quota exceeded..." for shared-workspace peak-hour burst
# throttling, even when personal daily free quota is still available and retries succeed
# seconds later. Treat it as transient retryable 429 rather than permanent quota exhaustion.
_TRANSIENT_QUOTA_EXCLUSIONS = (
    "workspace allocated quota exceeded",
)


def _is_quota_exhausted_text(text: str) -> bool:
    """Detect billing / daily-or-monthly quota exhaustion without misclassifying transient RPM/TPM 429s."""
    low = (text or "").lower()
    if not low:
        return False
    if any(ex in low for ex in _TRANSIENT_QUOTA_EXCLUSIONS):
        return False
    if any(m in low for m in _QUOTA_HARD_MARKERS):
        return True
    if ("quota exceeded" in low or "quota_exceeded" in low) and not any(q in low for q in _TRANSIENT_RATE_QUALIFIERS):
        return True
    return False


def _extract_error_surface(stdout: str) -> str:
    """Extract only error/meta/non-JSON lines from stream-json stdout so repo files read by tools never trigger false-positive error classification."""
    if not stdout or not stdout.strip():
        return ""
    lines = stdout.splitlines()
    parsed_stream_events = 0
    error_lines: list[str] = []
    plain_lines: list[str] = []
    for raw_line in lines:
        s = raw_line.strip()
        if not s:
            continue
        if s.startswith("{") and s.endswith("}"):
            try:
                obj = json.loads(s)
            except json.JSONDecodeError:
                plain_lines.append(s)
                continue
            if isinstance(obj, dict) and ("role" in obj or "type" in obj):
                parsed_stream_events += 1
                role = obj.get("role")
                etype = str(obj.get("type") or "").lower()
                if (
                    role == "error"
                    or etype == "error"
                    or obj.get("error")
                    or obj.get("is_error") is True
                    or (role == "meta" and "error" in etype)
                ):
                    error_lines.append(s)
                continue
        plain_lines.append(s)
    if parsed_stream_events > 0:
        return "\n".join(error_lines + plain_lines)
    return stdout


def classify_error(
    rc: int,
    stdout: str,
    stderr: str,
    *,
    timed_out: bool = False,
    idle_timed_out: bool = False,
    output_invalid: bool = False,
    verify_failed: bool = False,
    scope_violation: bool = False,
    anti_cheat_violation: bool = False,
) -> str:
    if _SHUTDOWN_EVENT.is_set():
        return "SHUTDOWN"
    if idle_timed_out:
        return "IDLE_TIMEOUT"
    if timed_out:
        return "TIMEOUT"
    if scope_violation:
        return "SCOPE_VIOLATION"
    if anti_cheat_violation:
        return "ANTI_CHEAT_VIOLATION"
    if verify_failed:
        return "VERIFY_FAILED"
    # When a worker exits cleanly (rc == 0) and only fails output validation (e.g. JSON format),
    # never regex-scan the assistant's own stdout text for AUTH_ERROR / RATE_LIMIT markers —
    # code/security audits routinely quote "unauthorized", "401", or "429" inside valid prose.
    if rc == 0 and output_invalid:
        if not stderr.strip():
            return "INVALID_OUTPUT"
        combined = stderr.lower()
    else:
        combined = f"{stderr}\n{_extract_error_surface(stdout)}".lower()

    # Fatal configuration / CLI usage errors (do not retry)
    bad_config_markers = (
        "cannot combine --prompt",
        "unknown option",
        "unknown model",
        "model not found",
        "invalid model",
        "no such model",
        "unsupported model",
        "not found in config",
    )
    if any(m in combined for m in bad_config_markers):
        return "BAD_CONFIG"
    if rc == 42 and not combined.strip():
        return "BAD_CONFIG"

    # Fatal quota / billing exhaustion (fail fast on this provider so multi-bucket pool fails over immediately)
    if _is_quota_exhausted_text(combined) or any(m in combined for m in ("status 402", "http 402", "error 402")):
        return "QUOTA_EXHAUSTED"

    # Fatal auth errors (do not retry)
    auth_markers = (
        "invalid api key",
        "incorrect api key",
        "unauthorized",
        "authentication failed",
        "not logged in",
        "please login",
        "token expired",
        "status 401",
        "http 401",
        "error 401",
        "status 403",
        "http 403",
        "permission denied for model",
    )
    if any(m in combined for m in auth_markers):
        return "AUTH_ERROR"

    # Retryable rate limits
    rate_markers = (
        "429",
        "rate limit",
        "rate_limit",
        "too many requests",
        "throttl",
        "quota exceeded",
        "overloaded",
        "concurrency limit",
        "rpm limit",
        "tpm limit",
    )
    if any(m in combined for m in rate_markers):
        return "RATE_LIMIT"

    # Retryable network / upstream transient errors
    net_markers = (
        "fetch failed",
        "econnreset",
        "econnrefused",
        "etimedout",
        "eai_again",
        "enotfound",
        "socket hang up",
        "tls",
        "network error",
        "connection reset",
        "connection closed",
        "stream closed",
        "bad gateway",
        "service unavailable",
        "gateway timeout",
        "status 500",
        "status 502",
        "status 503",
        "status 504",
        "http 502",
        "http 503",
        "http 504",
        "internal server error",
    )
    if any(m in combined for m in net_markers):
        return "NETWORK_TRANSIENT"

    if rc != 0:
        return "PROCESS_CRASH"
    if output_invalid:
        return "INVALID_OUTPUT"
    return "PROCESS_CRASH"


def compute_backoff_seconds(
    error_kind: str,
    attempt: int,
    base_s: float = 3.0,
    max_s: float = 60.0,
    *,
    no_backoff: bool = False,
) -> float:
    """Exponential backoff with full jitter; rate limits back off more aggressively unless no_backoff=True."""
    if no_backoff and error_kind in ("RATE_LIMIT", "NETWORK_TRANSIENT"):
        return 0.0
    if error_kind == "IDLE_TIMEOUT":
        # Fast retry on silent hang
        raw = min(max_s, max(1.5, base_s * 0.75) * (1.5 ** max(0, attempt - 1)))
        return round(raw * random.uniform(0.7, 1.3), 2)
    mult = 2.5 if error_kind == "RATE_LIMIT" else 1.0
    raw = min(max_s, base_s * mult * (2 ** max(0, attempt - 1)))
    return round(raw * random.uniform(0.7, 1.3), 2)


class AdaptiveConcurrencyGate:
    """Thread-safe AIMD concurrency gate + shared rate-limit cooldown + optional probe-up."""

    def __init__(
        self,
        max_limit: int,
        *,
        adaptive: bool = True,
        throttle_on_rate_limit: bool = True,
        min_limit: int | None = None,
        recover_after_ok: int = 8,
        probe_up: bool = False,
        hard_max_limit: int | None = None,
        max_tasks: int | None = None,
        fail_threshold: int = 5,
        name: str = "default",
    ) -> None:
        self.name = name
        self.initial_limit = max(1, max_limit)
        self.max_limit = max(self.initial_limit, hard_max_limit or self.initial_limit)
        self.adaptive = adaptive
        self.throttle_on_rate_limit = throttle_on_rate_limit
        self.probe_up = probe_up
        self.min_limit = max(1, min_limit if min_limit is not None else max(2, self.initial_limit // 4))
        if self.min_limit > self.max_limit:
            self.min_limit = self.max_limit
        self.recover_after_ok = max(2, recover_after_ok)
        self.current_limit = self.initial_limit
        self.max_tasks = int(max_tasks) if max_tasks is not None else None
        self.fail_threshold = max(0, int(fail_threshold))
        self.disabled = False
        self.disabled_reason: str | None = None
        self.disabled_at: float | None = None
        self.tasks_dispatched = 0
        self._consecutive_health_failures = 0
        self._in_flight = 0
        self._consecutive_ok = 0
        self._cooldown_until = 0.0
        self._cond = threading.Condition()
        self.events: list[dict[str, Any]] = []

    def is_available(self) -> bool:
        with self._cond:
            if self.disabled:
                return False
            if self.max_tasks is not None and self.tasks_dispatched >= self.max_tasks:
                return False
            return True

    def try_claim_task_quota(self) -> tuple[bool, bool]:
        """Atomically reserve one task slot against max_tasks. Returns (claimed, just_hit_cap)."""
        with self._cond:
            if self.disabled:
                return False, False
            if self.max_tasks is not None and self.tasks_dispatched >= self.max_tasks:
                return False, False
            self.tasks_dispatched += 1
            hit_cap = self.max_tasks is not None and self.tasks_dispatched >= self.max_tasks
            if hit_cap:
                self.events.append({
                    "ts": round(time.time(), 2),
                    "bucket": self.name,
                    "action": "capped",
                    "max_tasks": self.max_tasks,
                })
                self._cond.notify_all()
            return True, hit_cap

    def refund_task_quota(self) -> None:
        with self._cond:
            self.tasks_dispatched = max(0, self.tasks_dispatched - 1)
            self._cond.notify_all()

    def trip(self, reason: str) -> bool:
        """Disable this bucket permanently for the remainder of the run. Returns True on first trip."""
        with self._cond:
            if self.disabled:
                return False
            self.disabled = True
            self.disabled_reason = reason
            self.disabled_at = round(time.time(), 2)
            self.events.append({
                "ts": self.disabled_at,
                "bucket": self.name,
                "action": "trip",
                "reason": reason,
            })
            self._cond.notify_all()
            return True

    def record_bucket_health(self, ok: bool, error_kind: str | None = None) -> tuple[bool, str | None]:
        """Update per-bucket circuit breaker state. Returns (newly_tripped, reason)."""
        if ok:
            with self._cond:
                self._consecutive_health_failures = 0
            self.record_success()
            return False, None
        kind = str(error_kind or "")
        if kind in BUCKET_FATAL_ERRORS:
            reason = f"fatal provider error: {kind}"
            return self.trip(reason), reason
        if kind in BUCKET_HEALTH_ERRORS:
            trip_reason: str | None = None
            with self._cond:
                self._consecutive_health_failures += 1
                if self.fail_threshold > 0 and self._consecutive_health_failures >= self.fail_threshold:
                    trip_reason = f"{self._consecutive_health_failures} consecutive provider failures (last={kind})"
            if trip_reason is not None:
                return self.trip(trip_reason), trip_reason
        return False, None

    def state_snapshot(self) -> dict[str, Any]:
        with self._cond:
            capped = self.max_tasks is not None and self.tasks_dispatched >= self.max_tasks
            return {
                "limit": self.current_limit,
                "in_flight": self._in_flight,
                "disabled": self.disabled,
                "disabled_reason": self.disabled_reason,
                "capped": capped,
                "tasks_dispatched": self.tasks_dispatched,
                "max_tasks": self.max_tasks,
                "consecutive_failures": self._consecutive_health_failures,
            }

    def set_limits(self, *, current_limit: int | None = None, max_limit: int | None = None) -> None:
        """Dynamically tune limits (e.g. from control file) without restarting pool."""
        with self._cond:
            old = self.current_limit
            if max_limit is not None:
                self.max_limit = max(self.min_limit, int(max_limit))
                if self.current_limit > self.max_limit:
                    self.current_limit = self.max_limit
            if current_limit is not None:
                target = max(self.min_limit, min(self.max_limit, int(current_limit)))
                self.current_limit = target
            if self.current_limit != old:
                self.events.append({
                    "ts": round(time.time(), 2),
                    "bucket": self.name,
                    "action": "tune",
                    "from": old,
                    "to": self.current_limit,
                })
                self._cond.notify_all()

    def acquire(self) -> bool:
        with self._cond:
            while True:
                if _SHUTDOWN_EVENT.is_set() or self.disabled:
                    return False
                now = time.monotonic()
                if now < self._cooldown_until:
                    wait_s = min(self._cooldown_until - now, 0.5)
                    self._cond.wait(timeout=wait_s)
                    continue
                if self._in_flight < self.current_limit:
                    self._in_flight += 1
                    return True
                self._cond.wait(timeout=0.25)

    def release(self) -> None:
        with self._cond:
            self._in_flight = max(0, self._in_flight - 1)
            self._cond.notify_all()

    def record_success(self) -> None:
        if not self.adaptive:
            return
        with self._cond:
            self._consecutive_ok += 1
            ceiling = self.max_limit if self.probe_up else min(self.initial_limit, self.max_limit)
            if self.current_limit < ceiling and self._consecutive_ok >= self.recover_after_ok:
                old = self.current_limit
                self.current_limit = min(ceiling, self.current_limit + 1)
                self._consecutive_ok = 0
                self.events.append({
                    "ts": round(time.time(), 2),
                    "bucket": self.name,
                    "action": "probe_up" if self.current_limit > self.initial_limit else "step_up",
                    "from": old,
                    "to": self.current_limit,
                })
                self._cond.notify_all()

    def record_throttle(self, error_kind: str) -> None:
        if not self.adaptive or not self.throttle_on_rate_limit:
            return
        if error_kind not in ("RATE_LIMIT", "NETWORK_TRANSIENT"):
            return
        with self._cond:
            self._consecutive_ok = 0
            cooldown = 6.0 if error_kind == "RATE_LIMIT" else 2.0
            self._cooldown_until = max(self._cooldown_until, time.monotonic() + cooldown)
            if error_kind == "RATE_LIMIT" or self.current_limit > self.min_limit:
                factor = 0.65 if error_kind == "RATE_LIMIT" else 0.85
                new_limit = max(self.min_limit, int(self.current_limit * factor))
                if new_limit == self.current_limit and self.current_limit > self.min_limit:
                    new_limit = self.current_limit - 1
                if new_limit < self.current_limit:
                    old = self.current_limit
                    self.current_limit = new_limit
                    self.events.append({
                        "ts": round(time.time(), 2),
                        "bucket": self.name,
                        "action": "step_down",
                        "reason": error_kind,
                        "from": old,
                        "to": self.current_limit,
                    })
            self._cond.notify_all()


class BucketGateManager:
    """Manages independent per-(backend, model) AIMD gates + optional live control file."""

    def __init__(
        self,
        *,
        default_limit: int,
        bucket_limits: dict[str, int] | None = None,
        bucket_max_tasks: dict[str, int] | None = None,
        bucket_fail_threshold: int = 5,
        adaptive: bool = True,
        min_limit: int | None = None,
        probe_up: bool = False,
        hard_max_limit: int | None = None,
        control_file: Path | None = None,
        no_throttle_pred: Callable[[str, str], bool] | None = None,
    ) -> None:
        self.default_limit = max(1, default_limit)
        self.bucket_limits = dict(bucket_limits or {})
        self.bucket_max_tasks = dict(bucket_max_tasks or {})
        self.bucket_fail_threshold = max(0, int(bucket_fail_threshold))
        self.adaptive = adaptive
        self.min_limit = min_limit
        self.probe_up = probe_up
        self.hard_max_limit = hard_max_limit
        self.control_file = control_file
        self.no_throttle_pred = no_throttle_pred
        self._lock = threading.Lock()
        self._gates: dict[str, AdaptiveConcurrencyGate] = {}
        self._last_ctrl_check = 0.0
        self._last_ctrl_mtime = 0.0

    def bucket_key(self, backend: str, model: str) -> str:
        return f"{backend}/{model}"

    def _resolve_initial_limit(self, backend: str, model: str) -> int:
        key = self.bucket_key(backend, model)
        if key in self.bucket_limits:
            return self.bucket_limits[key]
        if backend in self.bucket_limits:
            return self.bucket_limits[backend]
        return self.default_limit

    def _resolve_max_tasks(self, backend: str, model: str) -> int | None:
        key = self.bucket_key(backend, model)
        if key in self.bucket_max_tasks:
            return self.bucket_max_tasks[key]
        if backend in self.bucket_max_tasks:
            return self.bucket_max_tasks[backend]
        return None

    def get(self, backend: str, model: str) -> AdaptiveConcurrencyGate:
        key = self.bucket_key(backend, model)
        with self._lock:
            gate = self._gates.get(key)
            if gate is None:
                init_lim = self._resolve_initial_limit(backend, model)
                max_tasks = self._resolve_max_tasks(backend, model)
                hard_max = self.hard_max_limit
                if hard_max is None and self.probe_up:
                    hard_max = max(init_lim + 4, int(init_lim * 2))
                skip_throttle = bool(self.no_throttle_pred(backend, model)) if self.no_throttle_pred else False
                gate = AdaptiveConcurrencyGate(
                    max_limit=init_lim,
                    adaptive=self.adaptive,
                    throttle_on_rate_limit=not skip_throttle,
                    min_limit=self.min_limit,
                    probe_up=self.probe_up,
                    hard_max_limit=hard_max,
                    max_tasks=max_tasks,
                    fail_threshold=self.bucket_fail_threshold,
                    name=key,
                )
                self._gates[key] = gate
        self.poll_control_file()
        return gate

    def poll_control_file(self) -> None:
        if self.control_file is None:
            return
        now = time.monotonic()
        with self._lock:
            if now - self._last_ctrl_check < 2.0:
                return
            self._last_ctrl_check = now
        try:
            st = self.control_file.stat()
        except OSError:
            return
        if st.st_mtime <= self._last_ctrl_mtime:
            return
        try:
            data = json.loads(self.control_file.read_text(encoding="utf-8"))
        except Exception:
            return
        if not isinstance(data, dict):
            return
        with self._lock:
            self._last_ctrl_mtime = st.st_mtime
            gates_snapshot = dict(self._gates)
        for k, v in data.items():
            if not isinstance(v, (int, float)) or int(v) < 1:
                continue
            iv = int(v)
            if k in ("*", "default", "concurrency", "max_limit"):
                for g in gates_snapshot.values():
                    g.set_limits(current_limit=iv, max_limit=max(g.max_limit, iv))
            elif k in gates_snapshot:
                g = gates_snapshot[k]
                g.set_limits(current_limit=iv, max_limit=max(g.max_limit, iv))
            else:
                # Match backend prefix (e.g. "qoder")
                for bk, g in gates_snapshot.items():
                    if bk.startswith(f"{k}/"):
                        g.set_limits(current_limit=iv, max_limit=max(g.max_limit, iv))

    def limits_snapshot(self) -> dict[str, int]:
        with self._lock:
            return {k: g.current_limit for k, g in sorted(self._gates.items())}

    def states_snapshot(self) -> dict[str, dict[str, Any]]:
        with self._lock:
            return {k: g.state_snapshot() for k, g in sorted(self._gates.items())}

    def total_current_limit(self) -> int:
        with self._lock:
            if not self._gates:
                return self.default_limit
            return sum(g.current_limit for g in self._gates.values())

    def all_events(self) -> list[dict[str, Any]]:
        with self._lock:
            ev: list[dict[str, Any]] = []
            for g in self._gates.values():
                ev.extend(g.events)
        ev.sort(key=lambda x: x.get("ts", 0))
        return ev


def parse_bucket_limits(spec: str | None) -> dict[str, int]:
    """Parse `--bucket-limits 'qoder/auto=12,kimi/openai/gpt-4.1=20'` into resolved map."""
    if not spec or not spec.strip():
        return {}
    out: dict[str, int] = {}
    for raw_part in spec.split(","):
        part = raw_part.strip()
        if not part:
            continue
        sep = "=" if "=" in part else (":" if ":" in part else None)
        if not sep:
            raise ValueError(f"Invalid --bucket-limits entry {part!r}; expected key=N")
        key, val_s = part.rsplit(sep, 1)
        key = key.strip()
        val = int(val_s.strip())
        if val < 1:
            raise ValueError(f"Bucket limit must be >= 1 for {key!r}")
        if "/" in key:
            backend, model_alias = key.split("/", 1)
            b = backend.strip().lower()
            resolved_model = resolve_model(b, model_alias.strip())
            out[f"{b}/{resolved_model}"] = val
        else:
            out[key.lower()] = val
    return out


def parse_bucket_max_tasks(spec: str | None) -> dict[str, int]:
    """Parse `--bucket-max-tasks 'qoder/auto=120,kimi/openai/gpt-4.1=500'` into resolved map."""
    if not spec or not spec.strip():
        return {}
    out: dict[str, int] = {}
    for raw_part in spec.split(","):
        part = raw_part.strip()
        if not part:
            continue
        sep = "=" if "=" in part else (":" if ":" in part else None)
        if not sep:
            raise ValueError(f"Invalid --bucket-max-tasks entry {part!r}; expected key=N")
        key, val_s = part.rsplit(sep, 1)
        key = key.strip()
        val = int(val_s.strip())
        if val < 0:
            raise ValueError(f"Bucket max_tasks must be >= 0 for {key!r}")
        if "/" in key:
            backend, model_alias = key.split("/", 1)
            b = backend.strip().lower()
            resolved_model = resolve_model(b, model_alias.strip())
            out[f"{b}/{resolved_model}"] = val
        else:
            out[key.lower()] = val
    return out


def parse_model_pool(spec: str | list[Any] | None, default_backend: str) -> list[tuple[str, str]]:
    """Parse --model-pool 'default' or 'kimi/openai/gpt-4.1,kimi/anthropic/claude-sonnet-4,...' into canonical (backend, model) pairs."""
    if not spec:
        return []
    if isinstance(spec, str) and spec.strip().lower() in ("default", "auto"):
        return list(DEFAULT_MODEL_POOL)
    raw_items: list[Any] = [p.strip() for p in spec.split(",") if p.strip()] if isinstance(spec, str) else list(spec)
    seen: set[tuple[str, str]] = set()
    out: list[tuple[str, str]] = []
    for item in raw_items:
        if isinstance(item, (list, tuple)) and len(item) == 2:
            b = str(item[0]).strip().lower()
            m = resolve_model(b, str(item[1]).strip())
        else:
            s = str(item).strip()
            if not s:
                continue
            if s.startswith(("kimi/", "qoder/")):
                b, raw_m = s.split("/", 1)
                b = b.strip().lower()
                m = resolve_model(b, raw_m.strip())
            else:
                b = default_backend.strip().lower()
                m = resolve_model(b, s)
        pair = (b, m)
        if pair not in seen:
            seen.add(pair)
            out.append(pair)
    return out


# ---------------------------------------------------------------------------
# Backend discovery, model resolution & isolated runtime builders
# ---------------------------------------------------------------------------

def resolve_binary(backend: str, explicit: str | None = None) -> str:
    if explicit:
        return os.path.expanduser(explicit)
    if backend == "kimi":
        for cand in (
            shutil.which("kimi"),
            os.path.expanduser("~/.local/opt/node/bin/kimi"),
            os.path.expanduser("~/.local/bin/kimi"),
        ):
            if cand and os.path.isfile(cand):
                return cand
        return "kimi"
    if backend == "qoder":
        for cand in (
            shutil.which("qodercli"),
            os.path.expanduser("~/.local/bin/qodercli"),
        ):
            if cand and os.path.isfile(cand):
                return cand
        return "qodercli"
    raise ValueError(f"Unsupported backend: {backend}")


def resolve_model(backend: str, model: str | None) -> str:
    if not model:
        return DEFAULT_MODELS[backend]
    key = model.strip().lower()
    aliases = MODEL_ALIASES.get(backend, {})
    return aliases.get(key, model.strip())


def prepare_qoder_config_dir(base: Path, worker_id: str, source_home: Path | None = None) -> Path:
    src = source_home or (Path.home() / ".qoder")
    cfg = base / f"qoder_{worker_id}"
    cfg.mkdir(parents=True, exist_ok=True)
    os.chmod(cfg, 0o700)
    for name in QODER_COPY_ITEMS:
        s = src / name
        if not s.exists():
            continue
        d = cfg / name
        if s.is_dir():
            shutil.copytree(s, d, dirs_exist_ok=True)
        else:
            shutil.copy2(s, d)
    for name in QODER_LINK_ITEMS:
        s = src / name
        d = cfg / name
        if s.exists() and not d.exists():
            os.symlink(s, d)
    for name in QODER_EMPTY_DIRS:
        (cfg / name).mkdir(exist_ok=True)
    return cfg


# ---------------------------------------------------------------------------
# Zero-backoff infinite-retry local transparent proxy
# ---------------------------------------------------------------------------

PRIMARY_PROXY_PROVIDER = "openai"
DEFAULT_KIMI_PROXY_PROVIDERS: tuple[str, ...] = (
    "openai",
    "anthropic",
    "qwen",
    "deepseek",
    "openrouter",
)
PROXY_RETRYABLE_STATUSES = frozenset({408, 429, 500, 502, 503, 504, 520, 521, 522, 524})
_HOP_BY_HOP_HEADERS = frozenset({
    "connection",
    "keep-alive",
    "proxy-authenticate",
    "proxy-authorization",
    "te",
    "trailers",
    "transfer-encoding",
    "upgrade",
})


def read_kimi_config_metadata(source_home: Path | None = None) -> tuple[dict[str, str], dict[str, str]]:
    """Read non-secret provider base_url and model->provider mappings from ~/.kimi-code/config.toml."""
    cfg_path = (source_home or (Path.home() / ".kimi-code")) / "config.toml"
    if not cfg_path.is_file():
        return {}, {}
    try:
        data = tomllib.loads(cfg_path.read_text(encoding="utf-8"))
    except Exception:
        return {}, {}
    provider_urls: dict[str, str] = {}
    raw_providers = data.get("providers")
    if isinstance(raw_providers, dict):
        for pname, pcfg in raw_providers.items():
            if isinstance(pcfg, dict):
                url = pcfg.get("base_url")
                if isinstance(url, str) and url.strip():
                    provider_urls[str(pname)] = url.strip()
    model_providers: dict[str, str] = {}
    raw_models = data.get("models")
    if isinstance(raw_models, dict):
        for mname, mcfg in raw_models.items():
            if isinstance(mcfg, dict):
                prov = mcfg.get("provider")
                if isinstance(prov, str) and prov.strip():
                    model_providers[str(mname)] = prov.strip()
    return provider_urls, model_providers


def resolve_kimi_provider(
    backend: str,
    model: str,
    model_providers: dict[str, str] | None = None,
) -> str | None:
    if backend != "kimi":
        return None
    raw = (model or "").strip()
    if not raw:
        return None
    if model_providers and raw in model_providers:
        return model_providers[raw]
    if "/" in raw:
        return raw.split("/", 1)[0].strip()
    return None


def is_primary_proxy_model(
    backend: str,
    model: str,
    model_providers: dict[str, str] | None = None,
) -> bool:
    if backend != "kimi":
        return False
    low = (model or "").strip().lower()
    if low == PRIMARY_PROXY_PROVIDER or low.startswith(f"{PRIMARY_PROXY_PROVIDER}/"):
        return True
    if model_providers and model_providers.get(model) == PRIMARY_PROXY_PROVIDER:
        return True
    return False


def is_proxied_kimi_model(
    backend: str,
    model: str,
    proxy_providers: set[str] | tuple[str, ...] | None,
    model_providers: dict[str, str] | None = None,
) -> bool:
    if backend != "kimi" or not proxy_providers:
        return False
    prov = resolve_kimi_provider(backend, model, model_providers)
    return bool(prov and prov in proxy_providers)


def parse_provider_list(spec: str | None) -> tuple[str, ...]:
    if not spec:
        return ()
    out: list[str] = []
    for part in spec.split(","):
        p = part.strip()
        if p and p.lower() != "none" and p not in out:
            out.append(p)
    return tuple(out)


def _toml_section_provider_name(section_header: str) -> str | None:
    """Extract provider key from `[providers.openai]` or `[providers."openai"]`."""
    m = re.match(r"""^\s*\[\s*providers\s*\.\s*(?:"([^"]+)"|'([^']+)'|([A-Za-z0-9_-]+))\s*\]\s*(?:#.*)?$""", section_header)
    if not m:
        return None
    return m.group(1) or m.group(2) or m.group(3)


def rewrite_kimi_config_provider_urls(config_text: str, overrides: dict[str, str]) -> str:
    """Rewrite `base_url` entries for selected `[providers.<name>]` tables in TOML text."""
    if not overrides:
        return config_text
    lines = config_text.splitlines(keepends=True)
    out_lines: list[str] = []
    cur_provider: str | None = None
    replaced: set[str] = set()
    base_url_re = re.compile(r"""^(\s*base_url\s*=\s*)(?:"(?:[^"\\]|\\.)*"|'[^']*')(.*)$""")

    for line in lines:
        stripped = line.strip()
        if stripped.startswith("[") and not stripped.startswith("[["):
            cur_provider = _toml_section_provider_name(stripped)
            out_lines.append(line)
            continue
        if cur_provider in overrides:
            m = base_url_re.match(line.rstrip("\r\n"))
            if m:
                eol = "\r\n" if line.endswith("\r\n") else ("\n" if line.endswith("\n") else "")
                new_url_lit = json.dumps(overrides[cur_provider])
                out_lines.append(f"{m.group(1)}{new_url_lit}{m.group(2)}{eol}")
                replaced.add(cur_provider)
                continue
        out_lines.append(line)

    result = "".join(out_lines)
    # Validate rewritten TOML parses cleanly and matches every applied override
    parsed = tomllib.loads(result)
    providers = parsed.get("providers") or {}
    for pname in replaced:
        if not isinstance(providers.get(pname), dict) or providers[pname].get("base_url") != overrides[pname]:
            raise ValueError(f"Failed to verify rewritten base_url for provider {pname!r}")
    return result


def _ensure_no_proxy_loopback(env: dict[str, str]) -> None:
    for key in ("NO_PROXY", "no_proxy"):
        existing = [p.strip() for p in env.get(key, "").split(",") if p.strip()]
        low = {p.lower() for p in existing}
        for host in ("127.0.0.1", "localhost"):
            if host not in low:
                existing.append(host)
                low.add(host)
        env[key] = ",".join(existing)


def _extract_usage_from_json_obj(obj: Any) -> tuple[int, int, int]:
    """Extract (input_tokens, output_tokens, cache_read_tokens) from OpenAI or Anthropic response objects."""
    if not isinstance(obj, dict):
        return 0, 0, 0
    in_tok = 0
    out_tok = 0
    cache_tok = 0

    def _read_usage(u: Any) -> None:
        nonlocal in_tok, out_tok, cache_tok
        if not isinstance(u, dict):
            return
        pt = u.get("prompt_tokens")
        it = u.get("input_tokens")
        ct = u.get("completion_tokens")
        ot = u.get("output_tokens")
        if isinstance(pt, int) and pt > in_tok:
            in_tok = pt
        if isinstance(it, int) and it > in_tok:
            in_tok = it
        if isinstance(ct, int) and ct > out_tok:
            out_tok = ct
        if isinstance(ot, int) and ot > out_tok:
            out_tok = ot
        cr = u.get("cache_read_input_tokens")
        if isinstance(cr, int) and cr > cache_tok:
            cache_tok = cr
        ptd = u.get("prompt_tokens_details") or u.get("input_tokens_details")
        if isinstance(ptd, dict):
            cc = ptd.get("cached_tokens")
            if isinstance(cc, int) and cc > cache_tok:
                cache_tok = cc
        cc2 = u.get("cached_tokens")
        if isinstance(cc2, int) and cc2 > cache_tok:
            cache_tok = cc2

    _read_usage(obj.get("usage"))
    msg = obj.get("message")
    if isinstance(msg, dict):
        _read_usage(msg.get("usage"))
    resp_obj = obj.get("response")
    if isinstance(resp_obj, dict):
        _read_usage(resp_obj.get("usage"))
    return in_tok, out_tok, cache_tok


class _UsageStreamSniffer:
    """Lightweight streaming sniffer for OpenAI/Anthropic SSE & JSON usage telemetry."""

    def __init__(self, is_sse: bool) -> None:
        self.is_sse = is_sse
        self._buf = bytearray()
        self._json_buf = bytearray()
        self._json_cap = 262144  # 256 KiB cap for non-SSE JSON responses
        self.input_tokens = 0
        self.output_tokens = 0
        self.cache_read_tokens = 0

    def _inspect_json_text(self, text: str) -> None:
        if "usage" not in text:
            return
        try:
            obj = json.loads(text)
        except Exception:
            return
        it, ot, ct = _extract_usage_from_json_obj(obj)
        if it > self.input_tokens:
            self.input_tokens = it
        if ot > self.output_tokens:
            self.output_tokens = ot
        if ct > self.cache_read_tokens:
            self.cache_read_tokens = ct

    def feed(self, chunk: bytes) -> None:
        if not chunk:
            return
        if not self.is_sse:
            if len(self._json_buf) < self._json_cap:
                rem = self._json_cap - len(self._json_buf)
                self._json_buf.extend(chunk[:rem])
            return
        self._buf.extend(chunk)
        while True:
            nl = self._buf.find(b"\n")
            if nl < 0:
                if len(self._buf) > 131072:
                    self._buf.clear()
                break
            line_bytes = bytes(self._buf[:nl])
            del self._buf[: nl + 1]
            self._process_sse_line(line_bytes)

    def _process_sse_line(self, line_bytes: bytes) -> None:
        if b"usage" not in line_bytes:
            return
        try:
            s = line_bytes.decode("utf-8", errors="ignore").strip()
        except Exception:
            return
        if s.startswith("data:"):
            s = s[5:].strip()
        if not s or s == "[DONE]" or not s.startswith("{"):
            return
        self._inspect_json_text(s)

    def finalize(self) -> tuple[int, int, int]:
        if self.is_sse:
            if self._buf:
                self._process_sse_line(bytes(self._buf))
                self._buf.clear()
        elif self._json_buf:
            try:
                text = self._json_buf.decode("utf-8", errors="ignore").strip()
                if text.startswith("{"):
                    self._inspect_json_text(text)
            except Exception:
                pass
            self._json_buf.clear()
        return self.input_tokens, self.output_tokens, self.cache_read_tokens


class _ProxyThreadingHTTPServer(http.server.ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True
    request_queue_size = 2048


class LocalRetryProxy:
    """Transparent local HTTP/1.1 proxy that retries transient 429/5xx/network errors without backoff.

    Kimi Code hardcodes exponential backoff (0.5s..32s+jitter) on HTTP 429 inside its core loop.
    Routing `[providers.<name>]` through this loopback proxy absorbs 429/5xx immediately at 0ms
    (or fixed small delay) so Kimi never enters multi-second exponential backoff sleeps.
    """

    def __init__(
        self,
        upstream_base_url: str,
        *,
        retry_delay_ms: int = 0,
        retry_jitter_ms: int = 0,
        retry_backoff_max_ms: int = 0,
        provider_name: str = PRIMARY_PROXY_PROVIDER,
        upstream_timeout_s: float = 120.0,
        retryable_statuses: frozenset[int] = PROXY_RETRYABLE_STATUSES,
        max_non_429_retries: int = 24,
        ssl_context: ssl.SSLContext | None = None,
    ) -> None:
        parsed = urllib.parse.urlsplit(upstream_base_url.strip())
        if parsed.scheme not in ("http", "https") or not parsed.hostname:
            raise ValueError(f"Invalid upstream_base_url for LocalRetryProxy: {upstream_base_url!r}")
        self.upstream_base_url = upstream_base_url.strip()
        self.provider_name = provider_name
        self._scheme = parsed.scheme
        self._host = parsed.hostname
        self._port = parsed.port or (443 if parsed.scheme == "https" else 80)
        self._netloc = parsed.netloc
        self._base_path = parsed.path.rstrip("/")
        self.retry_delay_ms = max(0, int(retry_delay_ms))
        self.retry_jitter_ms = max(0, int(retry_jitter_ms))
        self.retry_backoff_max_ms = max(0, int(retry_backoff_max_ms))
        self.upstream_timeout_s = float(upstream_timeout_s)
        self.retryable_statuses = retryable_statuses
        self.max_non_429_retries = max(0, int(max_non_429_retries))
        self._ssl_ctx = ssl_context or (ssl.create_default_context() if self._scheme == "https" else None)
        self._stop_event = threading.Event()
        self._stats_lock = threading.Lock()
        self._stats: dict[str, int] = {
            "requests": 0,
            "upstream_attempts": 0,
            "retries_total": 0,
            "retries_429": 0,
            "retries_5xx": 0,
            "retries_net": 0,
            "client_aborts": 0,
            "responses_2xx": 0,
            "responses_4xx": 0,
            "responses_quota_exhausted": 0,
            "input_tokens": 0,
            "output_tokens": 0,
            "cache_read_tokens": 0,
        }
        self._worker_usage: dict[str, dict[str, int]] = {}
        self._worker_fatal: dict[str, tuple[str, str]] = {}
        self._server: _ProxyThreadingHTTPServer | None = None
        self._thread: threading.Thread | None = None
        self.port: int = 0

    def compute_retry_sleep_s(self, retry_index: int) -> float:
        if self.retry_backoff_max_ms > 0:
            base = max(self.retry_delay_ms, 100)
            delay_ms = min(self.retry_backoff_max_ms, base * (2 ** min(retry_index, 6)))
        else:
            delay_ms = self.retry_delay_ms
        if self.retry_jitter_ms > 0:
            delay_ms += random.uniform(0.0, float(self.retry_jitter_ms))
        return max(0.0, delay_ms / 1000.0)

    @property
    def local_base_url(self) -> str:
        if not self.port:
            raise RuntimeError("LocalRetryProxy has not been started")
        return f"http://127.0.0.1:{self.port}{self._base_path}"

    def worker_base_url(self, worker_id: str) -> str:
        if not self.port:
            raise RuntimeError("LocalRetryProxy has not been started")
        quoted = urllib.parse.quote(worker_id, safe="")
        return f"http://127.0.0.1:{self.port}/_apw/{quoted}{self._base_path}"

    def _inc(self, key: str, delta: int = 1) -> None:
        with self._stats_lock:
            self._stats[key] = self._stats.get(key, 0) + delta

    def _record_usage(self, worker_id: str | None, input_tokens: int, output_tokens: int, cache_read_tokens: int) -> None:
        if input_tokens <= 0 and output_tokens <= 0 and cache_read_tokens <= 0:
            return
        with self._stats_lock:
            self._stats["input_tokens"] = self._stats.get("input_tokens", 0) + input_tokens
            self._stats["output_tokens"] = self._stats.get("output_tokens", 0) + output_tokens
            self._stats["cache_read_tokens"] = self._stats.get("cache_read_tokens", 0) + cache_read_tokens
            if worker_id:
                wu = self._worker_usage.setdefault(
                    worker_id,
                    {"input_tokens": 0, "output_tokens": 0, "cache_read_tokens": 0},
                )
                wu["input_tokens"] += input_tokens
                wu["output_tokens"] += output_tokens
                wu["cache_read_tokens"] += cache_read_tokens

    def pop_worker_usage(self, worker_id: str) -> dict[str, int]:
        with self._stats_lock:
            return self._worker_usage.pop(
                worker_id,
                {"input_tokens": 0, "output_tokens": 0, "cache_read_tokens": 0},
            )

    def _record_worker_fatal(self, worker_id: str | None, kind: str, detail: str) -> None:
        if not worker_id:
            return
        with self._stats_lock:
            self._worker_fatal.setdefault(worker_id, (kind, detail))

    def get_worker_fatal(self, worker_id: str) -> tuple[str, str] | None:
        with self._stats_lock:
            return self._worker_fatal.get(worker_id)

    def pop_worker_fatal(self, worker_id: str) -> tuple[str, str] | None:
        with self._stats_lock:
            return self._worker_fatal.pop(worker_id, None)

    def stats_snapshot(self) -> dict[str, Any]:
        with self._stats_lock:
            snap = dict(self._stats)
        return {
            "enabled": True,
            "provider": self.provider_name,
            "upstream_url": self.upstream_base_url,
            "local_base_url": f"http://127.0.0.1:{self.port}{self._base_path}" if self.port else None,
            "retry_delay_ms": self.retry_delay_ms,
            "retry_jitter_ms": self.retry_jitter_ms,
            "retry_backoff_max_ms": self.retry_backoff_max_ms,
            **snap,
        }

    def start(self) -> str:
        if self._server is not None:
            return self.local_base_url
        proxy = self

        class Handler(http.server.BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, _format: str, *_args: Any) -> None:
                return

            def _is_client_disconnected(self) -> bool:
                sock = self.connection
                try:
                    if hasattr(select, "poll"):
                        poller = select.poll()
                        poller.register(sock.fileno(), select.POLLIN)
                        ready = bool(poller.poll(0))
                    else:
                        readable, _, _ = select.select([sock], [], [], 0.0)
                        ready = bool(readable)
                    if not ready:
                        return False
                    peek = sock.recv(1, socket.MSG_PEEK)
                    return peek == b""
                except BlockingIOError:
                    return False
                except (OSError, ValueError):
                    return True

            def _read_request_body(self) -> bytes:
                te = (self.headers.get("Transfer-Encoding") or "").lower()
                if "chunked" in te:
                    chunks: list[bytes] = []
                    while True:
                        size_line = self.rfile.readline()
                        if not size_line:
                            break
                        size_token = size_line.split(b";", 1)[0].strip()
                        if not size_token:
                            continue
                        chunk_len = int(size_token, 16)
                        if chunk_len == 0:
                            # Consume optional trailer headers up to blank line
                            while True:
                                trailer = self.rfile.readline()
                                if not trailer or trailer in (b"\r\n", b"\n"):
                                    break
                            break
                        chunks.append(self.rfile.read(chunk_len))
                        self.rfile.read(2)  # trailing CRLF
                    return b"".join(chunks)
                cl = self.headers.get("Content-Length")
                if cl is not None:
                    length = int(cl.strip() or "0")
                    return self.rfile.read(length) if length > 0 else b""
                return b""

            def _build_upstream_headers(self, body_len: int) -> dict[str, str]:
                out: dict[str, str] = {}
                for k, v in self.headers.items():
                    kl = k.lower()
                    if kl in _HOP_BY_HOP_HEADERS or kl in ("host", "content-length"):
                        continue
                    out[k] = v
                out["Host"] = proxy._netloc
                out["Connection"] = "close"
                if body_len > 0 or self.command in ("POST", "PUT", "PATCH"):
                    out["Content-Length"] = str(body_len)
                return out

            def _handle_proxy(self) -> None:
                self.close_connection = True
                proxy._inc("requests")
                try:
                    body = self._read_request_body()
                except Exception:
                    proxy._inc("client_aborts")
                    return

                req_headers = self._build_upstream_headers(len(body))
                target_path = self.path or "/"
                worker_id: str | None = None
                if target_path.startswith("/_apw/"):
                    rest = target_path[6:]
                    slash_idx = rest.find("/")
                    if slash_idx > 0:
                        worker_id = urllib.parse.unquote(rest[:slash_idx])
                        target_path = rest[slash_idx:]
                    elif rest:
                        worker_id = urllib.parse.unquote(rest)
                        target_path = "/"
                method = self.command
                retry_idx = 0
                non_429_retries = 0

                def _send_buffered_error(status_code: int, reason: str, hdrs: list[tuple[str, str]], payload: bytes) -> None:
                    self.send_response(status_code, reason)
                    for hk, hv in hdrs:
                        hkl = hk.lower()
                        if hkl in _HOP_BY_HOP_HEADERS or hkl == "content-length":
                            continue
                        self.send_header(hk, hv)
                    self.send_header("Content-Length", str(len(payload)))
                    self.send_header("Connection", "close")
                    self.end_headers()
                    if method != "HEAD" and payload:
                        self.wfile.write(payload)
                        self.wfile.flush()

                while not proxy._stop_event.is_set() and not _SHUTDOWN_EVENT.is_set():
                    if self._is_client_disconnected():
                        proxy._inc("client_aborts")
                        return

                    proxy._inc("upstream_attempts")
                    conn: http.client.HTTPConnection | None = None
                    sent_headers = False
                    try:
                        if proxy._scheme == "https":
                            conn = http.client.HTTPSConnection(
                                proxy._host,
                                proxy._port,
                                timeout=proxy.upstream_timeout_s,
                                context=proxy._ssl_ctx,
                            )
                        else:
                            conn = http.client.HTTPConnection(
                                proxy._host,
                                proxy._port,
                                timeout=proxy.upstream_timeout_s,
                            )
                        conn.request(method, target_path, body=body if body else None, headers=req_headers)
                        resp = conn.getresponse()

                        if resp.status in proxy.retryable_statuses:
                            err_body = b""
                            try:
                                err_body = resp.read(65536)
                            except Exception:
                                pass
                            resp_hdrs = list(resp.getheaders())
                            resp_status = resp.status
                            resp_reason = resp.reason
                            conn.close()
                            conn = None

                            # Fail fast on billing / quota exhaustion 429 so worker & bucket circuit breaker fail over immediately!
                            if resp_status == 429 and _is_quota_exhausted_text(err_body.decode("utf-8", errors="replace")):
                                proxy._inc("responses_4xx")
                                proxy._inc("responses_quota_exhausted")
                                proxy._record_worker_fatal(
                                    worker_id,
                                    "QUOTA_EXHAUSTED",
                                    f"HTTP 429 quota_exhausted: {err_body.decode('utf-8', errors='replace')[:200]}",
                                )
                                _send_buffered_error(resp_status, resp_reason, resp_hdrs, err_body)
                                return

                            if resp_status != 429:
                                non_429_retries += 1
                                if proxy.max_non_429_retries > 0 and non_429_retries >= proxy.max_non_429_retries:
                                    proxy._record_worker_fatal(
                                        worker_id,
                                        "NETWORK_TRANSIENT",
                                        f"status {resp_status} persistent upstream error after {non_429_retries} proxy attempts",
                                    )
                                    _send_buffered_error(resp_status, resp_reason, resp_hdrs, err_body)
                                    return

                            proxy._inc("retries_total")
                            if resp_status == 429:
                                proxy._inc("retries_429")
                            else:
                                proxy._inc("retries_5xx")
                            wait_s = proxy.compute_retry_sleep_s(retry_idx)
                            if resp_status != 429 and non_429_retries >= 3 and wait_s < 0.25:
                                wait_s = 0.25
                            retry_idx += 1
                            if wait_s > 0:
                                if proxy._stop_event.wait(timeout=wait_s):
                                    proxy._inc("client_aborts")
                                    return
                            continue

                        if 200 <= resp.status < 300:
                            proxy._inc("responses_2xx")
                        elif 400 <= resp.status < 500:
                            proxy._inc("responses_4xx")
                            if resp.status == 402:
                                proxy._inc("responses_quota_exhausted")
                                proxy._record_worker_fatal(
                                    worker_id,
                                    "QUOTA_EXHAUSTED",
                                    "status 402 payment required / quota exhausted",
                                )
                            elif resp.status in (401, 403):
                                proxy._record_worker_fatal(
                                    worker_id,
                                    "AUTH_ERROR",
                                    f"status {resp.status} unauthorized",
                                )

                        has_body = (
                            method != "HEAD"
                            and resp.status not in (204, 304)
                            and not (100 <= resp.status < 200)
                        )
                        upstream_cl = resp.getheader("Content-Length")
                        use_chunked = has_body and (bool(resp.chunked) or upstream_cl is None)

                        self.send_response(resp.status, resp.reason)
                        for hk, hv in resp.getheaders():
                            hkl = hk.lower()
                            if hkl in _HOP_BY_HOP_HEADERS:
                                continue
                            if use_chunked and hkl == "content-length":
                                continue
                            self.send_header(hk, hv)
                        if use_chunked:
                            self.send_header("Transfer-Encoding", "chunked")
                        self.send_header("Connection", "close")
                        self.end_headers()
                        sent_headers = True

                        if has_body:
                            ct_hdr = (resp.getheader("Content-Type") or "").lower()
                            ce_hdr = (resp.getheader("Content-Encoding") or "").lower()
                            sniff_usage = (200 <= resp.status < 300) and (not ce_hdr or ce_hdr == "identity")
                            sniffer = _UsageStreamSniffer(is_sse=("event-stream" in ct_hdr)) if sniff_usage else None
                            reader = getattr(resp, "read1", resp.read)
                            while True:
                                chunk = reader(16384)
                                if not chunk:
                                    break
                                if sniffer is not None:
                                    sniffer.feed(chunk)
                                if use_chunked:
                                    self.wfile.write(f"{len(chunk):x}\r\n".encode("ascii"))
                                    self.wfile.write(chunk)
                                    self.wfile.write(b"\r\n")
                                else:
                                    self.wfile.write(chunk)
                                self.wfile.flush()
                            if use_chunked:
                                self.wfile.write(b"0\r\n\r\n")
                                self.wfile.flush()
                            if sniffer is not None:
                                it, ot, ct = sniffer.finalize()
                                proxy._record_usage(worker_id, it, ot, ct)
                        return
                    except (BrokenPipeError, ConnectionAbortedError):
                        if sent_headers:
                            proxy._inc("client_aborts")
                            return
                        proxy._inc("retries_total")
                        proxy._inc("retries_net")
                        wait_s = proxy.compute_retry_sleep_s(retry_idx)
                        retry_idx += 1
                        if wait_s > 0:
                            if proxy._stop_event.wait(timeout=wait_s):
                                proxy._inc("client_aborts")
                                return
                    except (http.client.HTTPException, OSError, TimeoutError, ssl.SSLError) as exc:
                        if sent_headers:
                            return
                        non_429_retries += 1
                        if proxy.max_non_429_retries > 0 and non_429_retries >= proxy.max_non_429_retries:
                            proxy._record_worker_fatal(
                                worker_id,
                                "NETWORK_TRANSIENT",
                                f"status 502 upstream network error after {non_429_retries} attempts: {exc}",
                            )
                            err_bytes = f"Upstream network error after {non_429_retries} attempts: {exc}\n".encode("utf-8", errors="replace")
                            _send_buffered_error(502, "Bad Gateway", [("Content-Type", "text/plain; charset=utf-8")], err_bytes)
                            return
                        proxy._inc("retries_total")
                        proxy._inc("retries_net")
                        wait_s = proxy.compute_retry_sleep_s(retry_idx)
                        if non_429_retries >= 3 and wait_s < 0.25:
                            wait_s = 0.25
                        retry_idx += 1
                        if wait_s > 0:
                            if proxy._stop_event.wait(timeout=wait_s):
                                proxy._inc("client_aborts")
                                return
                    finally:
                        if conn is not None:
                            try:
                                conn.close()
                            except Exception:
                                pass

                proxy._inc("client_aborts")

            do_GET = _handle_proxy
            do_POST = _handle_proxy
            do_PUT = _handle_proxy
            do_PATCH = _handle_proxy
            do_DELETE = _handle_proxy
            do_HEAD = _handle_proxy
            do_OPTIONS = _handle_proxy

        self._stop_event.clear()
        self._server = _ProxyThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.port = int(self._server.server_address[1])
        self._thread = threading.Thread(
            target=self._server.serve_forever,
            kwargs={"poll_interval": 0.1},
            name=f"retry-proxy-{self.port}",
            daemon=True,
        )
        self._thread.start()
        with _CLEANUP_LOCK:
            _ACTIVE_PROXIES.add(self)
        return self.local_base_url

    def stop(self) -> None:
        self._stop_event.set()
        srv = self._server
        self._server = None
        if srv is not None:
            try:
                srv.shutdown()
            except Exception:
                pass
            try:
                srv.server_close()
            except Exception:
                pass
        with _CLEANUP_LOCK:
            _ACTIVE_PROXIES.discard(self)


def prepare_kimi_config_dir(
    base: Path,
    worker_id: str,
    *,
    readonly: bool = False,
    source_home: Path | None = None,
    provider_url_overrides: dict[str, str] | None = None,
) -> tuple[Path, Path | None]:
    src = source_home or (Path.home() / ".kimi-code")
    cfg = base / f"kimi_{worker_id}"
    cfg.mkdir(parents=True, exist_ok=True)
    os.chmod(cfg, 0o700)
    for name in KIMI_COPY_FILES:
        s = src / name
        if s.is_file():
            shutil.copy2(s, cfg / name)
    for name in KIMI_COPY_DIRS:
        s = src / name
        if s.is_dir():
            shutil.copytree(s, cfg / name, dirs_exist_ok=True)
    for name in KIMI_LINK_DIRS:
        s = src / name
        d = cfg / name
        if s.exists() and not d.exists():
            os.symlink(s, d)
    if provider_url_overrides:
        cfg_toml = cfg / "config.toml"
        if cfg_toml.is_file():
            rewritten = rewrite_kimi_config_provider_urls(
                cfg_toml.read_text(encoding="utf-8"),
                provider_url_overrides,
            )
            cfg_toml.write_text(rewritten, encoding="utf-8")
            os.chmod(cfg_toml, 0o600)
    # Deliberately omit database/, locks/, projects.json, sessions/, hooks/ to prevent lock contention
    agent_file: Path | None = None
    if readonly:
        agent_file = cfg / "agent-pool-readonly.md"
        agent_file.write_text(KIMI_READONLY_AGENT_MD, encoding="utf-8")
    return cfg, agent_file


def parse_kimi_stream_json(raw_stdout: str) -> dict[str, Any]:
    """Parse `kimi -p --output-format stream-json` JSONL into clean assistant text & stats."""
    assistant_chunks: list[str] = []
    errors: list[str] = []
    tool_calls = 0
    num_turns = 0
    input_tokens = 0
    output_tokens = 0
    cache_read_tokens = 0
    session_id: str | None = None
    parsed_any = False

    for line in raw_stdout.splitlines():
        s = line.strip()
        if not s:
            continue
        try:
            obj = json.loads(s)
        except json.JSONDecodeError:
            continue
        if not isinstance(obj, dict):
            continue
        parsed_any = True
        it, ot, ct = _extract_usage_from_json_obj(obj)
        if it > 0 or ot > 0 or ct > 0:
            input_tokens += it
            output_tokens += ot
            cache_read_tokens += ct
        role = obj.get("role")
        etype = obj.get("type")
        if role == "meta":
            if obj.get("session_id"):
                session_id = str(obj["session_id"])
            if etype and "error" in str(etype).lower():
                errors.append(str(obj.get("message") or obj.get("content") or obj))
        elif role == "error" or obj.get("error"):
            errors.append(str(obj.get("error") or obj.get("message") or obj.get("content") or obj))
        elif role == "assistant":
            num_turns += 1
            tcs = obj.get("tool_calls")
            if isinstance(tcs, list):
                tool_calls += len(tcs)
            content = obj.get("content")
            if isinstance(content, str) and content.strip():
                assistant_chunks.append(content)
            elif isinstance(content, list):
                parts = []
                for item in content:
                    if isinstance(item, dict) and item.get("type") == "text" and isinstance(item.get("text"), str):
                        parts.append(item["text"])
                    elif isinstance(item, str):
                        parts.append(item)
                joined = "".join(parts).strip()
                if joined:
                    assistant_chunks.append(joined)

    final_text = assistant_chunks[-1].strip() if assistant_chunks else ("" if parsed_any else raw_stdout.strip())
    all_text = "\n\n".join(assistant_chunks).strip() if assistant_chunks else raw_stdout.strip()
    return {
        "final_text": final_text,
        "all_text": all_text,
        "tool_calls": tool_calls,
        "num_turns": num_turns,
        "session_id": session_id,
        "errors": errors,
        "parsed_stream_json": parsed_any,
        "credits": 0.0,
        "cost_usd": 0.0,
        "input_tokens": input_tokens,
        "output_tokens": output_tokens,
        "cache_read_tokens": cache_read_tokens,
        "permission_denials": 0,
    }


def parse_qoder_stream_json(raw_stdout: str) -> dict[str, Any]:
    """Parse `qodercli -p -o stream-json` NDJSON into assistant text, tool counts & billing telemetry."""
    assistant_chunks: list[str] = []
    errors: list[str] = []
    tool_calls = 0
    num_turns = 0
    session_id: str | None = None
    result_text: str | None = None
    credits = 0.0
    cost_usd = 0.0
    input_tokens = 0
    output_tokens = 0
    cache_read_tokens = 0
    permission_denials = 0
    parsed_any = False

    for line in raw_stdout.splitlines():
        s = line.strip()
        if not s:
            continue
        try:
            obj = json.loads(s)
        except json.JSONDecodeError:
            continue
        if not isinstance(obj, dict):
            continue
        parsed_any = True
        if obj.get("session_id") and not session_id:
            session_id = str(obj["session_id"])

        etype = obj.get("type")
        if etype == "assistant":
            msg = obj.get("message")
            if isinstance(msg, dict):
                content = msg.get("content")
                if isinstance(content, list):
                    text_parts: list[str] = []
                    for block in content:
                        if not isinstance(block, dict):
                            continue
                        btype = block.get("type")
                        if btype == "tool_use":
                            tool_calls += 1
                        elif btype == "text" and isinstance(block.get("text"), str):
                            text_parts.append(block["text"])
                    joined = "".join(text_parts).strip()
                    if joined:
                        assistant_chunks.append(joined)
        elif etype == "result":
            if isinstance(obj.get("result"), str) and obj["result"].strip():
                result_text = obj["result"].strip()
            if obj.get("is_error"):
                errors.append(str(obj.get("result") or obj.get("subtype") or obj))
            if isinstance(obj.get("num_turns"), int):
                num_turns = obj["num_turns"]
            if isinstance(obj.get("total_credits"), (int, float)):
                credits = float(obj["total_credits"])
            if isinstance(obj.get("total_cost_usd"), (int, float)):
                cost_usd = float(obj["total_cost_usd"])
            usage = obj.get("usage")
            if isinstance(usage, dict):
                input_tokens = int(usage.get("input_tokens") or 0)
                output_tokens = int(usage.get("output_tokens") or 0)
                cache_read_tokens = int(usage.get("cache_read_input_tokens") or 0)
            denials = obj.get("permission_denials")
            if isinstance(denials, list):
                permission_denials = len(denials)
        elif etype == "error" or obj.get("error"):
            errors.append(str(obj.get("error") or obj.get("message") or obj))

    if result_text is not None:
        final_text = result_text
    elif assistant_chunks:
        final_text = assistant_chunks[-1].strip()
    elif parsed_any:
        final_text = ""
    else:
        final_text = raw_stdout.strip()

    all_text = "\n\n".join(assistant_chunks).strip() if assistant_chunks else final_text
    return {
        "final_text": final_text,
        "all_text": all_text,
        "tool_calls": tool_calls,
        "num_turns": num_turns,
        "session_id": session_id,
        "errors": errors,
        "parsed_stream_json": parsed_any,
        "credits": round(credits, 6),
        "cost_usd": round(cost_usd, 6),
        "input_tokens": input_tokens,
        "output_tokens": output_tokens,
        "cache_read_tokens": cache_read_tokens,
        "permission_denials": permission_denials,
    }


# ---------------------------------------------------------------------------
# Output extraction, validation & atomic persistence
# ---------------------------------------------------------------------------

def _iter_balanced_json_candidates(text: str, open_ch: str, close_ch: str) -> list[str]:
    """Scan balanced top-level JSON objects/arrays while respecting string escapes."""
    candidates: list[str] = []
    n = len(text)
    i = 0
    while i < n:
        if text[i] == open_ch:
            depth = 0
            in_str = False
            esc = False
            j = i
            while j < n:
                ch = text[j]
                if in_str:
                    if esc:
                        esc = False
                    elif ch == "\\":
                        esc = True
                    elif ch == '"':
                        in_str = False
                else:
                    if ch == '"':
                        in_str = True
                    elif ch == open_ch:
                        depth += 1
                    elif ch == close_ch:
                        depth -= 1
                        if depth == 0:
                            candidates.append(text[i : j + 1])
                            i = j
                            break
                j += 1
        i += 1
    return candidates


def extract_json_value(
    text: str,
    *,
    expect: str,
    min_items: int = 1,
    max_items: int | None = None,
    required_keys: list[str] | None = None,
) -> Any | None:
    """Extract and validate a JSON array or JSON object from assistant text."""
    if not text or not text.strip():
        return None
    req_keys = required_keys or []
    candidates: list[str] = []

    stripped = text.strip()
    candidates.append(stripped)

    fenced = list(re.finditer(r"```(?:json)?\s*([\s\S]*?)\s*```", text, flags=re.IGNORECASE))
    for m in reversed(fenced):
        candidates.append(m.group(1).strip())

    if expect == "json-array":
        candidates.extend(reversed(_iter_balanced_json_candidates(text, "[", "]")))
    elif expect == "json-object":
        candidates.extend(reversed(_iter_balanced_json_candidates(text, "{", "}")))

    for raw in candidates:
        try:
            obj = json.loads(raw)
        except Exception:
            continue
        if expect == "json-array":
            if not isinstance(obj, list):
                continue
            if len(obj) < min_items:
                continue
            if max_items is not None and len(obj) > max_items:
                continue
            if req_keys and not all(isinstance(it, dict) and all(k in it for k in req_keys) for it in obj):
                continue
            return obj
        elif expect == "json-object":
            if isinstance(obj, dict) and all(k in obj for k in req_keys):
                return obj
    return None


def validate_output_file(
    path: Path,
    *,
    output_mode: str,
    min_items: int = 1,
    max_items: int | None = None,
    min_chars: int = 1,
    required_keys: list[str] | None = None,
) -> tuple[bool, int | None]:
    """Return (is_valid, item_count_or_char_len)."""
    if not path.is_file():
        return False, None
    try:
        raw = path.read_text(encoding="utf-8")
    except OSError:
        return False, None

    if output_mode == "text":
        stripped = raw.strip()
        return (len(stripped) >= max(0, min_chars)), len(stripped)

    try:
        obj = json.loads(raw)
    except Exception:
        return False, None
    req_keys = required_keys or []
    if output_mode == "json-array":
        if not isinstance(obj, list) or len(obj) < min_items:
            return False, None
        if max_items is not None and len(obj) > max_items:
            return False, None
        if req_keys and not all(isinstance(it, dict) and all(k in it for k in req_keys) for it in obj):
            return False, None
        return True, len(obj)
    if output_mode == "json-object":
        if not isinstance(obj, dict):
            return False, None
        if req_keys and not all(k in obj for k in req_keys):
            return False, None
        return True, len(obj)
    return False, None


def atomic_write_text(path: Path, content: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.parent / f".{path.name}.{os.getpid()}.{threading.get_ident()}.tmp"
    try:
        tmp.write_text(content, encoding="utf-8")
        os.replace(tmp, path)
    finally:
        if tmp.exists():
            try:
                tmp.unlink()
            except OSError:
                pass


def append_jsonl(path: Path, record: dict[str, Any], lock: threading.Lock) -> None:
    line = json.dumps(record, ensure_ascii=False) + "\n"
    with lock:
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.open("a", encoding="utf-8") as fh:
            fh.write(line)


# ---------------------------------------------------------------------------
# Streaming subprocess runner with idle-timeout & live telemetry
# ---------------------------------------------------------------------------

def _detect_stream_abort_reason(line_text: str) -> str | None:
    """Detect non-recoverable CLI retry loops (e.g. Kimi CLI infinitely retrying HTTP 402/401/403 under KIMI_CODE_INFINITE_RETRY=1)."""
    s = line_text.strip()
    if not s or not (s.startswith("{") and s.endswith("}")):
        return None
    if '"turn.step.retrying"' not in s and '"error"' not in s:
        return None
    try:
        obj = json.loads(s)
    except json.JSONDecodeError:
        return None
    if not isinstance(obj, dict):
        return None
    if obj.get("role") == "meta" and obj.get("type") == "turn.step.retrying":
        sc = obj.get("status_code")
        emsg = str(obj.get("error_message") or "")
        fa = int(obj.get("failed_attempt") or 0)
        if sc == 402 or _is_quota_exhausted_text(emsg):
            return f"status 402 quota exhausted (CLI retrying: {emsg or 'HTTP 402'})"
        if sc in (401, 403):
            return f"status {sc} unauthorized (CLI retrying: {emsg or f'HTTP {sc}'})"
        if sc in (500, 502, 503, 504) and fa >= 4:
            return f"status {sc} persistent upstream failure (CLI attempt {fa})"
    return None


def _run_streaming_subprocess(
    cmd: list[str],
    *,
    cwd: str,
    env: dict[str, str],
    timeout_s: int,
    idle_timeout_s: int = 0,
    on_activity: Callable[[int], None] | None = None,
    stream_log_path: Path | None = None,
    abort_check: Callable[[], str | None] | None = None,
) -> tuple[int, str, str, bool, bool]:
    """Run subprocess with non-blocking streaming stdout/stderr + idle & hard timeouts + fatal retry abort.

    Returns (rc, stdout_text, stderr_text, hard_timed_out, idle_timed_out).
    Preserves all partial output emitted before a timeout or abort kill.
    """
    proc = subprocess.Popen(
        cmd,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        cwd=cwd,
        env=env,
        stdin=subprocess.DEVNULL,
        start_new_session=True,
    )
    with _CLEANUP_LOCK:
        _ACTIVE_PROCS.add(proc)

    stdout_chunks: list[bytes] = []
    stderr_chunks: list[bytes] = []
    stdout_line_buf = b""
    hard_timed_out = False
    idle_timed_out = False
    stream_fh = None

    if stream_log_path is not None:
        try:
            stream_log_path.parent.mkdir(parents=True, exist_ok=True)
            stream_fh = stream_log_path.open("wb")
        except OSError:
            stream_fh = None

    sel = selectors.DefaultSelector()
    try:
        assert proc.stdout is not None and proc.stderr is not None
        os.set_blocking(proc.stdout.fileno(), False)
        os.set_blocking(proc.stderr.fileno(), False)
        sel.register(proc.stdout, selectors.EVENT_READ, "stdout")
        sel.register(proc.stderr, selectors.EVENT_READ, "stderr")

        t_start = time.monotonic()
        last_activity = t_start
        hard_deadline = t_start + max(1, timeout_s)

        while sel.get_map():
            now = time.monotonic()
            if _SHUTDOWN_EVENT.is_set():
                _terminate_proc_group(proc, grace_s=1.0)
                break
            if abort_check is not None:
                try:
                    ext_abort = abort_check()
                except Exception:
                    ext_abort = None
                if ext_abort:
                    stderr_chunks.append(f"\n[agent-pool-abort] {ext_abort}\n".encode("utf-8", errors="replace"))
                    _terminate_proc_group(proc, grace_s=1.0)
                    break
            if now >= hard_deadline:
                hard_timed_out = True
                _terminate_proc_group(proc, grace_s=2.0)
                break
            if idle_timeout_s > 0 and (now - last_activity) >= idle_timeout_s:
                idle_timed_out = True
                _terminate_proc_group(proc, grace_s=2.0)
                break

            wait_s = min(0.25 if abort_check is not None else 0.5, max(0.05, hard_deadline - now))
            if idle_timeout_s > 0:
                wait_s = min(wait_s, max(0.05, idle_timeout_s - (now - last_activity)))

            events = sel.select(timeout=wait_s)
            stream_abort_reason: str | None = None
            for key, _mask in events:
                try:
                    chunk = os.read(key.fd, 65536)
                except BlockingIOError:
                    continue
                except OSError:
                    chunk = b""
                if not chunk:
                    try:
                        sel.unregister(key.fileobj)
                    except Exception:
                        pass
                    continue
                last_activity = time.monotonic()
                if key.data == "stdout":
                    stdout_chunks.append(chunk)
                    stdout_line_buf += chunk
                    while b"\n" in stdout_line_buf:
                        raw_ln, stdout_line_buf = stdout_line_buf.split(b"\n", 1)
                        reason = _detect_stream_abort_reason(raw_ln.decode("utf-8", errors="replace"))
                        if reason:
                            stream_abort_reason = reason
                            break
                else:
                    stderr_chunks.append(chunk)
                if stream_fh is not None:
                    try:
                        stream_fh.write(chunk)
                        stream_fh.flush()
                    except OSError:
                        pass
                if on_activity is not None:
                    try:
                        on_activity(len(chunk))
                    except Exception:
                        pass
                if stream_abort_reason:
                    break
            if stream_abort_reason:
                stderr_chunks.append(f"\n[agent-pool-abort] {stream_abort_reason}\n".encode("utf-8", errors="replace"))
                _terminate_proc_group(proc, grace_s=1.0)
                break

        # Drain any trailing bytes after exit/kill
        if proc.poll() is None:
            try:
                proc.wait(timeout=3.0)
            except subprocess.TimeoutExpired:
                _terminate_proc_group(proc, grace_s=1.0)
                try:
                    proc.wait(timeout=2.0)
                except subprocess.TimeoutExpired:
                    pass
        for stream, buf in ((proc.stdout, stdout_chunks), (proc.stderr, stderr_chunks)):
            if stream is None:
                continue
            try:
                while True:
                    rem = os.read(stream.fileno(), 65536)
                    if not rem:
                        break
                    buf.append(rem)
                    if stream_fh is not None:
                        try:
                            stream_fh.write(rem)
                        except OSError:
                            pass
            except (BlockingIOError, OSError, ValueError):
                pass
    finally:
        try:
            sel.close()
        except Exception:
            pass
        if stream_fh is not None:
            try:
                stream_fh.close()
            except OSError:
                pass
        for stream in (proc.stdout, proc.stderr):
            if stream is not None:
                try:
                    stream.close()
                except OSError:
                    pass
        with _CLEANUP_LOCK:
            _ACTIVE_PROCS.discard(proc)

    rc = proc.returncode if proc.returncode is not None else -1
    stdout_text = b"".join(stdout_chunks).decode("utf-8", errors="replace")
    stderr_text = b"".join(stderr_chunks).decode("utf-8", errors="replace")
    return rc, stdout_text, stderr_text, hard_timed_out, idle_timed_out


@dataclass
class RunResult:
    rc: int
    stdout: str
    stderr: str
    assistant_text: str
    duration_s: float
    timed_out: bool = False
    idle_timed_out: bool = False
    tool_calls: int = 0
    num_turns: int = 0
    credits: float = 0.0
    cost_usd: float = 0.0
    input_tokens: int = 0
    output_tokens: int = 0
    cache_read_tokens: int = 0
    permission_denials: int = 0
    session_id: str | None = None
    stream_errors: list[str] = field(default_factory=list)


# Default per-worker thread/parallelism caps injected into worker and verify-cmd
# subprocesses (via setdefault) to prevent OpenMP/BLAS/PyTorch/Rayon/Go thread
# storms when 20-64 workers run concurrently on high-core hosts (e.g. 128+ core servers).
# Set AGENT_POOL_NO_THREAD_CAPS=1 in the parent environment to opt out.
DEFAULT_WORKER_THREAD_CAPS: dict[str, str] = {
    "OMP_NUM_THREADS": "2",
    "MKL_NUM_THREADS": "2",
    "OPENBLAS_NUM_THREADS": "2",
    "BLIS_NUM_THREADS": "2",
    "VECLIB_MAXIMUM_THREADS": "2",
    "NUMEXPR_NUM_THREADS": "2",
    "TORCH_NUM_THREADS": "2",
    "TORCH_INTEROP_NUM_THREADS": "1",
    "RAYON_NUM_THREADS": "4",
    "CARGO_BUILD_JOBS": "4",
    "GOMAXPROCS": "4",
    "UV_CONCURRENT_DOWNLOADS": "4",
    "UV_CONCURRENT_INSTALLS": "2",
}


def _apply_worker_thread_caps(env: dict[str, str]) -> None:
    if str(env.get("AGENT_POOL_NO_THREAD_CAPS", "")).strip().lower() in ("1", "true", "yes"):
        return
    for key, val in DEFAULT_WORKER_THREAD_CAPS.items():
        env.setdefault(key, val)


def invoke_worker(
    *,
    backend: str,
    binary: str,
    model: str,
    prompt: str,
    cwd: str,
    mode: str,
    timeout_s: int,
    cfg_base: Path,
    worker_id: str,
    inner_retries: int = 2,
    kimi_infinite_retry: bool = True,
    kimi_provider_urls: dict[str, str] | None = None,
    idle_timeout_s: int = 0,
    reasoning_effort: str | None = None,
    add_dirs: list[str] | None = None,
    extra_args: list[str] | None = None,
    on_activity: Callable[[int], None] | None = None,
    stream_log_path: Path | None = None,
    abort_check: Callable[[], str | None] | None = None,
) -> RunResult:
    t0 = time.monotonic()
    cfg_dir: Path | None = None
    env = dict(os.environ)
    _apply_worker_thread_caps(env)

    try:
        if backend == "kimi":
            cfg_dir, agent_file = prepare_kimi_config_dir(
                cfg_base,
                worker_id,
                readonly=(mode == "readonly"),
                provider_url_overrides=kimi_provider_urls,
            )
            env["KIMI_CODE_HOME"] = str(cfg_dir)
            env["KIMI_CODE_INFINITE_RETRY"] = "1" if kimi_infinite_retry else "0"
            if kimi_provider_urls:
                _ensure_no_proxy_loopback(env)
            cmd = [
                binary,
                "-p",
                prompt,
                "-m",
                model,
                "--output-format",
                "stream-json",
            ]
            if agent_file is not None:
                cmd.extend(["--agent-file", str(agent_file)])
            if not any(a == "--skills-dir" or a.startswith("--skills-dir=") for a in (extra_args or [])) and str(
                env.get("AGENT_POOL_ENABLE_KIMI_SKILLS", "")
            ).strip().lower() not in ("1", "true", "yes"):
                empty_skills_dir = cfg_base / "_empty_skills"
                empty_skills_dir.mkdir(parents=True, exist_ok=True)
                cmd.extend(["--skills-dir", str(empty_skills_dir)])
            for d in add_dirs or []:
                cmd.extend(["--add-dir", str(d)])
            if extra_args:
                cmd.extend(extra_args)
        elif backend == "qoder":
            cfg_dir = prepare_qoder_config_dir(cfg_base, worker_id)
            perm = {
                "yolo": "bypass_permissions",
                "auto": "bypass_permissions",
                "edit": "accept_edits",
                "readonly": "dont_ask",
            }.get(mode, "bypass_permissions")
            cmd = [
                binary,
                "-p",
                "-o",
                "stream-json",
                "--model",
                model,
                "--permission-mode",
                perm,
                "--no-session-persistence",
                "--config-dir",
                str(cfg_dir),
                "--max-model-request-retries",
                str(inner_retries),
                "--cwd",
                cwd,
            ]
            if reasoning_effort:
                cmd.extend(["--reasoning-effort", reasoning_effort])
            for d in add_dirs or []:
                cmd.extend(["--add-dir", str(d)])
            if extra_args:
                cmd.extend(extra_args)
            cmd.append(prompt)
        else:
            raise ValueError(f"Unsupported backend: {backend}")

        rc, stdout, stderr, timed_out, idle_timed_out = _run_streaming_subprocess(
            cmd,
            cwd=cwd,
            env=env,
            timeout_s=timeout_s,
            idle_timeout_s=idle_timeout_s,
            on_activity=on_activity,
            stream_log_path=stream_log_path,
            abort_check=abort_check,
        )
        dt = round(time.monotonic() - t0, 2)
        parsed = parse_kimi_stream_json(stdout) if backend == "kimi" else parse_qoder_stream_json(stdout)
        return RunResult(
            rc=rc,
            stdout=stdout,
            stderr=stderr,
            assistant_text=parsed["final_text"],
            duration_s=dt,
            timed_out=timed_out,
            idle_timed_out=idle_timed_out,
            tool_calls=parsed["tool_calls"],
            num_turns=parsed["num_turns"],
            credits=parsed["credits"],
            cost_usd=parsed["cost_usd"],
            input_tokens=parsed["input_tokens"],
            output_tokens=parsed["output_tokens"],
            cache_read_tokens=parsed["cache_read_tokens"],
            permission_denials=parsed["permission_denials"],
            session_id=parsed["session_id"],
            stream_errors=parsed["errors"],
        )
    finally:
        if cfg_dir is not None:
            shutil.rmtree(cfg_dir, ignore_errors=True)


# ---------------------------------------------------------------------------
# Post-run verification hook, worktree isolation & anti-cheat guardrails (v2.3)
# ---------------------------------------------------------------------------

DEFAULT_VERIFY_TIMEOUT_S = 120

_ANTI_CHEAT_PATTERNS: tuple[tuple[str, re.Pattern[str]], ...] = (
    ("go_test_skip", re.compile(r"\bt\.Skip(?:f|Now)?\s*\(")),
    ("python_test_skip", re.compile(r"(?:@unittest\.skip|@pytest\.mark\.skip|pytest\.skip\s*\()")),
    ("js_test_skip", re.compile(r"\b(?:describe|it|test)\.skip\s*\(|\bx(?:it|describe)\s*\(")),
    ("rust_test_ignore", re.compile(r"#\[\s*ignore\b")),
    ("nolint_suppression", re.compile(r"//\s*nolint\b")),
    ("noqa_or_type_ignore", re.compile(r"#\s*(?:noqa\b|type:\s*ignore\b)")),
    ("eslint_disable", re.compile(r"eslint-disable(?:-next-line|-line)?\b")),
    ("ts_ignore", re.compile(r"@ts-(?:ignore|expect-error|nocheck)\b")),
)


def _normalize_rel_path(path_str: str) -> str:
    p = path_str.replace("\\", "/").strip()
    while p.startswith("./"):
        p = p[2:]
    return p.rstrip("/")


def _glob_to_regex(pattern: str) -> re.Pattern[str]:
    pat = _normalize_rel_path(pattern)
    if pattern.replace("\\", "/").strip().endswith("/"):
        pat = f"{pat}/**" if pat else "**"
    i = 0
    n = len(pat)
    out = ["^"]
    while i < n:
        ch = pat[i]
        if ch == "*":
            if i + 1 < n and pat[i + 1] == "*":
                if i + 2 < n and pat[i + 2] == "/":
                    out.append("(?:.*/)?")
                    i += 3
                else:
                    out.append(".*")
                    i += 2
            else:
                out.append("[^/]*")
                i += 1
        elif ch == "?":
            out.append("[^/]")
            i += 1
        else:
            out.append(re.escape(ch))
            i += 1
    out.append("$")
    return re.compile("".join(out))


def match_path_patterns(rel_path: str, patterns: list[str]) -> bool:
    norm = _normalize_rel_path(rel_path)
    if not norm:
        return False
    for pat in patterns:
        if not pat or not pat.strip():
            continue
        if _glob_to_regex(pat).match(norm):
            return True
    return False


def _git_repo_root(cwd: str) -> str | None:
    try:
        proc = subprocess.run(
            ["git", "-C", cwd, "rev-parse", "--show-toplevel"],
            capture_output=True,
            text=True,
            timeout=10,
        )
        if proc.returncode == 0 and proc.stdout.strip():
            root = Path(proc.stdout.strip()).resolve(strict=True)
            if ".git" in root.parts:
                return None
            return str(root) if Path(cwd).resolve(strict=True).is_relative_to(root) else None
    except Exception:
        pass
    return None


def _create_task_worktree(
    cwd: str,
    *,
    base_ref: str | None,
    worktree_root: Path,
    worker_slug: str,
) -> tuple[str, Path, str]:
    """Create a detached git worktree for a task. Returns (repo_root, wt_root_path, exec_cwd)."""
    repo_root = _git_repo_root(cwd)
    if not repo_root:
        raise ValueError(f"worktree requested but cwd is not a git repository: {cwd}")
    shared = subprocess.run(["git", "-C", repo_root, "config", "--local", "--get", "core.worktree"],
                            capture_output=True, timeout=10)
    if shared.returncode != 1:
        raise ValueError("Refusing linked checkout with shared or unreadable core.worktree")
    worktree_root = worktree_root.resolve()
    cwd_resolved = str(Path(cwd).resolve())
    rel_sub = os.path.relpath(cwd_resolved, repo_root)
    worktree_root.mkdir(parents=True, exist_ok=True)
    wt_path = worktree_root / f"wt_{worker_slug}_{os.getpid()}_{random.randint(1000, 9999)}"
    ref = (base_ref or "HEAD").strip()
    proc = subprocess.run(
        ["git", "-C", repo_root, "worktree", "add", "--detach", str(wt_path), ref],
        capture_output=True,
        text=True,
        timeout=60,
    )
    if proc.returncode != 0:
        detail = (proc.stderr or proc.stdout).strip()[-240:]
        raise RuntimeError(f"git worktree add failed for {repo_root} ({ref}): {detail}")
    if _git_repo_root(str(wt_path)) != str(wt_path) or wt_path.is_symlink():
        raise RuntimeError("Unexpected Git worktree root. Leaving checkout untouched.")
    with _CLEANUP_LOCK:
        _ACTIVE_WORKTREES.add((repo_root, str(wt_path)))
    exec_cwd = str(wt_path if rel_sub in (".", "") else (wt_path / rel_sub))
    if not Path(exec_cwd).resolve().is_relative_to(wt_path) or _git_repo_root(exec_cwd) != str(wt_path):
        _remove_task_worktree(repo_root, wt_path)
        raise ValueError("Invalid worktree subdirectory")
    return repo_root, wt_path, exec_cwd


def _remove_task_worktree(repo_root: str, wt_path: Path) -> None:
    pair = (repo_root, str(wt_path))
    with _CLEANUP_LOCK:
        if pair not in _ACTIVE_WORKTREES:
            return
        _ACTIVE_WORKTREES.remove(pair)
    if (wt_path.is_symlink() or not (wt_path / ".git").is_file()
            or _git_repo_root(str(wt_path)) != str(wt_path) or _git_repo_root(repo_root) != repo_root):
        return
    try:
        subprocess.run(["git", "-C", repo_root, "worktree", "remove", "--force", str(wt_path)],
                       capture_output=True, check=True, timeout=30)
    except (OSError, subprocess.SubprocessError) as exc:
        print(f"Worktree retained at {wt_path}: {exc}", file=sys.stderr)


def git_changed_files(cwd: str) -> list[tuple[str, str]]:
    """Return list of (porcelain_status, rel_path) relative to git repo root."""
    try:
        proc = subprocess.run(
            ["git", "-C", cwd, "status", "--porcelain", "-uall", "-z"],
            capture_output=True,
            timeout=20,
        )
    except Exception:
        return []
    if proc.returncode != 0:
        return []
    entries = proc.stdout.split(b"\x00")
    changed: list[tuple[str, str]] = []
    i = 0
    while i < len(entries):
        raw = entries[i]
        i += 1
        if not raw or len(raw) < 4:
            continue
        code = raw[:2].decode("utf-8", errors="replace")
        path_str = raw[3:].decode("utf-8", errors="replace")
        if code and ("R" in code or "C" in code) and i < len(entries):
            # In -z porcelain output, rename/copy has orig path in the next NUL record.
            orig_path = entries[i].decode("utf-8", errors="replace")
            i += 1
            if orig_path:
                changed.append((code.strip() or code, _normalize_rel_path(orig_path)))
        changed.append((code.strip() or code, _normalize_rel_path(path_str)))
    # Deduplicate preserving order
    seen: set[str] = set()
    uniq: list[tuple[str, str]] = []
    for st, p in changed:
        if p and p not in seen:
            seen.add(p)
            uniq.append((st, p))
    return uniq


def _revert_git_files(cwd: str, rel_paths: list[str], *, expected_root: Path | None = None) -> None:
    """Revert tracked files to HEAD and remove untracked files for the given repo-relative paths."""
    repo_root = _git_repo_root(cwd)
    if not repo_root or not rel_paths or expected_root is None:
        return
    if Path(repo_root) != expected_root.resolve(strict=True) or expected_root.is_symlink():
        return
    with _CLEANUP_LOCK:
        if not any(path == str(expected_root) for _, path in _ACTIVE_WORKTREES):
            return
    for rp in rel_paths:
        path = Path(rp)
        if not path.parts or path.is_absolute() or ".." in path.parts or ".git" in path.parts:
            return
        parent = expected_root / path.parent
        if parent.resolve() != expected_root.resolve() / path.parent:
            return
    status = subprocess.run(
        ["git", "-C", repo_root, "ls-files", "--others", "--exclude-standard", "-z"],
        capture_output=True, timeout=20,
    )
    if status.returncode:
        return
    others = set(status.stdout.split(b"\x00"))
    tracked: list[str] = []
    untracked: list[str] = []
    for rp in rel_paths:
        chk = subprocess.run(
            ["git", "-C", repo_root, "cat-file", "-e", f"HEAD:{rp}"],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            timeout=10,
        )
        if chk.returncode == 0:
            tracked.append(rp)
        elif os.fsencode(rp) in others:
            untracked.append(rp)
    if tracked:
        subprocess.run(
            ["git", "--literal-pathspecs", "-C", repo_root, "checkout", "HEAD", "--", *tracked],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            timeout=20,
        )
    for rp in untracked:
        fp = Path(repo_root) / rp
        try:
            if fp.is_file() or fp.is_symlink():
                fp.unlink()
        except OSError:
            pass


def export_git_patch(cwd: str, patch_path: Path) -> tuple[bool, int]:
    """Export tracked + untracked edits in git repo to patch_path without mutating git index."""
    repo_root = _git_repo_root(cwd)
    if not repo_root:
        return False, 0
    chunks: list[str] = []
    proc = subprocess.run(
        ["git", "-C", repo_root, "diff", "HEAD"],
        capture_output=True,
        text=True,
        timeout=30,
    )
    if proc.returncode == 0 and proc.stdout:
        chunks.append(proc.stdout)
    changed = git_changed_files(repo_root)
    for st, rp in changed:
        if st == "??":
            fp = Path(repo_root) / rp
            if fp.is_file():
                dproc = subprocess.run(
                    ["git", "-C", repo_root, "diff", "--no-index", "--", "/dev/null", rp],
                    capture_output=True,
                    text=True,
                    timeout=15,
                )
                if dproc.stdout:
                    chunks.append(dproc.stdout)
    combined = "".join(chunks)
    if not combined.strip():
        return False, 0
    atomic_write_text(patch_path, combined)
    return True, len(combined)


def scan_added_diff_for_anti_cheat(cwd: str, base: str = "HEAD") -> list[str]:
    """Inspect newly added lines in git diff + untracked files for test-skip / lint-suppression cheating."""
    repo_root = _git_repo_root(cwd)
    if not repo_root:
        return []
    hits: list[str] = []
    proc = subprocess.run(
        ["git", "-C", repo_root, "diff", base, "--unified=0"],
        capture_output=True,
        text=True,
        timeout=30,
    )
    if proc.returncode == 0 and proc.stdout:
        cur_file = "<unknown>"
        cur_line = 0
        for line in proc.stdout.splitlines():
            if line.startswith("+++ b/"):
                cur_file = line[6:].strip()
                continue
            if line.startswith("@@ "):
                m = re.search(r"\+(\d+)", line)
                cur_line = int(m.group(1)) if m else 0
                continue
            if line.startswith("+") and not line.startswith("+++"):
                added = line[1:]
                for rule_name, rx in _ANTI_CHEAT_PATTERNS:
                    if rx.search(added):
                        hits.append(f"{cur_file}:{cur_line} [{rule_name}] {added.strip()[:120]}")
                cur_line += 1
    for st, rp in git_changed_files(repo_root):
        if st != "??":
            continue
        fp = Path(repo_root) / rp
        if not fp.is_file() or fp.stat().st_size > 512_000:
            continue
        try:
            text = fp.read_text(encoding="utf-8", errors="ignore")
        except OSError:
            continue
        for lineno, added in enumerate(text.splitlines(), start=1):
            for rule_name, rx in _ANTI_CHEAT_PATTERNS:
                if rx.search(added):
                    hits.append(f"{rp}:{lineno} [{rule_name}] {added.strip()[:120]}")
    return hits


def check_git_guardrails(
    cwd: str,
    *,
    allowed_paths: list[str],
    forbidden_paths: list[str],
    anti_cheat: bool,
    guard_base: str = "HEAD",
) -> tuple[str | None, str, list[str], list[str]]:
    """Verify file-ownership & anti-cheat guardrails.

    Returns (violation_kind_or_None, detail, all_changed_paths, violating_paths).
    """
    changed_pairs = git_changed_files(cwd)
    changed = [rp for _st, rp in changed_pairs]
    if not changed:
        return None, "", [], []

    if allowed_paths:
        out_of_scope = [rp for rp in changed if not match_path_patterns(rp, allowed_paths)]
        if out_of_scope:
            return (
                "SCOPE_VIOLATION",
                f"Modified files outside allowed_paths ({allowed_paths}): {out_of_scope[:10]}",
                changed,
                out_of_scope,
            )

    if forbidden_paths:
        forbidden_hits = [rp for rp in changed if match_path_patterns(rp, forbidden_paths)]
        if forbidden_hits:
            return (
                "ANTI_CHEAT_VIOLATION",
                f"Modified forbidden_paths ({forbidden_paths}): {forbidden_hits[:10]}",
                changed,
                forbidden_hits,
            )

    if anti_cheat:
        cheat_hits = scan_added_diff_for_anti_cheat(cwd, guard_base)
        if cheat_hits:
            violating_files = sorted({h.split(":", 1)[0] for h in cheat_hits})
            return (
                "ANTI_CHEAT_VIOLATION",
                "Anti-cheat diff guard triggered (test skip / lint suppression added): " + "; ".join(cheat_hits[:5]),
                changed,
                violating_files,
            )

    return None, "", changed, []


def _build_retry_prompt(base_prompt: str, *, attempt: int, fail_kind: str, feedback: str) -> str:
    clipped = feedback.strip()
    if len(clipped) > 2000:
        clipped = "...(truncated)...\n" + clipped[-2000:]
    return (
        f"{base_prompt.rstrip()}\n\n"
        f"<previous_attempt_feedback attempt=\"{attempt - 1}\" failure_kind=\"{fail_kind}\">\n"
        f"Your previous attempt failed automated verification. Fix the root cause directly without weakening tests, assertions, or lint rules:\n"
        f"{clipped}\n"
        f"</previous_attempt_feedback>\n"
    )


def run_verify_cmd(
    verify_cmd: str,
    *,
    task: dict[str, Any],
    out_path: Path,
    exec_cwd: str | None = None,
    base_cwd: str | None = None,
    timeout_s: int = DEFAULT_VERIFY_TIMEOUT_S,
    verdict_path: Path | None = None,
) -> tuple[bool, str, dict[str, Any] | None]:
    run_cwd = exec_cwd or str(task["cwd"])
    env = dict(os.environ)
    _apply_worker_thread_caps(env)
    env["AGENT_POOL_TASK_ID"] = str(task["id"])
    env["AGENT_POOL_OUT"] = str(out_path)
    env["AGENT_POOL_CWD"] = run_cwd
    env["AGENT_POOL_BASE_CWD"] = base_cwd or str(task["cwd"])
    env["AGENT_POOL_WORKTREE"] = run_cwd if (exec_cwd and exec_cwd != task["cwd"]) else ""
    if verdict_path is not None:
        env["AGENT_POOL_VERIFY_REPORT"] = str(verdict_path)
    try:
        proc = subprocess.run(
            verify_cmd,
            shell=True,
            cwd=run_cwd,
            env=env,
            capture_output=True,
            text=True,
            timeout=max(1, int(timeout_s)),
        )
    except subprocess.TimeoutExpired:
        return False, f"verify_cmd timed out after {timeout_s}s", None

    verdict: dict[str, Any] | None = None
    if verdict_path is not None and verdict_path.is_file():
        try:
            loaded = json.loads(verdict_path.read_text(encoding="utf-8"))
            if isinstance(loaded, dict):
                verdict = loaded
        except Exception:
            verdict = None
    if verdict is None and proc.stdout and proc.stdout.strip().startswith("{"):
        try:
            loaded = json.loads(proc.stdout.strip())
            if isinstance(loaded, dict) and "passed" in loaded:
                verdict = loaded
        except Exception:
            verdict = None

    passed = proc.returncode == 0
    if verdict is not None and isinstance(verdict.get("passed"), bool):
        passed = passed and verdict["passed"]

    if passed:
        return True, "", verdict

    if verdict is not None:
        fb = verdict.get("actionable_feedback") or verdict.get("feedback") or verdict.get("reason")
        if isinstance(fb, str) and fb.strip():
            return False, f"verify_cmd rc={proc.returncode}: {fb.strip()[-1500:]}", verdict
    combined = "\n".join(p for p in ((proc.stderr or "").strip(), (proc.stdout or "").strip()) if p).strip()
    detail = combined[-1500:]
    return False, f"verify_cmd rc={proc.returncode}: {detail}", verdict


# ---------------------------------------------------------------------------
# Task execution engine & real-time tracker
# ---------------------------------------------------------------------------

DEFAULT_KIMI_TIMEOUT_S = 1800  # 30 minutes max per Kimi process attempt (with native infinite retry)
DEFAULT_KIMI_IDLE_TIMEOUT_S = 0  # Disable idle timeout for Kimi so infinite retries / long thinking never get killed
DEFAULT_QODER_TIMEOUT_S = 600
DEFAULT_QODER_IDLE_TIMEOUT_S = 120


def normalize_task(raw: dict[str, Any], defaults: dict[str, Any], index: int) -> dict[str, Any]:
    tid = str(raw.get("id") or f"task_{index + 1:03d}")
    backend = str(raw.get("backend") or defaults["backend"]).lower()
    model = resolve_model(backend, raw.get("model") or defaults["model"])
    prompt = raw.get("prompt")
    if not prompt and raw.get("prompt_file"):
        prompt = Path(os.path.expanduser(str(raw["prompt_file"]))).read_text(encoding="utf-8")
    if not prompt or not str(prompt).strip():
        raise ValueError(f"Task {tid!r} missing non-empty 'prompt' or 'prompt_file'")

    out = raw.get("out")
    if not out:
        out_dir = Path(defaults["out_dir"])
        ext = ".json" if (raw.get("output_mode") or defaults["output_mode"]).startswith("json") else ".md"
        out = str(out_dir / f"{tid}{ext}")

    fb_backend = raw.get("fallback_backend") or defaults.get("fallback_backend")
    fb_model = raw.get("fallback_model") or defaults.get("fallback_model")
    if fb_backend:
        fb_backend = str(fb_backend).lower()
        fb_model = resolve_model(fb_backend, fb_model)
    elif fb_model:
        fb_backend = backend
        fb_model = resolve_model(backend, fb_model)

    default_timeout = defaults.get("timeout")
    if default_timeout is None:
        default_timeout = DEFAULT_KIMI_TIMEOUT_S if backend == "kimi" else DEFAULT_QODER_TIMEOUT_S
    default_idle = defaults.get("idle_timeout")
    if default_idle is None:
        default_idle = DEFAULT_KIMI_IDLE_TIMEOUT_S if backend == "kimi" else DEFAULT_QODER_IDLE_TIMEOUT_S

    wt_raw = raw.get("worktree", defaults.get("worktree", "none"))
    if wt_raw is True:
        wt_mode = "auto"
    elif not wt_raw:
        wt_mode = "none"
    else:
        wt_mode = str(wt_raw).strip().lower()
    if wt_mode not in ("none", "auto", "keep"):
        raise ValueError(f"Task {tid!r} invalid worktree mode {wt_raw!r}; expected none|auto|keep")

    wt_dir_raw = raw.get("worktree_dir") or defaults.get("worktree_dir")
    patch_dir_raw = raw.get("patch_dir") or defaults.get("patch_dir")
    allowed_raw = raw.get("allowed_paths") if raw.get("allowed_paths") is not None else (defaults.get("allowed_paths") or [])
    forbidden_raw = raw.get("forbidden_paths") if raw.get("forbidden_paths") is not None else (defaults.get("forbidden_paths") or [])
    target_paths_raw = raw.get("target_paths") if raw.get("target_paths") is not None else (defaults.get("target_paths") or [])
    if isinstance(allowed_raw, str):
        allowed_raw = [p.strip() for p in allowed_raw.split(",") if p.strip()]
    if isinstance(forbidden_raw, str):
        forbidden_raw = [p.strip() for p in forbidden_raw.split(",") if p.strip()]
    if isinstance(target_paths_raw, str):
        target_paths_raw = [p.strip() for p in target_paths_raw.split(",") if p.strip()]

    max_items_raw = raw.get("max_items", defaults.get("max_items"))
    verify_timeout_raw = raw.get("verify_timeout", defaults.get("verify_timeout", DEFAULT_VERIFY_TIMEOUT_S))
    feedback_raw = raw.get("feedback_on_retry", defaults.get("feedback_on_retry", True))
    anti_cheat_raw = raw.get("anti_cheat", defaults.get("anti_cheat", False))
    memory_max_raw = raw.get("memory_max_items", defaults.get("memory_max_items", 6))
    pool_raw = raw.get("model_pool") if raw.get("model_pool") is not None else defaults.get("model_pool")
    model_pool = parse_model_pool(pool_raw, backend)

    return {
        "id": tid,
        "backend": backend,
        "model": model,
        "model_pool": [[b, m] for b, m in model_pool],
        "fallback_backend": fb_backend,
        "fallback_model": fb_model,
        "mode": str(raw.get("mode") or defaults["mode"]).lower(),
        "cwd": os.path.expanduser(str(raw.get("cwd") or defaults["cwd"])),
        "repo": raw.get("repo") or defaults.get("repo"),
        "prompt": str(prompt),
        "out": os.path.expanduser(str(out)),
        "output_mode": str(raw.get("output_mode") or defaults["output_mode"]).lower(),
        "min_items": int(raw.get("min_items", defaults["min_items"])),
        "max_items": int(max_items_raw) if max_items_raw is not None else None,
        "min_chars": int(raw.get("min_chars", defaults["min_chars"])),
        "required_keys": list(raw.get("required_keys") or defaults["required_keys"]),
        "retries": int(raw.get("retries", defaults["retries"])),
        "timeout": int(raw.get("timeout") if raw.get("timeout") is not None else default_timeout),
        "idle_timeout": int(raw.get("idle_timeout") if raw.get("idle_timeout") is not None else default_idle),
        "reasoning_effort": raw.get("reasoning_effort") or defaults.get("reasoning_effort"),
        "add_dirs": [os.path.expanduser(str(d)) for d in (raw.get("add_dirs") or defaults.get("add_dirs") or [])],
        "verify_cmd": raw.get("verify_cmd") or defaults.get("verify_cmd"),
        "verify_timeout": int(verify_timeout_raw if verify_timeout_raw is not None else DEFAULT_VERIFY_TIMEOUT_S),
        "feedback_on_retry": bool(feedback_raw),
        "worktree": wt_mode,
        "worktree_base": raw.get("worktree_base") or defaults.get("worktree_base"),
        **({"seed_patch": raw["seed_patch"]} if "seed_patch" in raw else {}),
        "worktree_dir": os.path.expanduser(str(wt_dir_raw)) if wt_dir_raw else None,
        "patch_dir": os.path.expanduser(str(patch_dir_raw)) if patch_dir_raw else None,
        "allowed_paths": [str(p).strip() for p in allowed_raw if str(p).strip()],
        "forbidden_paths": [str(p).strip() for p in forbidden_raw if str(p).strip()],
        "target_paths": [str(p).strip() for p in target_paths_raw if str(p).strip()],
        "anti_cheat": bool(anti_cheat_raw),
        "memory_max_items": int(memory_max_raw if memory_max_raw is not None else 6),
    }


class LivePoolTracker:
    """Thread-safe tracker for in-flight workers, incremental report writes, and NDJSON events."""

    def __init__(
        self,
        *,
        total: int,
        report_path: Path,
        log_dir: Path,
        tasks: list[dict[str, Any]],
        concurrency_requested: int,
        kimi_infinite_retry: bool,
        gate_mgr: BucketGateManager,
        retry_proxy: LocalRetryProxy | None = None,
        retry_proxies: dict[str, LocalRetryProxy] | None = None,
    ) -> None:
        self.total = total
        self.report_path = report_path
        self.events_path = log_dir / "events.jsonl"
        self.log_dir = log_dir
        self.tasks = tasks
        self.concurrency_requested = concurrency_requested
        self.kimi_infinite_retry = kimi_infinite_retry
        self.gate_mgr = gate_mgr
        self.retry_proxy = retry_proxy
        self.retry_proxies: dict[str, LocalRetryProxy] = dict(retry_proxies or {})
        if retry_proxy is not None and PRIMARY_PROXY_PROVIDER not in self.retry_proxies:
            self.retry_proxies[PRIMARY_PROXY_PROVIDER] = retry_proxy
        self.t0 = time.monotonic()
        self.started_at_wall = round(time.time(), 2)
        self.pid = os.getpid()
        self._lock = threading.Lock()
        self._event_lock = threading.Lock()
        self._in_flight: dict[str, dict[str, Any]] = {}
        self._results: list[dict[str, Any]] = []
        self._aborted_reason: str | None = None

    def set_aborted_reason(self, reason: str) -> None:
        with self._lock:
            if not self._aborted_reason:
                self._aborted_reason = reason

    def check_circuit_breaker(
        self,
        *,
        max_credits: float | None = None,
        max_fail_rate: float | None = None,
        min_samples: int = 10,
    ) -> str | None:
        with self._lock:
            results = list(self._results)
        if max_credits is not None and max_credits > 0:
            total_credits = sum(float(r.get("credits") or 0.0) for r in results)
            if total_credits >= max_credits:
                return f"max_credits exceeded ({total_credits:.4f} >= {max_credits:.4f})"
        if max_fail_rate is not None and 0.0 < max_fail_rate <= 1.0:
            executed = [r for r in results if not r.get("skipped") and r.get("error_kind") != "BUDGET_ABORTED"]
            if len(executed) >= max(1, min_samples):
                fails = sum(1 for r in executed if not r.get("ok"))
                rate = fails / len(executed)
                if rate >= max_fail_rate:
                    return f"max_fail_rate exceeded ({fails}/{len(executed)} = {rate:.1%} >= {max_fail_rate:.1%})"
        return None

    def mark_start(self, tid: str, *, backend: str, model: str, attempt: int) -> None:
        now_m = time.monotonic()
        now_w = round(time.time(), 2)
        with self._lock:
            self._in_flight[tid] = {
                "id": tid,
                "backend": backend,
                "model": model,
                "attempt": attempt,
                "started_at": now_w,
                "started_mono": now_m,
                "last_activity_mono": now_m,
                "bytes_seen": 0,
            }
        append_jsonl(
            self.events_path,
            {"ts": now_w, "event": "attempt_start", "id": tid, "backend": backend, "model": model, "attempt": attempt},
            self._event_lock,
        )

    def mark_activity(self, tid: str, nbytes: int) -> None:
        with self._lock:
            item = self._in_flight.get(tid)
            if item is not None:
                item["last_activity_mono"] = time.monotonic()
                item["bytes_seen"] = int(item["bytes_seen"]) + nbytes

    def mark_attempt_end(self, tid: str, *, attempt: int, ok: bool, kind: str, sec: float) -> None:
        with self._lock:
            self._in_flight.pop(tid, None)
        append_jsonl(
            self.events_path,
            {"ts": round(time.time(), 2), "event": "attempt_end", "id": tid, "attempt": attempt, "ok": ok, "kind": kind, "sec": sec},
            self._event_lock,
        )

    def record_result(self, result: dict[str, Any], *, flush_report: bool = True) -> None:
        with self._lock:
            self._in_flight.pop(result["id"], None)
            self._results.append(result)
        append_jsonl(
            self.events_path,
            {
                "ts": round(time.time(), 2),
                "event": "task_done",
                "id": result["id"],
                "ok": result["ok"],
                "skipped": bool(result.get("skipped")),
                "attempts": result.get("attempts", 0),
                "sec": result.get("sec", 0.0),
                "error_kind": result.get("error_kind"),
            },
            self._event_lock,
        )
        if flush_report:
            self.flush_report(status="running")

    def build_summary(self, *, status: str) -> dict[str, Any]:
        now_m = time.monotonic()
        with self._lock:
            results = list(self._results)
            in_flight_raw = list(self._in_flight.values())

        wall = round(now_m - self.t0, 2)
        ok_n = sum(1 for r in results if r["ok"])
        skip_n = sum(1 for r in results if r.get("skipped"))
        fail_n = len(results) - ok_n
        done_n = len(results)
        pending_n = max(0, self.total - done_n - len(in_flight_raw))

        err_breakdown: dict[str, int] = {}
        for r in results:
            if not r["ok"]:
                k = r.get("error_kind", "UNKNOWN")
                err_breakdown[k] = err_breakdown.get(k, 0) + 1

        ran_secs = sorted(float(r["sec"]) for r in results if r["ok"] and not r.get("skipped") and r.get("sec", 0) > 0)
        p50 = round(ran_secs[len(ran_secs) // 2], 2) if ran_secs else 0.0
        p95 = round(ran_secs[min(len(ran_secs) - 1, int(len(ran_secs) * 0.95))], 2) if ran_secs else 0.0

        total_credits = round(sum(float(r.get("credits") or 0.0) for r in results), 4)
        total_cost_usd = round(sum(float(r.get("cost_usd") or 0.0) for r in results), 4)
        total_tool_calls = sum(int(r.get("tool_calls") or 0) for r in results)
        total_input_tokens = sum(int(r.get("input_tokens") or 0) for r in results)
        total_output_tokens = sum(int(r.get("output_tokens") or 0) for r in results)
        total_cache_read_tokens = sum(int(r.get("cache_read_tokens") or 0) for r in results)
        retry_waste_s = round(
            sum(
                float(h.get("sec") or 0.0)
                for r in results
                for h in (r.get("history") or [])
            ),
            2,
        )

        # ETA estimate from completed non-skipped throughput
        non_skip_done = done_n - skip_n
        remaining = max(0, self.total - done_n)
        eta_s: float | None = None
        if status == "running" and non_skip_done > 0 and wall > 1.0:
            rate_per_s = non_skip_done / wall
            eta_s = round(remaining / rate_per_s, 1) if rate_per_s > 0 else None

        in_flight = sorted(
            [
                {
                    "id": it["id"],
                    "backend": it["backend"],
                    "model": it["model"],
                    "attempt": it["attempt"],
                    "elapsed_s": round(now_m - it["started_mono"], 1),
                    "idle_s": round(now_m - it["last_activity_mono"], 1),
                    "bytes_seen": it["bytes_seen"],
                }
                for it in in_flight_raw
            ],
            key=lambda x: -x["elapsed_s"],
        )

        by_bucket: dict[str, dict[str, Any]] = {}
        for r in results:
            bk = f"{r['backend']}/{r['model']}"
            st = by_bucket.setdefault(
                bk,
                {"ok": 0, "fail": 0, "skipped": 0, "credits": 0.0, "tool_calls": 0, "input_tokens": 0, "output_tokens": 0, "cache_read_tokens": 0},
            )
            if r["ok"]:
                st["ok"] += 1
            else:
                st["fail"] += 1
            if r.get("skipped"):
                st["skipped"] += 1
            st["credits"] = round(st["credits"] + float(r.get("credits") or 0.0), 4)
            st["tool_calls"] += int(r.get("tool_calls") or 0)
            st["input_tokens"] += int(r.get("input_tokens") or 0)
            st["output_tokens"] += int(r.get("output_tokens") or 0)
            st["cache_read_tokens"] += int(r.get("cache_read_tokens") or 0)

        return {
            "version": VERSION,
            "pid": self.pid,
            "status": status,
            "aborted_reason": self._aborted_reason,
            "started_at": self.started_at_wall,
            "updated_at": round(time.time(), 2),
            "total": self.total,
            "done": done_n,
            "ok": ok_n,
            "skipped": skip_n,
            "fail": fail_n,
            "in_flight_count": len(in_flight),
            "pending": pending_n,
            "concurrency_requested": self.concurrency_requested,
            "concurrency_final": self.gate_mgr.total_current_limit(),
            "bucket_limits": self.gate_mgr.limits_snapshot(),
            "bucket_states": self.gate_mgr.states_snapshot(),
            "kimi_infinite_retry": self.kimi_infinite_retry,
            "retry_proxy": self.retry_proxy.stats_snapshot() if self.retry_proxy is not None else {"enabled": False},
            "retry_proxies": {pname: p.stats_snapshot() for pname, p in self.retry_proxies.items()},
            "adaptive_events": self.gate_mgr.all_events(),
            "wall_s": wall,
            "eta_s": eta_s,
            "telemetry": {
                "latency_p50_s": p50,
                "latency_p95_s": p95,
                "retry_waste_s": retry_waste_s,
                "total_credits": total_credits,
                "total_cost_usd": total_cost_usd,
                "total_tool_calls": total_tool_calls,
                "total_input_tokens": total_input_tokens,
                "total_output_tokens": total_output_tokens,
                "total_cache_read_tokens": total_cache_read_tokens,
                "by_bucket": by_bucket,
            },
            "error_breakdown": err_breakdown,
            "log_dir": str(self.log_dir),
            "in_flight": in_flight,
            "results": sorted(results, key=lambda x: x["id"]),
            "tasks_snapshot": self.tasks,
        }

    def flush_report(self, *, status: str) -> dict[str, Any]:
        summary = self.build_summary(status=status)
        atomic_write_text(self.report_path, json.dumps(summary, ensure_ascii=False, indent=2) + "\n")
        return summary


def execute_task(
    task: dict[str, Any],
    *,
    binaries: dict[str, str],
    cfg_base: Path,
    log_dir: Path,
    gate: AdaptiveConcurrencyGate | BucketGateManager,
    stagger_idx: int,
    stagger_s: float,
    backoff_base_s: float,
    backoff_max_s: float,
    inner_retries: int,
    force: bool,
    kimi_infinite_retry: bool = True,
    kimi_provider_urls: dict[str, str] | None = None,
    kimi_model_providers: dict[str, str] | None = None,
    retry_proxies: dict[str, LocalRetryProxy] | None = None,
    proxy_no_backoff: bool = True,
    no_backoff_providers: set[str] | None = None,
    initial_wave_size: int | None = None,
    pool_t0: float | None = None,
    tracker: LivePoolTracker | None = None,
    circuit_breaker_event: threading.Event | None = None,
    circuit_breaker_reason: Callable[[], str | None] | None = None,
    memory_records: list[dict[str, Any]] | None = None,
    preacquired_bucket: tuple[str, str] | None = None,
    pool_failover_active: bool = False,
    has_other_healthy_bucket: Callable[[str, str], bool] | None = None,
    worker_fn: Any = invoke_worker,
) -> dict[str, Any]:
    def _release_unconsumed_preacquired() -> None:
        nonlocal preacquired_bucket
        if preacquired_bucket is not None:
            pb, pm = preacquired_bucket
            preacquired_bucket = None
            g = gate.get(pb, pm) if isinstance(gate, BucketGateManager) else gate
            g.release()

    tid = task["id"]
    out_path = Path(task["out"])
    output_mode = task["output_mode"]
    min_items = task["min_items"]
    max_items = task.get("max_items")
    min_chars = task["min_chars"]
    req_keys = task["required_keys"]
    idle_timeout_s = int(task.get("idle_timeout") or 0)
    verify_cmd = task.get("verify_cmd")
    verify_timeout_s = int(task.get("verify_timeout") or DEFAULT_VERIFY_TIMEOUT_S)
    feedback_on_retry = bool(task.get("feedback_on_retry", True))
    wt_mode = str(task.get("worktree") or "none").lower()
    allowed_paths = list(task.get("allowed_paths") or [])
    forbidden_paths = list(task.get("forbidden_paths") or [])
    anti_cheat = bool(task.get("anti_cheat", False))
    patch_dir_str = task.get("patch_dir")

    if circuit_breaker_event is not None and circuit_breaker_event.is_set():
        _release_unconsumed_preacquired()
        reason = circuit_breaker_reason() if circuit_breaker_reason else "circuit breaker tripped"
        return {
            "id": tid,
            "backend": task["backend"],
            "model": task["model"],
            "ok": False,
            "skipped": False,
            "attempts": 0,
            "sec": 0.0,
            "out": str(out_path),
            "error_kind": "BUDGET_ABORTED",
            "error": f"Skipped by circuit breaker: {reason}",
        }

    key = checkpoints.identity(task, memory_records)
    if not force:
        cached = checkpoints.lookup(task, key, validate_output_file)
        if cached:
            _release_unconsumed_preacquired()
            return cached

    if not os.path.isdir(task["cwd"]):
        _release_unconsumed_preacquired()
        return {
            "id": tid,
            "backend": task["backend"],
            "model": task["model"],
            "ok": False,
            "skipped": False,
            "attempts": 0,
            "sec": 0.0,
            "out": str(out_path),
            "error_kind": "INVALID_CWD",
            "error": f"Working directory does not exist: {task['cwd']}",
        }

    # Fix: ONLY stagger the initial cold-start wave; queued tasks dequeued later start immediately!
    if stagger_s > 0:
        wave_cap = initial_wave_size if initial_wave_size is not None else 10**9
        if stagger_idx < wave_cap:
            target_delay = min(stagger_idx * stagger_s, 30.0)
            if pool_t0 is not None:
                elapsed = time.monotonic() - pool_t0
                delay = max(0.0, target_delay - elapsed)
            else:
                delay = target_delay
            if delay > 0 and _SHUTDOWN_EVENT.wait(timeout=delay):
                _release_unconsumed_preacquired()
                return {
                    "id": tid,
                    "backend": task["backend"],
                    "model": task["model"],
                    "ok": False,
                    "skipped": False,
                    "attempts": 0,
                    "sec": 0.0,
                    "out": str(out_path),
                    "error_kind": "SHUTDOWN",
                    "error": "Interrupted before launch",
                }

    t0 = time.monotonic()
    max_attempts = max(1, task["retries"] + 1)
    attempt_history: list[dict[str, Any]] = []
    last_kind = "PROCESS_CRASH"
    last_err = ""
    safe_tid = re.sub(r"[^A-Za-z0-9_.-]+", "_", tid)
    total_credits = 0.0
    total_cost_usd = 0.0
    total_tool_calls = 0
    total_in_tok = 0
    total_out_tok = 0
    total_cache_read_tok = 0

    exec_cwd = task["cwd"]
    wt_repo_root: str | None = None
    wt_root_path: Path | None = None
    guard_base = "HEAD"
    if wt_mode in ("auto", "keep"):
        try:
            wt_base_dir = (
                Path(task["worktree_dir"])
                if task.get("worktree_dir")
                else (log_dir / "worktrees")
            )
            wt_repo_root, wt_root_path, exec_cwd = _create_task_worktree(
                task["cwd"],
                base_ref=task.get("worktree_base"),
                worktree_root=wt_base_dir,
                worker_slug=safe_tid,
            )
            if "seed_patch" in task:
                guard_base = pipeline.autofix.apply_seed(wt_root_path, task["seed_patch"], allowed_paths)
        except Exception as exc:
            if wt_root_path is not None and wt_repo_root:
                _remove_task_worktree(wt_repo_root, wt_root_path)
            _release_unconsumed_preacquired()
            return {
                "id": tid,
                "backend": task["backend"],
                "model": task["model"],
                "ok": False,
                "skipped": False,
                "attempts": 0,
                "sec": round(time.monotonic() - t0, 2),
                "out": str(out_path),
                "error_kind": "BAD_CONFIG",
                "error": f"Worktree setup failed: {exc}",
            }

    last_feedback_kind: str | None = None
    last_feedback_text = ""

    memory_block = ""
    memory_injected_count = 0
    if memory_records:
        mem_limit = int(task.get("memory_max_items") or 6)
        if mem_limit > 0:
            task_repo = str(task.get("repo") or _infer_repo_name(task["cwd"]) or "")
            hint_paths = list(task.get("target_paths") or []) + list(allowed_paths)
            matched_mem = query_memory(
                memory_records,
                repo=task_repo or None,
                paths=hint_paths or None,
                prompt_text=task["prompt"],
                limit=mem_limit,
            )
            if matched_mem:
                memory_block = render_memory_prompt_block(matched_mem)
                memory_injected_count = len(matched_mem)

    base_prompt_with_memory = (
        f"{task['prompt'].rstrip()}\n\n{memory_block}\n"
        if memory_block
        else task["prompt"]
    )

    try:
        for attempt in range(1, max_attempts + 1):
            if circuit_breaker_event is not None and circuit_breaker_event.is_set():
                reason = circuit_breaker_reason() if circuit_breaker_reason else "circuit breaker tripped"
                last_kind = "BUDGET_ABORTED"
                last_err = f"Aborted by circuit breaker before attempt {attempt}: {reason}"
                break

            # Optional automatic failover on the final retry attempt
            cur_backend = task["backend"]
            cur_model = task["model"]
            if (
                attempt == max_attempts
                and max_attempts > 1
                and task.get("fallback_backend")
                and task.get("fallback_model")
                and task["fallback_backend"] in binaries
            ):
                cur_backend = task["fallback_backend"]
                cur_model = task["fallback_model"]

            active_gate = gate.get(cur_backend, cur_model) if isinstance(gate, BucketGateManager) else gate
            if preacquired_bucket is not None and attempt == 1 and preacquired_bucket == (cur_backend, cur_model):
                preacquired_bucket = None
            else:
                _release_unconsumed_preacquired()
                if not active_gate.acquire():
                    last_kind = "POOL_EXHAUSTED" if getattr(active_gate, "disabled", False) else "SHUTDOWN"
                    last_err = (
                        f"Bucket {active_gate.name} disabled ({active_gate.disabled_reason})"
                        if getattr(active_gate, "disabled", False)
                        else "Interrupted while waiting for concurrency slot"
                    )
                    break

            if tracker is not None:
                tracker.mark_start(tid, backend=cur_backend, model=cur_model, attempt=attempt)

            cur_provider = resolve_kimi_provider(cur_backend, cur_model, kimi_model_providers)
            prov_slug = re.sub(r"[^A-Za-z0-9_.-]+", "_", cur_provider or cur_backend)
            worker_id = f"{safe_tid}_a{attempt}_{prov_slug}_{time.monotonic_ns() % 1_000_000_000}"
            attempt_prompt = base_prompt_with_memory
            if attempt > 1 and feedback_on_retry and last_feedback_kind and last_feedback_text:
                attempt_prompt = _build_retry_prompt(
                    base_prompt_with_memory,
                    attempt=attempt,
                    fail_kind=last_feedback_kind,
                    feedback=last_feedback_text,
                )

            old_output = checkpoints.stamp(out_path)
            stream_log_path = log_dir / f"{safe_tid}.a{attempt}.stream.log"
            on_act = (lambda n: tracker.mark_activity(tid, n)) if tracker is not None else None
            try:
                call_kwargs: dict[str, Any] = {
                    "backend": cur_backend,
                    "binary": binaries[cur_backend],
                    "model": cur_model,
                    "prompt": attempt_prompt,
                    "cwd": exec_cwd,
                    "mode": task["mode"],
                    "timeout_s": task["timeout"],
                    "cfg_base": cfg_base,
                    "worker_id": worker_id,
                    "inner_retries": inner_retries,
                    "kimi_infinite_retry": kimi_infinite_retry,
                    "reasoning_effort": task.get("reasoning_effort"),
                    "add_dirs": task.get("add_dirs"),
                }
                # Pass new streaming & proxy kwargs only when using real invoke_worker
                if worker_fn is invoke_worker:
                    call_kwargs["idle_timeout_s"] = idle_timeout_s
                    call_kwargs["on_activity"] = on_act
                    call_kwargs["stream_log_path"] = stream_log_path
                    if cur_backend == "kimi" and retry_proxies:
                        call_kwargs["kimi_provider_urls"] = {
                            pname: p_inst.worker_base_url(worker_id)
                            for pname, p_inst in retry_proxies.items()
                        }
                    elif kimi_provider_urls:
                        call_kwargs["kimi_provider_urls"] = kimi_provider_urls

                    def _check_worker_abort(
                        wid: str = worker_id,
                        ag: AdaptiveConcurrencyGate = active_gate,
                        rp_map: dict[str, LocalRetryProxy] | None = retry_proxies,
                        cprov: str | None = cur_provider,
                        pf_active: bool = pool_failover_active,
                    ) -> str | None:
                        if rp_map and cprov and cprov in rp_map:
                            fat = rp_map[cprov].get_worker_fatal(wid)
                            if fat is not None:
                                return f"{fat[0]}: {fat[1]}"
                        if pf_active and getattr(ag, "disabled", False):
                            return f"bucket disabled ({ag.disabled_reason})"
                        return None

                    call_kwargs["abort_check"] = _check_worker_abort
                res: RunResult = worker_fn(**call_kwargs)
            finally:
                active_gate.release()
                if retry_proxies and cur_provider and cur_provider in retry_proxies:
                    retry_proxies[cur_provider].pop_worker_fatal(worker_id)

            # Attribute proxy-sniffed token usage for Kimi workers when stream-json lacks usage fields
            attempt_in_tok = int(getattr(res, "input_tokens", 0) or 0)
            attempt_out_tok = int(getattr(res, "output_tokens", 0) or 0)
            attempt_cache_tok = int(getattr(res, "cache_read_tokens", 0) or 0)
            if cur_backend == "kimi" and retry_proxies and cur_provider and cur_provider in retry_proxies:
                wu = retry_proxies[cur_provider].pop_worker_usage(worker_id)
                p_in = wu.get("input_tokens", 0)
                p_out = wu.get("output_tokens", 0)
                p_cache = wu.get("cache_read_tokens", 0)
                if attempt_in_tok == 0 and p_in > 0:
                    attempt_in_tok = p_in
                if attempt_out_tok == 0 and p_out > 0:
                    attempt_out_tok = p_out
                if attempt_cache_tok == 0 and p_cache > 0:
                    attempt_cache_tok = p_cache

            total_credits += float(getattr(res, "credits", 0.0) or 0.0)
            total_cost_usd += float(getattr(res, "cost_usd", 0.0) or 0.0)
            total_tool_calls += int(getattr(res, "tool_calls", 0) or 0)
            total_in_tok += attempt_in_tok
            total_out_tok += attempt_out_tok
            total_cache_read_tok += attempt_cache_tok

            # Persist full per-attempt structured log for debugging
            log_path = log_dir / f"{safe_tid}.a{attempt}.log"
            log_text = (
                f"BACKEND={cur_backend} MODEL={cur_model} MODE={task['mode']} CWD={exec_cwd}\n"
                f"RC={res.rc} TIMED_OUT={res.timed_out} IDLE_TIMED_OUT={getattr(res, 'idle_timed_out', False)} "
                f"DURATION={res.duration_s}s TOOL_CALLS={res.tool_calls} TURNS={getattr(res, 'num_turns', 0)} "
                f"CREDITS={getattr(res, 'credits', 0.0)} COST_USD={getattr(res, 'cost_usd', 0.0)} "
                f"IN_TOK={attempt_in_tok} OUT_TOK={attempt_out_tok} CACHE_TOK={attempt_cache_tok}\n"
                f"--- ASSISTANT_TEXT ---\n{res.assistant_text}\n"
                f"--- STDERR ---\n{res.stderr}\n"
                f"--- RAW_STDOUT ---\n{res.stdout}\n"
            )
            atomic_write_text(log_path, log_text)
            if stream_log_path.exists():
                try:
                    stream_log_path.unlink()
                except OSError:
                    pass

            # Validate or extract output
            valid_now, count_now = validate_output_file(
                out_path,
                output_mode=output_mode,
                min_items=min_items,
                max_items=max_items,
                min_chars=min_chars,
                required_keys=req_keys,
            )
            valid_now = valid_now and old_output != checkpoints.stamp(out_path)
            if not valid_now and not res.timed_out and not getattr(res, "idle_timed_out", False) and res.rc == 0 and res.assistant_text:
                if output_mode == "text":
                    if len(res.assistant_text.strip()) >= max(0, min_chars):
                        atomic_write_text(out_path, res.assistant_text.strip() + "\n")
                elif output_mode in ("json-array", "json-object"):
                    extracted = extract_json_value(
                        res.assistant_text,
                        expect=output_mode,
                        min_items=min_items,
                        max_items=max_items,
                        required_keys=req_keys,
                    )
                    if extracted is not None:
                        atomic_write_text(out_path, json.dumps(extracted, ensure_ascii=False, indent=2) + "\n")
                valid_now, count_now = validate_output_file(
                    out_path,
                    output_mode=output_mode,
                    min_items=min_items,
                    max_items=max_items,
                    min_chars=min_chars,
                    required_keys=req_keys,
                )

            valid_now = (valid_now and res.rc == 0 and not res.timed_out and not res.idle_timed_out
                         and old_output != checkpoints.stamp(out_path) and not out_path.is_symlink())
            if wt_root_path and _git_repo_root(exec_cwd) != str(wt_root_path):
                raise RuntimeError("Worker checkout changed, refusing verification or rollback")
            scope_violation = False
            anti_cheat_violation = False
            guard_err = ""
            changed_files: list[str] = []
            if valid_now and (allowed_paths or forbidden_paths or anti_cheat or wt_mode != "none" or patch_dir_str):
                v_kind, guard_err, changed_files, violating_files = check_git_guardrails(
                    exec_cwd,
                    allowed_paths=allowed_paths,
                    forbidden_paths=forbidden_paths,
                    anti_cheat=anti_cheat, guard_base=guard_base,
                )
                if v_kind == "SCOPE_VIOLATION":
                    valid_now = False
                    scope_violation = True
                    if wt_mode != "none" and violating_files and attempt < max_attempts:
                        _revert_git_files(exec_cwd, violating_files, expected_root=wt_root_path)
                    try:
                        out_path.unlink()
                    except OSError:
                        pass
                elif v_kind == "ANTI_CHEAT_VIOLATION":
                    valid_now = False
                    anti_cheat_violation = True
                    if wt_mode != "none" and violating_files and attempt < max_attempts:
                        _revert_git_files(exec_cwd, violating_files, expected_root=wt_root_path)
                    try:
                        out_path.unlink()
                    except OSError:
                        pass

            verify_failed = False
            verify_err = ""
            verify_verdict: dict[str, Any] | None = None
            if valid_now and verify_cmd:
                verdict_path = log_dir / f"{safe_tid}.a{attempt}.verify.json"
                verdict_path.unlink(missing_ok=True)
                v_ok, verify_err, verify_verdict = run_verify_cmd(
                    verify_cmd,
                    task=task,
                    out_path=out_path,
                    exec_cwd=exec_cwd,
                    base_cwd=task["cwd"],
                    timeout_s=verify_timeout_s,
                    verdict_path=verdict_path,
                )
                if not v_ok:
                    valid_now = False
                    verify_failed = True
                    # Remove invalid output artifact so next attempt must regenerate it cleanly
                    try:
                        out_path.unlink()
                    except OSError:
                        pass

            if valid_now and verify_cmd and wt_root_path:
                if _git_repo_root(exec_cwd) != str(wt_root_path):
                    raise RuntimeError("Verification changed checkout root")
                kind, guard_err, changed_files, _ = check_git_guardrails(
                    exec_cwd, allowed_paths=allowed_paths, forbidden_paths=forbidden_paths,
                    anti_cheat=anti_cheat, guard_base=guard_base,
                )
                if kind:
                    valid_now = False
                    scope_violation = kind == "SCOPE_VIOLATION"
                    anti_cheat_violation = kind == "ANTI_CHEAT_VIOLATION"

            if valid_now:
                patch_saved: str | None = None
                if patch_dir_str and (changed_files or wt_mode != "none"):
                    p_path = Path(patch_dir_str) / f"{safe_tid}.patch"
                    wrote_patch, _plen = export_git_patch(exec_cwd, p_path)
                    if wrote_patch:
                        patch_saved = str(p_path)
                active_gate.record_bucket_health(True)
                if tracker is not None:
                    tracker.mark_attempt_end(tid, attempt=attempt, ok=True, kind="OK", sec=res.duration_s)
                ok_result: dict[str, Any] = {
                    "id": tid,
                    "backend": cur_backend,
                    "model": cur_model,
                    "ok": True,
                    "skipped": False,
                    "attempts": attempt,
                    "sec": round(time.monotonic() - t0, 2),
                    "out": str(out_path),
                    "size": count_now,
                    "tool_calls": total_tool_calls,
                    "num_turns": getattr(res, "num_turns", 0),
                    "credits": round(total_credits, 6),
                    "cost_usd": round(total_cost_usd, 6),
                    "input_tokens": total_in_tok,
                    "output_tokens": total_out_tok,
                    "cache_read_tokens": total_cache_read_tok,
                    "log": str(log_path),
                    "history": attempt_history,
                }
                if changed_files:
                    ok_result["changed_files"] = changed_files
                if patch_saved:
                    ok_result["patch"] = patch_saved
                if wt_mode == "keep" and wt_root_path is not None:
                    ok_result["worktree"] = str(wt_root_path)
                if verify_verdict is not None:
                    ok_result["verify_verdict"] = verify_verdict
                if memory_injected_count > 0:
                    ok_result["memory_injected"] = memory_injected_count
                if key == checkpoints.identity(task, memory_records):
                    checkpoints.save(task, key, ok_result, atomic_write_text)
                return ok_result

            combined_err = "\n".join(
                res.stream_errors
                + ([res.stderr] if res.stderr else [])
                + ([guard_err] if guard_err else [])
                + ([verify_err] if verify_err else [])
            )
            kind = classify_error(
                res.rc,
                res.stdout,
                combined_err,
                timed_out=res.timed_out,
                idle_timed_out=getattr(res, "idle_timed_out", False),
                output_invalid=(res.rc == 0 and not res.timed_out and not getattr(res, "idle_timed_out", False)),
                verify_failed=verify_failed,
                scope_violation=scope_violation,
                anti_cheat_violation=anti_cheat_violation,
            )

            # Prepare actionable feedback for the next attempt when feedback_on_retry is enabled
            if kind == "VERIFY_FAILED":
                last_feedback_kind = kind
                last_feedback_text = verify_err
            elif kind in ("SCOPE_VIOLATION", "ANTI_CHEAT_VIOLATION"):
                last_feedback_kind = kind
                last_feedback_text = guard_err
            elif kind == "INVALID_OUTPUT":
                last_feedback_kind = kind
                req_desc = f"required_keys={req_keys}" if req_keys else "no required_keys"
                bounds = f"min_items={min_items}" + (f", max_items={max_items}" if max_items is not None else "")
                last_feedback_text = (
                    f"Output failed validation for output_mode={output_mode!r} ({bounds}, min_chars={min_chars}, {req_desc}). "
                    f"Return strictly valid output matching the requested format."
                )
            else:
                last_feedback_kind = None
                last_feedback_text = ""

            tail = (combined_err or res.assistant_text or res.stdout).strip()[-280:]
            last_kind = kind
            last_err = f"rc={res.rc} kind={kind} tail={tail}"
            attempt_history.append({
                "attempt": attempt,
                "backend": cur_backend,
                "model": cur_model,
                "rc": res.rc,
                "kind": kind,
                "sec": res.duration_s,
                "tool_calls": res.tool_calls,
                "log": str(log_path),
            })
            if tracker is not None:
                tracker.mark_attempt_end(tid, attempt=attempt, ok=False, kind=kind, sec=res.duration_s)

            active_gate.record_throttle(kind)
            tripped_now, trip_reason = active_gate.record_bucket_health(False, kind)
            if tripped_now:
                print(
                    f"[agent-pool] BUCKET TRIPPED: {active_gate.name} ({trip_reason})",
                    flush=True,
                )
            if kind in FATAL_ERRORS:
                break
            if pool_failover_active:
                if getattr(active_gate, "disabled", False):
                    break
                if (
                    kind in ("TIMEOUT", "IDLE_TIMEOUT", "NETWORK_TRANSIENT", "RATE_LIMIT")
                    and has_other_healthy_bucket is not None
                    and has_other_healthy_bucket(cur_backend, cur_model)
                ):
                    break
            if attempt < max_attempts:
                no_backoff_now = (
                    is_proxied_kimi_model(cur_backend, cur_model, no_backoff_providers, kimi_model_providers)
                    if no_backoff_providers is not None
                    else (proxy_no_backoff and is_primary_proxy_model(cur_backend, cur_model, kimi_model_providers))
                )
                sleep_s = compute_backoff_seconds(
                    kind,
                    attempt,
                    base_s=backoff_base_s,
                    max_s=backoff_max_s,
                    no_backoff=no_backoff_now,
                )
                if sleep_s > 0 and _SHUTDOWN_EVENT.wait(timeout=sleep_s):
                    last_kind = "SHUTDOWN"
                    break
    finally:
        if wt_mode == "keep" and wt_root_path is not None:
            with _CLEANUP_LOCK:
                _ACTIVE_WORKTREES.discard((wt_repo_root, str(wt_root_path)))
        _release_unconsumed_preacquired()
        if wt_mode == "auto" and wt_repo_root is not None and wt_root_path is not None:
            _remove_task_worktree(wt_repo_root, wt_root_path)

    fail_result: dict[str, Any] = {
        "id": tid,
        "backend": task["backend"],
        "model": task["model"],
        "ok": False,
        "skipped": False,
        "attempts": len(attempt_history),
        "sec": round(time.monotonic() - t0, 2),
        "out": str(out_path),
        "tool_calls": total_tool_calls,
        "credits": round(total_credits, 6),
        "cost_usd": round(total_cost_usd, 6),
        "input_tokens": total_in_tok,
        "output_tokens": total_out_tok,
        "cache_read_tokens": total_cache_read_tok,
        "error_kind": last_kind,
        "error": last_err,
        "history": attempt_history,
    }
    if wt_mode == "keep" and wt_root_path is not None:
        fail_result["worktree"] = str(wt_root_path)
    return fail_result


# ---------------------------------------------------------------------------
# Subcommands: models, doctor, probe, run, retry, status, merge
# ---------------------------------------------------------------------------

def cmd_models(args: argparse.Namespace) -> None:
    backends = ["kimi", "qoder"] if args.backend == "all" else [args.backend]
    payload = {}
    for b in backends:
        payload[b] = {
            "binary": resolve_binary(b),
            "binary_exists": os.path.isfile(resolve_binary(b)),
            "default_model": DEFAULT_MODELS[b],
            "aliases": MODEL_ALIASES[b],
        }
    if args.json:
        print(json.dumps(payload, ensure_ascii=False, indent=2))
        return
    for b, info in payload.items():
        status = "OK" if info["binary_exists"] else "MISSING"
        print(f"Backend: {b}  [{status}]  bin={info['binary']}")
        print(f"  Default model: {info['default_model']}")
        print("  Aliases:")
        seen: dict[str, list[str]] = {}
        for k, v in info["aliases"].items():
            seen.setdefault(v, []).append(k)
        for target, keys in seen.items():
            print(f"    {target:28s} <- {', '.join(keys)}")
        print()


def _build_provider_proxy(
    provider_name: str,
    upstream_url: str,
    *,
    proxy_retry_delay_ms_default: int = 0,
    proxy_retry_delay_ms: int | None = None,
    proxy_retry_jitter_ms: int | None = None,
    proxy_retry_backoff_max_ms: int | None = None,
) -> LocalRetryProxy:
    # Zero-backoff immediate infinite retry by default for ALL proxied Kimi providers (openai, anthropic, qwen, etc.).
    # Exponential backoff wastes too much wall time on unstable high-quota channels; callers can still
    # explicitly pass --proxy-retry-delay-ms / --proxy-retry-jitter-ms / --proxy-retry-backoff-max-ms if desired.
    if provider_name == PRIMARY_PROXY_PROVIDER:
        delay_ms = proxy_retry_delay_ms_default if proxy_retry_delay_ms is None else proxy_retry_delay_ms
    else:
        delay_ms = 0 if proxy_retry_delay_ms is None else proxy_retry_delay_ms
    jitter_ms = 0 if proxy_retry_jitter_ms is None else proxy_retry_jitter_ms
    backoff_max_ms = 0 if proxy_retry_backoff_max_ms is None else proxy_retry_backoff_max_ms
    return LocalRetryProxy(
        upstream_url,
        retry_delay_ms=delay_ms,
        retry_jitter_ms=jitter_ms,
        retry_backoff_max_ms=backoff_max_ms,
        provider_name=provider_name,
    )


def cmd_doctor(args: argparse.Namespace) -> None:
    backends = ["kimi", "qoder"] if args.backend == "all" else [args.backend]
    cfg_base = Path(tempfile.mkdtemp(prefix="agent_pool_doctor_"))
    os.chmod(cfg_base, 0o700)
    with _CLEANUP_LOCK:
        _TEMP_ROOTS.add(cfg_base)

    all_ok = True
    try:
        for b in backends:
            binary = resolve_binary(b)
            model = resolve_model(b, args.model)
            home_dir = Path.home() / (".kimi-code" if b == "kimi" else ".qoder")
            print(f"[doctor] Checking backend={b} model={model} bin={binary} home={home_dir} ...", flush=True)
            if not os.path.isfile(binary):
                print(f"  FAIL: binary not found: {binary}", flush=True)
                all_ok = False
                continue
            if not home_dir.is_dir():
                print(f"  FAIL: config home not found: {home_dir}", flush=True)
                all_ok = False
                continue
            if args.no_smoke:
                print("  OK (binary & config home present; smoke skipped)", flush=True)
                continue
            proxy_inst: LocalRetryProxy | None = None
            kimi_provider_urls: dict[str, str] | None = None
            try:
                use_proxy = getattr(args, "retry_proxy", False) or getattr(args, "kimi_retry_proxy", False)
                if b == "kimi" and use_proxy:
                    prov_urls, model_provs = read_kimi_config_metadata(home_dir)
                    pname = resolve_kimi_provider(b, model, model_provs)
                    if pname and pname in prov_urls and (
                        getattr(args, "kimi_retry_proxy", False) or pname == PRIMARY_PROXY_PROVIDER
                    ):
                        proxy_inst = _build_provider_proxy(
                            pname,
                            prov_urls[pname],
                            proxy_retry_delay_ms_default=getattr(args, "proxy_retry_delay_ms_default", 0),
                            proxy_retry_delay_ms=getattr(args, "proxy_retry_delay_ms", None),
                            proxy_retry_jitter_ms=getattr(args, "proxy_retry_jitter_ms", None),
                            proxy_retry_backoff_max_ms=getattr(args, "proxy_retry_backoff_max_ms", None),
                        )
                        kimi_provider_urls = {pname: proxy_inst.start()}
                res = invoke_worker(
                    backend=b,
                    binary=binary,
                    model=model,
                    prompt="Reply with exactly one word: OK",
                    cwd="/tmp",
                    mode="yolo",
                    timeout_s=args.timeout,
                    idle_timeout_s=args.timeout,
                    cfg_base=cfg_base,
                    worker_id=f"doctor_{b}",
                    inner_retries=1,
                    kimi_infinite_retry=False,
                    kimi_provider_urls=kimi_provider_urls,
                )
            finally:
                if proxy_inst is not None:
                    pstats = proxy_inst.stats_snapshot()
                    proxy_inst.stop()
                    print(
                        f"  [retry-proxy:{pstats.get('provider', 'openai')}] reqs={pstats['requests']} attempts={pstats['upstream_attempts']} "
                        f"retries={pstats['retries_total']} (429={pstats['retries_429']}, 5xx={pstats['retries_5xx']}, net={pstats['retries_net']})",
                        flush=True,
                    )
            ok = res.rc == 0 and not res.timed_out and not res.idle_timed_out and ("ok" in res.assistant_text.lower())
            kind = "OK" if ok else classify_error(
                res.rc, res.stdout, res.stderr,
                timed_out=res.timed_out, idle_timed_out=res.idle_timed_out, output_invalid=True,
            )
            extra = f" credits={res.credits:.3f}" if res.credits else ""
            print(
                f"  {'PASS' if ok else 'FAIL'} [{kind}] rc={res.rc} {res.duration_s:.2f}s{extra} out={res.assistant_text[:80]!r}",
                flush=True,
            )
            if not ok:
                all_ok = False
    finally:
        shutil.rmtree(cfg_base, ignore_errors=True)
        with _CLEANUP_LOCK:
            _TEMP_ROOTS.discard(cfg_base)
    if not all_ok:
        sys.exit(1)


def cmd_probe(args: argparse.Namespace) -> None:
    backend = args.backend
    binary = resolve_binary(backend, args.binary)
    model = resolve_model(backend, args.model)
    levels = [int(x.strip()) for x in args.levels.split(",") if x.strip()]
    cfg_base = Path(tempfile.mkdtemp(prefix=f"agent_pool_probe_{backend}_"))
    os.chmod(cfg_base, 0o700)
    with _CLEANUP_LOCK:
        _TEMP_ROOTS.add(cfg_base)

    report: dict[str, Any] = {
        "backend": backend,
        "model": model,
        "binary": binary,
        "levels": {},
        "recommended_concurrency": 0,
    }

    probe_proxy: LocalRetryProxy | None = None
    probe_provider_urls: dict[str, str] | None = None
    use_probe_proxy = getattr(args, "retry_proxy", False) or getattr(args, "kimi_retry_proxy", False)
    if backend == "kimi" and use_probe_proxy:
        prov_urls, model_provs = read_kimi_config_metadata()
        pname = resolve_kimi_provider(backend, model, model_provs)
        if pname and pname in prov_urls and (
            getattr(args, "kimi_retry_proxy", False) or pname == PRIMARY_PROXY_PROVIDER
        ):
            probe_proxy = _build_provider_proxy(
                pname,
                prov_urls[pname],
                proxy_retry_delay_ms_default=getattr(args, "proxy_retry_delay_ms_default", 0),
                proxy_retry_delay_ms=getattr(args, "proxy_retry_delay_ms", None),
                proxy_retry_jitter_ms=getattr(args, "proxy_retry_jitter_ms", None),
                proxy_retry_backoff_max_ms=getattr(args, "proxy_retry_backoff_max_ms", None),
            )
            probe_provider_urls = {pname: probe_proxy.start()}
            print(
                f"[PROBE] {pname} infinite-retry proxy enabled -> {probe_provider_urls[pname]} "
                f"(delay={probe_proxy.retry_delay_ms}ms jitter={probe_proxy.retry_jitter_ms}ms "
                f"backoff_max={probe_proxy.retry_backoff_max_ms}ms)",
                flush=True,
            )

    def _one(idx: int, level_n: int) -> dict[str, Any]:
        if args.stagger > 0:
            if _SHUTDOWN_EVENT.wait(timeout=idx * args.stagger):
                return {"idx": idx, "ok": False, "kind": "SHUTDOWN", "sec": 0.0, "tail": "shutdown"}
        res = invoke_worker(
            backend=backend,
            binary=binary,
            model=model,
            prompt="Reply with exactly one word: OK",
            cwd="/tmp",
            mode="yolo",
            timeout_s=args.timeout,
            idle_timeout_s=args.timeout,
            cfg_base=cfg_base,
            worker_id=f"p{level_n}_{idx}",
            inner_retries=1,
            kimi_infinite_retry=args.kimi_infinite_retry,
            kimi_provider_urls=probe_provider_urls,
        )
        ok = res.rc == 0 and not res.timed_out and not res.idle_timed_out and ("ok" in res.assistant_text.lower())
        combined_err = "\n".join(res.stream_errors + ([res.stderr] if res.stderr else []))
        kind = "OK" if ok else classify_error(
            res.rc, res.stdout, combined_err,
            timed_out=res.timed_out, idle_timed_out=res.idle_timed_out, output_invalid=(res.rc == 0),
        )
        return {
            "idx": idx,
            "ok": ok,
            "rc": res.rc,
            "kind": kind,
            "sec": res.duration_s,
            "tail": (combined_err or res.assistant_text or res.stdout).strip()[-160:],
        }

    try:
        for n in levels:
            t0 = time.monotonic()
            with concurrent.futures.ThreadPoolExecutor(max_workers=n) as ex:
                futs = [ex.submit(_one, i, n) for i in range(n)]
                res = [f.result() for f in concurrent.futures.as_completed(futs)]
            wall = round(time.monotonic() - t0, 2)
            ok_n = sum(1 for r in res if r["ok"])
            rate = ok_n / max(1, n)
            kinds: dict[str, int] = {}
            for r in res:
                if not r["ok"]:
                    kinds[r["kind"]] = kinds.get(r["kind"], 0) + 1
            latencies = sorted(r["sec"] for r in res if r["ok"])
            p50 = latencies[len(latencies) // 2] if latencies else 0.0
            p95 = latencies[min(len(latencies) - 1, int(len(latencies) * 0.95))] if latencies else 0.0
            sample_errs = [r["tail"] for r in res if not r["ok"]][:3]
            report["levels"][str(n)] = {
                "n": n,
                "ok": ok_n,
                "fail": n - ok_n,
                "success_rate": round(rate, 4),
                "wall_s": wall,
                "p50_s": p50,
                "p95_s": p95,
                "error_kinds": kinds,
                "sample_errors": sample_errs,
            }
            if rate >= args.min_success_rate:
                report["recommended_concurrency"] = n
            print(
                f"[PROBE {backend}/{model} n={n:3d}] ok={ok_n}/{n} ({rate*100:5.1f}%) "
                f"wall={wall:5.1f}s p50={p50:4.1f}s p95={p95:4.1f}s errs={kinds}",
                flush=True,
            )
            if rate < args.min_success_rate:
                print(
                    f"[PROBE] Stopping ladder at n={n} (success {rate*100:.1f}% < {args.min_success_rate*100:.0f}%). "
                    f"Recommended max concurrency: {report['recommended_concurrency']}",
                    flush=True,
                )
                break
            if any(k in FATAL_ERRORS for k in kinds):
                print(f"[PROBE] Stopping ladder due to fatal errors: {kinds}", flush=True)
                break
    finally:
        if probe_proxy is not None:
            report["retry_proxy"] = probe_proxy.stats_snapshot()
            probe_proxy.stop()
        shutil.rmtree(cfg_base, ignore_errors=True)
        with _CLEANUP_LOCK:
            _TEMP_ROOTS.discard(cfg_base)

    if args.out:
        out_path = Path(os.path.expanduser(args.out))
        atomic_write_text(out_path, json.dumps(report, ensure_ascii=False, indent=2) + "\n")
        print(f"Saved probe report -> {out_path}", flush=True)


def _load_tasks_from_args(args: argparse.Namespace) -> list[dict[str, Any]]:
    raw_tasks: list[dict[str, Any]] = []
    if args.tasks:
        raw_text = Path(os.path.expanduser(args.tasks)).read_text(encoding="utf-8").strip()
        if raw_text.startswith("["):
            parsed = json.loads(raw_text)
            if not isinstance(parsed, list):
                raise ValueError("--tasks JSON must be a list of task objects")
            raw_tasks = parsed
        else:
            for line in raw_text.splitlines():
                if line.strip():
                    raw_tasks.append(json.loads(line))
    elif args.prompts_dir:
        pdir = Path(os.path.expanduser(args.prompts_dir))
        if not pdir.is_dir():
            raise ValueError(f"--prompts-dir does not exist: {pdir}")
        for f in sorted(pdir.iterdir()):
            if f.is_file() and f.suffix.lower() in (".md", ".txt", ".prompt"):
                raw_tasks.append({"id": f.stem, "prompt_file": str(f)})
    else:
        raise ValueError("Provide either --tasks <file.json|jsonl> or --prompts-dir <dir>")

    defaults = {
        "backend": args.backend,
        "model": args.model,
        "fallback_backend": getattr(args, "fallback_backend", None),
        "fallback_model": getattr(args, "fallback_model", None),
        "mode": args.mode,
        "cwd": os.path.expanduser(args.cwd),
        "out_dir": os.path.expanduser(args.out_dir),
        "output_mode": args.output_mode,
        "min_items": args.min_items,
        "max_items": getattr(args, "max_items", None),
        "min_chars": args.min_chars,
        "required_keys": [k.strip() for k in (args.required_keys or "").split(",") if k.strip()],
        "retries": args.retries,
        "timeout": args.timeout,
        "idle_timeout": getattr(args, "idle_timeout", 120),
        "reasoning_effort": args.reasoning_effort,
        "add_dirs": args.add_dir or [],
        "verify_cmd": getattr(args, "verify_cmd", None),
        "verify_timeout": getattr(args, "verify_timeout", DEFAULT_VERIFY_TIMEOUT_S),
        "feedback_on_retry": not bool(getattr(args, "no_feedback_on_retry", False)),
        "worktree": getattr(args, "worktree", "none"),
        "worktree_base": getattr(args, "worktree_base", None),
        "worktree_dir": getattr(args, "worktree_dir", None),
        "patch_dir": getattr(args, "patch_dir", None),
        "allowed_paths": [p.strip() for p in (getattr(args, "allowed_paths", None) or "").split(",") if p.strip()],
        "forbidden_paths": [p.strip() for p in (getattr(args, "forbidden_paths", None) or "").split(",") if p.strip()],
        "anti_cheat": bool(getattr(args, "anti_cheat", False)),
        "memory_max_items": getattr(args, "memory_max_items", 6),
        "model_pool": getattr(args, "model_pool", None),
    }
    return [normalize_task(rt, defaults, i) for i, rt in enumerate(raw_tasks)]


def _execute_pool(
    tasks: list[dict[str, Any]],
    *,
    concurrency: int,
    stagger: float,
    backoff_base: float,
    backoff_max: float,
    inner_retries: int,
    adaptive: bool,
    min_concurrency: int | None,
    log_dir: Path,
    report_path: Path,
    force: bool,
    explicit_binaries: dict[str, str | None],
    kimi_infinite_retry: bool = True,
    retry_proxy: bool = True,
    proxy_retry_delay_ms_default: int = 0,
    kimi_retry_proxy_providers: tuple[str, ...] = DEFAULT_KIMI_PROXY_PROVIDERS,
    proxy_retry_delay_ms: int | None = None,
    proxy_retry_jitter_ms: int | None = None,
    proxy_retry_backoff_max_ms: int | None = None,
    bucket_limits_spec: str | None = None,
    bucket_max_tasks_spec: str | None = None,
    bucket_max_tasks_map: dict[str, int] | None = None,
    bucket_fail_threshold: int = 5,
    pool_strategy: str = "parallel",
    probe_up: bool = False,
    max_concurrency: int | None = None,
    control_file: Path | None = None,
    max_credits: float | None = None,
    max_fail_rate: float | None = None,
    min_samples_for_abort: int = 10,
    memory_records: list[dict[str, Any]] | None = None,
    quota_switch_pct: float | None = None,
    worker_fn: Any = invoke_worker,
) -> dict[str, Any]:
    backends_needed = sorted(
        {t["backend"] for t in tasks}
        | {t["fallback_backend"] for t in tasks if t.get("fallback_backend")}
        | {pair[0] for t in tasks for pair in (t.get("model_pool") or [])}
    )
    binaries = {b: resolve_binary(b, explicit_binaries.get(b)) for b in backends_needed}
    if worker_fn is invoke_worker:
        for b, bin_path in binaries.items():
            if not os.path.isfile(bin_path):
                raise FileNotFoundError(f"Backend {b!r} binary not found: {bin_path}")

    log_dir.mkdir(parents=True, exist_ok=True)
    cfg_base = Path(tempfile.mkdtemp(prefix="agent_pool_run_"))
    os.chmod(cfg_base, 0o700)
    with _CLEANUP_LOCK:
        _TEMP_ROOTS.add(cfg_base)

    kimi_provider_urls_map, kimi_model_providers = read_kimi_config_metadata() if "kimi" in backends_needed else ({}, {})
    enabled_proxy_providers = {
        p for p in kimi_retry_proxy_providers
        if p and (p != PRIMARY_PROXY_PROVIDER or retry_proxy)
    }
    used_kimi_providers: set[str] = set()
    for t in tasks:
        p1 = resolve_kimi_provider(t["backend"], t["model"], kimi_model_providers)
        if p1:
            used_kimi_providers.add(p1)
        if t.get("fallback_backend"):
            p2 = resolve_kimi_provider(t["fallback_backend"], t.get("fallback_model") or "", kimi_model_providers)
            if p2:
                used_kimi_providers.add(p2)
        for pb, pm in (t.get("model_pool") or []):
            p3 = resolve_kimi_provider(pb, pm, kimi_model_providers)
            if p3:
                used_kimi_providers.add(p3)

    retry_proxies: dict[str, LocalRetryProxy] = {}
    kimi_provider_overrides: dict[str, str] = {}
    for pname in sorted(used_kimi_providers & enabled_proxy_providers):
        if pname not in kimi_provider_urls_map:
            continue
        p_inst = _build_provider_proxy(
            pname,
            kimi_provider_urls_map[pname],
            proxy_retry_delay_ms_default=proxy_retry_delay_ms_default,
            proxy_retry_delay_ms=proxy_retry_delay_ms,
            proxy_retry_jitter_ms=proxy_retry_jitter_ms,
            proxy_retry_backoff_max_ms=proxy_retry_backoff_max_ms,
        )
        kimi_provider_overrides[pname] = p_inst.start()
        retry_proxies[pname] = p_inst
        print(
            f"[agent-pool] {pname} zero-backoff infinite-retry proxy active: "
            f"{kimi_provider_overrides[pname]} -> {p_inst.upstream_base_url} "
            f"(delay={p_inst.retry_delay_ms}ms, jitter={p_inst.retry_jitter_ms}ms, "
            f"backoff_max={p_inst.retry_backoff_max_ms}ms, aimd=off)",
            flush=True,
        )
    retry_proxy_inst: LocalRetryProxy | None = retry_proxies.get(PRIMARY_PROXY_PROVIDER)
    kimi_provider_overrides_opt: dict[str, str] | None = kimi_provider_overrides or None
    active_no_backoff_providers: set[str] = set(retry_proxies.keys()) | (
        {PRIMARY_PROXY_PROVIDER} if retry_proxy else set()
    )

    bucket_limits = parse_bucket_limits(bucket_limits_spec)
    bucket_max_tasks: dict[str, int] = dict(bucket_max_tasks_map or {})
    if bucket_max_tasks_spec:
        bucket_max_tasks.update(parse_bucket_max_tasks(bucket_max_tasks_spec))
    no_throttle_pred = (
        (lambda b, m: is_proxied_kimi_model(b, m, active_no_backoff_providers, kimi_model_providers))
        if active_no_backoff_providers
        else None
    )
    gate_mgr = BucketGateManager(
        default_limit=concurrency,
        bucket_limits=bucket_limits,
        bucket_max_tasks=bucket_max_tasks,
        bucket_fail_threshold=bucket_fail_threshold,
        adaptive=adaptive,
        min_limit=min_concurrency,
        probe_up=probe_up,
        hard_max_limit=max_concurrency,
        control_file=control_file,
        no_throttle_pred=no_throttle_pred,
    )
    # Pre-register all distinct (backend, model) buckets (including model_pool members)
    distinct_buckets = sorted(
        {(t["backend"], t["model"]) for t in tasks if len(t.get("model_pool") or []) < 2}
        | {(pair[0], pair[1]) for t in tasks for pair in (t.get("model_pool") or [])}
    )
    for b, m in distinct_buckets:
        g = gate_mgr.get(b, m)
        if _quota_ledger is not None and (quota_switch_pct is None or quota_switch_pct > 0):
            prov = _quota_ledger.normalize_provider(b, m)
            exceeded, _pct, qreason = _quota_ledger.check_threshold(prov, switch_pct_override=quota_switch_pct)
            if exceeded and qreason:
                if g.trip(qreason):
                    print(f"[agent-pool] QUOTA SWITCH: {b}/{m} ({qreason}) -> pre-disabled before dispatch", flush=True)

    base_total_slots = gate_mgr.total_current_limit()

    tracker = LivePoolTracker(
        total=len(tasks),
        report_path=report_path,
        log_dir=log_dir,
        tasks=tasks,
        concurrency_requested=base_total_slots,
        kimi_infinite_retry=kimi_infinite_retry,
        gate_mgr=gate_mgr,
        retry_proxy=retry_proxy_inst,
        retry_proxies=retry_proxies,
    )

    # Fast O(N) checkpoint pre-scan in main thread (single report flush instead of N disk rewrites!)
    pending_tasks: list[dict[str, Any]] = []
    done_n = 0
    if not force:
        skipped_pre = 0
        for t in tasks:
            cached = checkpoints.lookup(t, checkpoints.identity(t, memory_records), validate_output_file)
            if cached:
                tracker.record_result(cached, flush_report=False)
                done_n += 1
                skipped_pre += 1
            else:
                pending_tasks.append(t)
        if skipped_pre > 0:
            print(f"[agent-pool] Checkpoint resume: skipped {skipped_pre}/{len(tasks)} already-valid tasks; {len(pending_tasks)} remaining.", flush=True)
    else:
        pending_tasks = list(tasks)

    tracker.flush_report(status="running")
    pool_t0 = time.monotonic()
    cb_event = threading.Event()
    heartbeat_stop = threading.Event()
    result_lock = threading.Lock()

    proxy_tok_seen: dict[str, tuple[int, int, int]] = {}
    proxy_tok_lock = threading.Lock()

    def _sync_proxy_quota_deltas() -> None:
        if _quota_ledger is None or not retry_proxies:
            return
        with proxy_tok_lock:
            for pname, p_inst in retry_proxies.items():
                try:
                    snap = p_inst.stats_snapshot()
                    cur_in = int(snap.get("input_tokens") or 0)
                    cur_out = int(snap.get("output_tokens") or 0)
                    cur_cache = int(snap.get("cache_read_tokens") or 0)
                    p_in, p_out, p_cache = proxy_tok_seen.get(pname, (0, 0, 0))
                    d_in = max(0, cur_in - p_in)
                    d_out = max(0, cur_out - p_out)
                    d_cache = max(0, cur_cache - p_cache)
                    if d_in or d_out or d_cache:
                        proxy_tok_seen[pname] = (cur_in, cur_out, cur_cache)
                        norm_p = _quota_ledger.normalize_provider("kimi", f"{pname}/x")
                        _quota_ledger.record_usage(
                            norm_p,
                            input_tokens=d_in,
                            output_tokens=d_out,
                            cache_read_tokens=d_cache,
                            credits=0.0,
                            tasks=0,
                        )
                        if quota_switch_pct is None or quota_switch_pct > 0:
                            exceeded, _pct, qreason = _quota_ledger.check_threshold(
                                norm_p, switch_pct_override=quota_switch_pct
                            )
                            if exceeded and qreason:
                                for (bb, mm) in distinct_buckets:
                                    if _quota_ledger.normalize_provider(bb, mm) == norm_p:
                                        g = gate_mgr.get(bb, mm)
                                        if g.trip(qreason):
                                            print(
                                                f"[agent-pool] QUOTA SWITCH: {bb}/{mm} ({qreason}) -> switching remaining tasks to next healthy provider",
                                                flush=True,
                                            )
                except Exception:
                    pass

    def _on_task_result(r: dict[str, Any]) -> None:
        nonlocal done_n
        tracker.record_result(r, flush_report=not bool(r.get("skipped")))
        if _quota_ledger is not None and not r.get("skipped"):
            try:
                _sync_proxy_quota_deltas()
                prov = _quota_ledger.normalize_provider(r.get("backend"), r.get("model"))
                # Avoid double-counting tokens for providers already metered by retry_proxies
                proxied_norms = {_quota_ledger.normalize_provider("kimi", f"{pn}/x") for pn in retry_proxies}
                in_t = 0 if prov in proxied_norms else int(r.get("input_tokens") or 0)
                out_t = 0 if prov in proxied_norms else int(r.get("output_tokens") or 0)
                cache_t = 0 if prov in proxied_norms else int(r.get("cache_read_tokens") or 0)
                _quota_ledger.record_usage(
                    prov,
                    input_tokens=in_t,
                    output_tokens=out_t,
                    cache_read_tokens=cache_t,
                    credits=float(r.get("credits") or 0.0),
                    tasks=1,
                )
                if quota_switch_pct is None or quota_switch_pct > 0:
                    exceeded, _pct, qreason = _quota_ledger.check_threshold(
                        prov, switch_pct_override=quota_switch_pct
                    )
                    if exceeded and qreason:
                        for (bb, mm) in distinct_buckets:
                            if _quota_ledger.normalize_provider(bb, mm) == prov:
                                g = gate_mgr.get(bb, mm)
                                if g.trip(qreason):
                                    print(
                                        f"[agent-pool] QUOTA SWITCH: {bb}/{mm} ({qreason}) -> switching remaining tasks to next healthy provider",
                                        flush=True,
                                    )
            except Exception:
                pass
        with result_lock:
            done_n += 1
            cur_done = done_n
        if not cb_event.is_set() and (max_credits is not None or max_fail_rate is not None):
            cb_reason = tracker.check_circuit_breaker(
                max_credits=max_credits,
                max_fail_rate=max_fail_rate,
                min_samples=min_samples_for_abort,
            )
            if cb_reason:
                tracker.set_aborted_reason(cb_reason)
                cb_event.set()
                print(f"[agent-pool] CIRCUIT BREAKER TRIPPED: {cb_reason} (skipping pending tasks)", flush=True)
        status = "SKIP" if r.get("skipped") else ("OK" if r["ok"] else "FAIL")
        cur_lim = gate_mgr.get(r["backend"], r["model"]).current_limit
        extra_parts = []
        if r["ok"]:
            extra_parts.append(f"size={r.get('size')}")
            if r.get("tool_calls"):
                extra_parts.append(f"tools={r['tool_calls']}")
            if r.get("credits"):
                extra_parts.append(f"cr={r['credits']:.2f}")
            if r.get("input_tokens") or r.get("output_tokens"):
                extra_parts.append(f"tok={r.get('input_tokens', 0)}/{r.get('output_tokens', 0)}")
            if r.get("changed_files"):
                extra_parts.append(f"files={len(r['changed_files'])}")
        else:
            extra_parts.append(f"{r.get('error_kind')} {r.get('error', '')[:90]}")
        print(
            f"[{cur_done:3d}/{len(tasks)}] {r['id']:18s} {r['backend']:5s} {status:4s} "
            f"att={r['attempts']} {r['sec']:5.1f}s lim={cur_lim:2d} {' '.join(extra_parts)}",
            flush=True,
        )

    def _heartbeat_loop() -> None:
        while not heartbeat_stop.wait(timeout=5.0):
            if _SHUTDOWN_EVENT.is_set():
                break
            try:
                _sync_proxy_quota_deltas()
                tracker.flush_report(status="running")
            except Exception:
                pass

    hb_thread = threading.Thread(target=_heartbeat_loop, name="agent-pool-heartbeat", daemon=True)
    hb_thread.start()

    # Split remaining tasks into:
    # 1) Pinned single-bucket tasks -> per-bucket ThreadPoolExecutor (zero HoL blocking)
    # 2) Multi-model work-stealing tasks (model_pool len >= 2) -> shared deque stolen by all pool buckets!
    tasks_by_bucket: dict[tuple[str, str], list[dict[str, Any]]] = {}
    pooled_queues: dict[tuple[tuple[str, str], ...], list[dict[str, Any]]] = {}
    for task in pending_tasks:
        mp = task.get("model_pool") or []
        if len(mp) >= 2:
            key = tuple((str(pair[0]), str(pair[1])) for pair in mp)
            pooled_queues.setdefault(key, []).append(task)
        else:
            tasks_by_bucket.setdefault((task["backend"], task["model"]), []).append(task)

    executors: list[concurrent.futures.ThreadPoolExecutor] = []
    stealer_threads: list[threading.Thread] = []
    try:
        fut_map: dict[concurrent.futures.Future[dict[str, Any]], str] = {}
        for (b, m), b_tasks in tasks_by_bucket.items():
            b_gate = gate_mgr.get(b, m)
            b_limit = max(1, b_gate.current_limit)
            if probe_up or control_file is not None:
                b_cap = max(b_limit, b_gate.max_limit, max_concurrency or (b_limit * 2))
            else:
                b_cap = b_limit
            b_workers = max(1, min(b_cap, len(b_tasks)))
            ex = concurrent.futures.ThreadPoolExecutor(max_workers=b_workers, thread_name_prefix=f"ap-{b}")
            executors.append(ex)
            for b_idx, task in enumerate(b_tasks):
                fut = ex.submit(
                    execute_task,
                    task,
                    binaries=binaries,
                    cfg_base=cfg_base,
                    log_dir=log_dir,
                    gate=gate_mgr,
                    stagger_idx=b_idx,
                    stagger_s=stagger,
                    backoff_base_s=backoff_base,
                    backoff_max_s=backoff_max,
                    inner_retries=inner_retries,
                    force=True,  # already checkpoint-filtered above
                    kimi_infinite_retry=kimi_infinite_retry,
                    kimi_provider_urls=kimi_provider_overrides_opt,
                    kimi_model_providers=kimi_model_providers,
                    retry_proxies=retry_proxies or None,
                    proxy_no_backoff=retry_proxy,
                    no_backoff_providers=active_no_backoff_providers,
                    initial_wave_size=b_limit,
                    pool_t0=pool_t0,
                    tracker=tracker,
                    circuit_breaker_event=cb_event,
                    circuit_breaker_reason=lambda: tracker._aborted_reason,
                    memory_records=memory_records,
                    worker_fn=worker_fn,
                )
                fut_map[fut] = task["id"]

        # Cross-bucket Work-Stealing & Ordered Cascading Failover loops for pooled tasks
        pool_strategy_norm = (pool_strategy or "parallel").strip().lower()
        if pool_strategy_norm not in ("parallel", "cascade"):
            raise ValueError(f"Invalid pool_strategy {pool_strategy!r}; expected 'parallel' or 'cascade'")
        pool_deques: list[tuple[collections.deque[tuple[dict[str, Any], frozenset[tuple[str, str]]]], tuple[tuple[str, str], ...]]] = []

        for pool_key, p_tasks in pooled_queues.items():
            dq: collections.deque[tuple[dict[str, Any], frozenset[tuple[str, str]]]] = collections.deque(
                (t, frozenset()) for t in p_tasks
            )
            pool_deques.append((dq, pool_key))
            pool_cond = threading.Condition()
            pool_state = {"in_flight": 0}
            cap_desc = {
                f"{b}/{m}": gate_mgr.get(b, m).max_tasks
                for b, m in pool_key
                if gate_mgr.get(b, m).max_tasks is not None
            }
            cap_str = f" caps={json.dumps(cap_desc)}" if cap_desc else ""
            print(
                f"[agent-pool] Model pool active ({len(p_tasks)} tasks, strategy={pool_strategy_norm}, "
                f"fail_threshold={bucket_fail_threshold}{cap_str}) order={[f'{b}/{m}' for b, m in pool_key]}",
                flush=True,
            )

            def _make_pool_helpers(
                p_key: tuple[tuple[str, str], ...],
                p_dq: collections.deque[tuple[dict[str, Any], frozenset[tuple[str, str]]]],
                p_strategy: str,
            ) -> tuple[
                Callable[[int, str, str], int | None],
                Callable[[], bool],
                Callable[[str, str], bool],
            ]:
                def _is_eligible(my_idx: int, wb: str, wm: str, tried: frozenset[tuple[str, str]]) -> bool:
                    if (wb, wm) in tried:
                        return False
                    if p_strategy == "cascade":
                        for j in range(my_idx):
                            eb, em = p_key[j]
                            if (eb, em) not in tried and gate_mgr.get(eb, em).is_available():
                                return False
                    return True

                def _find_eligible(my_idx: int, wb: str, wm: str) -> int | None:
                    for idx, (_t, tried) in enumerate(p_dq):
                        if _is_eligible(my_idx, wb, wm, tried):
                            return idx
                    return None

                def _any_item_dispatchable() -> bool:
                    for _t, tried in p_dq:
                        for ob, om in p_key:
                            if (ob, om) not in tried and gate_mgr.get(ob, om).is_available():
                                return True
                    return False

                def _has_other_healthy(cur_b: str, cur_m: str) -> bool:
                    return any(
                        (ob, om) != (cur_b, cur_m) and gate_mgr.get(ob, om).is_available()
                        for ob, om in p_key
                    )

                return _find_eligible, _any_item_dispatchable, _has_other_healthy

            find_eligible_fn, any_dispatchable_fn, has_other_healthy_fn = _make_pool_helpers(
                pool_key, dq, pool_strategy_norm
            )

            for b_idx_in_pool, (pb, pm) in enumerate(pool_key):
                b_gate = gate_mgr.get(pb, pm)
                b_limit = max(1, b_gate.current_limit)
                if probe_up or control_file is not None:
                    b_cap = max(b_limit, b_gate.max_limit, max_concurrency or (b_limit * 2))
                else:
                    b_cap = b_limit
                b_workers = max(1, min(b_cap, len(p_tasks)))
                if b_gate.max_tasks is not None:
                    if b_gate.max_tasks <= 0:
                        continue
                    b_workers = max(1, min(b_workers, b_gate.max_tasks))

                def _steal_worker(
                    wb: str = pb,
                    wm: str = pm,
                    my_idx: int = b_idx_in_pool,
                    wg: AdaptiveConcurrencyGate = b_gate,
                    wlim: int = b_limit,
                    widx: int = 0,
                    q: collections.deque[tuple[dict[str, Any], frozenset[tuple[str, str]]]] = dq,
                    pcond: threading.Condition = pool_cond,
                    pstate: dict[str, int] = pool_state,
                    p_key: tuple[tuple[str, str], ...] = pool_key,
                    find_el: Callable[[int, str, str], int | None] = find_eligible_fn,
                    any_disp: Callable[[], bool] = any_dispatchable_fn,
                    other_healthy: Callable[[str, str], bool] = has_other_healthy_fn,
                ) -> None:
                    first_wave = True
                    while not _SHUTDOWN_EVENT.is_set() and not cb_event.is_set():
                        with pcond:
                            while True:
                                if _SHUTDOWN_EVENT.is_set() or cb_event.is_set() or not wg.is_available():
                                    return
                                if find_el(my_idx, wb, wm) is not None:
                                    break
                                if pstate["in_flight"] == 0 and (not q or not any_disp()):
                                    return
                                pcond.wait(timeout=0.25)

                        # Claim a concurrency slot in THIS bucket BEFORE popping from the shared queue,
                        # so slow buckets never hoard unstarted tasks away from fast buckets!
                        if not wg.acquire():
                            with pcond:
                                pcond.notify_all()
                            return

                        with pcond:
                            if _SHUTDOWN_EVENT.is_set() or cb_event.is_set() or not wg.is_available():
                                wg.release()
                                pcond.notify_all()
                                return
                            eidx = find_el(my_idx, wb, wm)
                            if eidx is None:
                                wg.release()
                                if pstate["in_flight"] == 0 and (not q or not any_disp()):
                                    pcond.notify_all()
                                    return
                                pcond.wait(timeout=0.1)
                                continue
                            claimed, hit_cap = wg.try_claim_task_quota()
                            if not claimed:
                                wg.release()
                                pcond.notify_all()
                                return
                            if eidx == 0:
                                base_task, tried = q.popleft()
                            else:
                                base_task, tried = q[eidx]
                                del q[eidx]
                            pstate["in_flight"] += 1
                            if hit_cap:
                                print(
                                    f"[agent-pool] BUCKET CAPPED: {wb}/{wm} reached max_tasks={wg.max_tasks}; "
                                    f"spilling remaining tasks to next healthy bucket",
                                    flush=True,
                                )
                                pcond.notify_all()

                        run_task = dict(base_task)
                        run_task["backend"] = wb
                        run_task["model"] = wm
                        if wb == "qoder":
                            if int(run_task.get("idle_timeout") or 0) == 0:
                                run_task["idle_timeout"] = DEFAULT_QODER_IDLE_TIMEOUT_S
                            if int(run_task.get("timeout") or 0) > DEFAULT_QODER_TIMEOUT_S:
                                run_task["timeout"] = DEFAULT_QODER_TIMEOUT_S
                        try:
                            r = execute_task(
                                run_task,
                                binaries=binaries,
                                cfg_base=cfg_base,
                                log_dir=log_dir,
                                gate=gate_mgr,
                                stagger_idx=widx if first_wave else wlim + 1,
                                stagger_s=stagger,
                                backoff_base_s=backoff_base,
                                backoff_max_s=backoff_max,
                                inner_retries=inner_retries,
                                force=True,
                                kimi_infinite_retry=kimi_infinite_retry,
                                kimi_provider_urls=kimi_provider_overrides_opt,
                                kimi_model_providers=kimi_model_providers,
                                retry_proxies=retry_proxies or None,
                                proxy_no_backoff=retry_proxy,
                                no_backoff_providers=active_no_backoff_providers,
                                initial_wave_size=wlim,
                                pool_t0=pool_t0,
                                tracker=tracker,
                                circuit_breaker_event=cb_event,
                                circuit_breaker_reason=lambda: tracker._aborted_reason,
                                memory_records=memory_records,
                                preacquired_bucket=(wb, wm),
                                pool_failover_active=True,
                                has_other_healthy_bucket=other_healthy,
                                worker_fn=worker_fn,
                            )
                        except Exception as exc:
                            r = {
                                "id": run_task["id"],
                                "backend": wb,
                                "model": wm,
                                "ok": False,
                                "skipped": False,
                                "attempts": 1,
                                "sec": 0.0,
                                "out": str(run_task["out"]),
                                "error_kind": "PROCESS_CRASH",
                                "error": f"Worker exception: {exc}",
                            }
                        first_wave = False

                        # NOTE: Wall-clock TIMEOUT (worker actively running tools until --timeout)
                        # indicates task heaviness rather than a broken provider; do NOT failover
                        # across buckets into slower/paid fallback channels (IDLE_TIMEOUT still
                        # fails over for genuinely stalled/unresponsive streams).
                        should_failover = (
                            not r["ok"]
                            and not _SHUTDOWN_EVENT.is_set()
                            and not cb_event.is_set()
                            and r.get("error_kind") in (
                                "QUOTA_EXHAUSTED",
                                "AUTH_ERROR",
                                "BAD_CONFIG",
                                "NETWORK_TRANSIENT",
                                "RATE_LIMIT",
                                "IDLE_TIMEOUT",
                                "PROCESS_CRASH",
                                "POOL_EXHAUSTED",
                            )
                        )
                        requeued = False
                        with pcond:
                            pstate["in_flight"] = max(0, pstate["in_flight"] - 1)
                            if should_failover:
                                new_tried = tried | {(wb, wm)}
                                if any(
                                    (ob, om) not in new_tried and gate_mgr.get(ob, om).is_available()
                                    for ob, om in p_key
                                ):
                                    q.appendleft((base_task, new_tried))
                                    requeued = True
                            pcond.notify_all()

                        if requeued:
                            print(
                                f"[agent-pool] FAILOVER: {base_task['id']} ({wb}/{wm} {r.get('error_kind')}) "
                                f"-> re-queued to next healthy bucket",
                                flush=True,
                            )
                            continue
                        _on_task_result(r)

                for wi in range(b_workers):
                    th = threading.Thread(
                        target=_steal_worker,
                        kwargs={"widx": wi},
                        name=f"ap-steal-{pb}-{wi}",
                        daemon=True,
                    )
                    th.start()
                    stealer_threads.append(th)

        for fut in concurrent.futures.as_completed(fut_map):
            _on_task_result(fut.result())
        for th in stealer_threads:
            th.join()

        # Drain any tasks left in pooled queues if all buckets tripped/capped or run aborted
        for rem_dq, p_key in pool_deques:
            while rem_dq:
                rem_task, _rem_tried = rem_dq.popleft()
                if _SHUTDOWN_EVENT.is_set():
                    ek, emsg = "SHUTDOWN", "Interrupted while queued in model pool"
                elif cb_event.is_set():
                    ek = "BUDGET_ABORTED"
                    emsg = f"Skipped by circuit breaker: {tracker._aborted_reason}"
                else:
                    ek = "POOL_EXHAUSTED"
                    states_str = ", ".join(
                        f"{b}/{m}="
                        + (
                            f"disabled({gate_mgr.get(b, m).disabled_reason})"
                            if gate_mgr.get(b, m).disabled
                            else f"capped({gate_mgr.get(b, m).tasks_dispatched}/{gate_mgr.get(b, m).max_tasks})"
                        )
                        for b, m in p_key
                    )
                    emsg = f"All buckets in model pool exhausted: {states_str}"
                _on_task_result({
                    "id": rem_task["id"],
                    "backend": rem_task["backend"],
                    "model": rem_task["model"],
                    "ok": False,
                    "skipped": False,
                    "attempts": 0,
                    "sec": 0.0,
                    "out": str(rem_task["out"]),
                    "error_kind": ek,
                    "error": emsg,
                })
    finally:
        heartbeat_stop.set()
        for th in stealer_threads:
            th.join(timeout=5.0)
        for ex in executors:
            ex.shutdown(wait=True, cancel_futures=False)
        for p_inst in retry_proxies.values():
            p_inst.stop()
        shutil.rmtree(cfg_base, ignore_errors=True)
        with _CLEANUP_LOCK:
            _TEMP_ROOTS.discard(cfg_base)

    if _SHUTDOWN_EVENT.is_set():
        final_status = "interrupted"
    elif cb_event.is_set():
        final_status = "aborted"
    else:
        final_status = "done"
    summary = tracker.flush_report(status=final_status)
    tel = summary["telemetry"]
    rps = summary.get("retry_proxies") or {}
    rp_parts = []
    for pname, rp in rps.items():
        if rp.get("enabled"):
            rp_parts.append(
                f"{pname}_retries={rp.get('retries_total', 0)}"
                f"(429={rp.get('retries_429', 0)},5xx={rp.get('retries_5xx', 0)},net={rp.get('retries_net', 0)})"
            )
    bp_str = (" " + " ".join(rp_parts)) if rp_parts else ""
    tok_str = (
        f" tok={tel.get('total_input_tokens', 0)}/{tel.get('total_output_tokens', 0)}"
        if (tel.get("total_input_tokens") or tel.get("total_output_tokens"))
        else ""
    )
    print(
        f"=== AGENT-POOL {final_status.upper()}: {summary['ok']}/{len(tasks)} OK "
        f"(skip={summary['skipped']}, fail={summary['fail']}) in {summary['wall_s']}s "
        f"[p50={tel['latency_p50_s']}s p95={tel['latency_p95_s']}s credits={tel['total_credits']}{tok_str} "
        f"buckets={json.dumps(summary['bucket_limits'])}{bp_str}] -> {report_path} ===",
        flush=True,
    )
    if summary.get("aborted_reason"):
        print(f"Aborted reason: {summary['aborted_reason']}", flush=True)
    if summary["error_breakdown"]:
        print(f"Error breakdown: {json.dumps(summary['error_breakdown'])}", flush=True)
    return summary


def _resolve_pool_defaults(
    model_pool_spec: str | None,
    pool_strategy_arg: str | None,
    bucket_max_tasks_spec: str | None,
) -> tuple[str, dict[str, int]]:
    is_default_pool = isinstance(model_pool_spec, str) and model_pool_spec.strip().lower() in ("default", "auto")
    strategy = pool_strategy_arg or ("cascade" if is_default_pool else "parallel")
    caps: dict[str, int] = dict(DEFAULT_POOL_BUCKET_MAX_TASKS) if is_default_pool else {}
    if bucket_max_tasks_spec:
        caps.update(parse_bucket_max_tasks(bucket_max_tasks_spec))
    return strategy, caps


def cmd_run(args: argparse.Namespace) -> None:
    tasks = _load_tasks_from_args(args)
    if not tasks:
        print("No tasks found to execute.", file=sys.stderr)
        sys.exit(2)
    ctrl_path = Path(os.path.expanduser(args.control_file)) if args.control_file else None
    mem_records: list[dict[str, Any]] | None = None
    if getattr(args, "memory", None):
        mem_path = Path(os.path.expanduser(args.memory))
        mem_records = load_memory_store(mem_path)
        print(f"[agent-pool] Loaded {len(mem_records)} organizational memory records from {mem_path}", flush=True)
    pool_strategy, bucket_max_tasks_map = _resolve_pool_defaults(
        getattr(args, "model_pool", None),
        getattr(args, "pool_strategy", None),
        getattr(args, "bucket_max_tasks", None),
    )
    summary = _execute_pool(
        tasks,
        concurrency=args.concurrency,
        stagger=args.stagger,
        backoff_base=args.backoff_base,
        backoff_max=args.backoff_max,
        inner_retries=args.inner_retries,
        adaptive=not args.no_adaptive,
        min_concurrency=args.min_concurrency,
        log_dir=Path(os.path.expanduser(args.log_dir)),
        report_path=Path(os.path.expanduser(args.report)),
        force=args.force,
        explicit_binaries={"kimi": args.kimi_bin, "qoder": args.qoder_bin},
        kimi_infinite_retry=not args.no_kimi_infinite_retry,
        retry_proxy=not args.no_retry_proxy,
        proxy_retry_delay_ms_default=getattr(args, "proxy_retry_delay_ms", 0) or 0,
        kimi_retry_proxy_providers=() if args.no_kimi_retry_proxy else parse_provider_list(args.kimi_retry_proxy_providers),
        proxy_retry_delay_ms=args.proxy_retry_delay_ms,
        proxy_retry_jitter_ms=args.proxy_retry_jitter_ms,
        proxy_retry_backoff_max_ms=args.proxy_retry_backoff_max_ms,
        bucket_limits_spec=args.bucket_limits,
        bucket_max_tasks_map=bucket_max_tasks_map,
        bucket_fail_threshold=args.bucket_fail_threshold,
        pool_strategy=pool_strategy,
        probe_up=args.probe_up,
        max_concurrency=args.max_concurrency,
        control_file=ctrl_path,
        max_credits=args.max_credits,
        max_fail_rate=args.max_fail_rate,
        min_samples_for_abort=args.min_samples_for_abort,
        memory_records=mem_records,
        quota_switch_pct=getattr(args, "quota_switch_pct", None),
    )
    if summary["fail"] > 0:
        sys.exit(1)


def reconcile_retry_report(base_report: dict[str, Any], retry_summary: dict[str, Any]) -> dict[str, Any]:
    """Overlay retry_summary task results onto base_report and recompute aggregate metrics."""
    merged_by_id: dict[str, dict[str, Any]] = {}
    for r in base_report.get("results", []):
        if isinstance(r, dict) and r.get("id") is not None:
            merged_by_id[str(r["id"])] = dict(r)
    for r in retry_summary.get("results", []):
        if isinstance(r, dict) and r.get("id") is not None:
            merged_by_id[str(r["id"])] = dict(r)

    results = sorted(merged_by_id.values(), key=lambda x: str(x["id"]))
    total = int(base_report.get("total") or len(results))
    ok_n = sum(1 for r in results if r.get("ok"))
    skip_n = sum(1 for r in results if r.get("skipped"))
    fail_n = len(results) - ok_n
    err_breakdown: dict[str, int] = {}
    for r in results:
        if not r.get("ok"):
            k = str(r.get("error_kind") or "UNKNOWN")
            err_breakdown[k] = err_breakdown.get(k, 0) + 1

    ran_secs = sorted(float(r.get("sec") or 0.0) for r in results if r.get("ok") and not r.get("skipped") and float(r.get("sec") or 0.0) > 0)
    p50 = round(ran_secs[len(ran_secs) // 2], 2) if ran_secs else 0.0
    p95 = round(ran_secs[min(len(ran_secs) - 1, int(len(ran_secs) * 0.95))], 2) if ran_secs else 0.0

    by_bucket: dict[str, dict[str, Any]] = {}
    for r in results:
        bk = f"{r.get('backend', 'unknown')}/{r.get('model', 'unknown')}"
        st = by_bucket.setdefault(
            bk,
            {"ok": 0, "fail": 0, "skipped": 0, "credits": 0.0, "tool_calls": 0, "input_tokens": 0, "output_tokens": 0, "cache_read_tokens": 0},
        )
        if r.get("ok"):
            st["ok"] += 1
        else:
            st["fail"] += 1
        if r.get("skipped"):
            st["skipped"] += 1
        st["credits"] = round(st["credits"] + float(r.get("credits") or 0.0), 4)
        st["tool_calls"] += int(r.get("tool_calls") or 0)
        st["input_tokens"] += int(r.get("input_tokens") or 0)
        st["output_tokens"] += int(r.get("output_tokens") or 0)
        st["cache_read_tokens"] += int(r.get("cache_read_tokens") or 0)

    updated = dict(base_report)
    updated["version"] = VERSION
    updated["status"] = retry_summary.get("status", "done")
    updated["updated_at"] = round(time.time(), 2)
    updated["total"] = total
    updated["done"] = len(results)
    updated["ok"] = ok_n
    updated["skipped"] = skip_n
    updated["fail"] = fail_n
    updated["in_flight_count"] = 0
    updated["in_flight"] = []
    updated["pending"] = max(0, total - len(results))
    updated["error_breakdown"] = err_breakdown
    updated["results"] = results
    updated["telemetry"] = {
        "latency_p50_s": p50,
        "latency_p95_s": p95,
        "retry_waste_s": round(
            sum(float(h.get("sec") or 0.0) for r in results for h in (r.get("history") or [])),
            2,
        ),
        "total_credits": round(sum(float(r.get("credits") or 0.0) for r in results), 4),
        "total_cost_usd": round(sum(float(r.get("cost_usd") or 0.0) for r in results), 4),
        "total_tool_calls": sum(int(r.get("tool_calls") or 0) for r in results),
        "total_input_tokens": sum(int(r.get("input_tokens") or 0) for r in results),
        "total_output_tokens": sum(int(r.get("output_tokens") or 0) for r in results),
        "total_cache_read_tokens": sum(int(r.get("cache_read_tokens") or 0) for r in results),
        "by_bucket": by_bucket,
    }
    retry_runs = list(updated.get("retry_runs") or [])
    retry_runs.append({
        "ts": round(time.time(), 2),
        "retried": retry_summary.get("total", 0),
        "ok": retry_summary.get("ok", 0),
        "fail": retry_summary.get("fail", 0),
        "wall_s": retry_summary.get("wall_s", 0.0),
    })
    updated["retry_runs"] = retry_runs
    return updated


def cmd_retry(args: argparse.Namespace) -> None:
    prev_path = Path(os.path.expanduser(args.report))
    prev = json.loads(prev_path.read_text(encoding="utf-8"))
    failed_ids = {r["id"] for r in prev.get("results", []) if not r.get("ok")}
    if not failed_ids:
        print(f"All tasks in {prev_path} already succeeded; nothing to retry.")
        return
    snapshot = prev.get("tasks_snapshot") or []
    tasks = [dict(t) for t in snapshot if t.get("id") in failed_ids]
    if not tasks:
        print(f"Report {prev_path} has no tasks_snapshot for failed IDs: {sorted(failed_ids)}", file=sys.stderr)
        sys.exit(2)

    for t in tasks:
        if args.backend:
            t["backend"] = args.backend
            t["model"] = resolve_model(args.backend, args.model)
        elif args.model:
            t["model"] = resolve_model(t["backend"], args.model)
        if getattr(args, "model_pool", None):
            mp = parse_model_pool(args.model_pool, t["backend"])
            t["model_pool"] = [[b, m] for b, m in mp]
        if args.retries is not None:
            t["retries"] = args.retries
        if args.timeout is not None:
            t["timeout"] = args.timeout
        if args.idle_timeout is not None:
            t["idle_timeout"] = args.idle_timeout

    pool_strategy, bucket_max_tasks_map = _resolve_pool_defaults(
        getattr(args, "model_pool", None),
        getattr(args, "pool_strategy", None),
        getattr(args, "bucket_max_tasks", None),
    )
    out_report = Path(os.path.expanduser(args.out_report)) if args.out_report else prev_path.with_name(prev_path.stem + ".retry.json")
    log_dir = Path(os.path.expanduser(args.log_dir)) if args.log_dir else Path(prev.get("log_dir", "/tmp/agent_pool_logs"))
    summary = _execute_pool(
        tasks,
        concurrency=args.concurrency or int(prev.get("concurrency_final") or prev.get("concurrency_requested") or 10),
        stagger=args.stagger,
        backoff_base=args.backoff_base,
        backoff_max=args.backoff_max,
        inner_retries=args.inner_retries,
        adaptive=not args.no_adaptive,
        min_concurrency=args.min_concurrency,
        log_dir=log_dir,
        report_path=out_report,
        force=True,
        explicit_binaries={"kimi": args.kimi_bin, "qoder": args.qoder_bin},
        kimi_infinite_retry=not args.no_kimi_infinite_retry,
        retry_proxy=not args.no_retry_proxy,
        proxy_retry_delay_ms_default=getattr(args, "proxy_retry_delay_ms", 0) or 0,
        kimi_retry_proxy_providers=() if args.no_kimi_retry_proxy else parse_provider_list(args.kimi_retry_proxy_providers),
        proxy_retry_delay_ms=args.proxy_retry_delay_ms,
        proxy_retry_jitter_ms=args.proxy_retry_jitter_ms,
        proxy_retry_backoff_max_ms=args.proxy_retry_backoff_max_ms,
        bucket_limits_spec=args.bucket_limits,
        bucket_max_tasks_map=bucket_max_tasks_map,
        bucket_fail_threshold=args.bucket_fail_threshold,
        pool_strategy=pool_strategy,
        probe_up=args.probe_up,
        max_concurrency=args.max_concurrency,
        max_credits=args.max_credits,
        max_fail_rate=args.max_fail_rate,
        min_samples_for_abort=args.min_samples_for_abort,
    )
    if args.in_place:
        reconciled = reconcile_retry_report(prev, summary)
        atomic_write_text(prev_path, json.dumps(reconciled, ensure_ascii=False, indent=2) + "\n")
        print(
            f"[agent-pool] Reconciled retry results into {prev_path}: "
            f"OK={reconciled['ok']}/{reconciled['total']} FAIL={reconciled['fail']}",
            flush=True,
        )
    if summary["fail"] > 0:
        sys.exit(1)


def _is_pid_alive(pid: int) -> bool:
    if pid <= 0:
        return False
    try:
        os.kill(pid, 0)
        return True
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    except OSError:
        return False


def cmd_status(args: argparse.Namespace) -> None:
    report_path = Path(os.path.expanduser(args.report))
    if not report_path.is_file():
        print(f"Report file not found: {report_path}", file=sys.stderr)
        sys.exit(2)
    data = json.loads(report_path.read_text(encoding="utf-8"))
    if args.json:
        print(json.dumps(data, ensure_ascii=False, indent=2))
        return
    status = str(data.get("status", "done"))
    pid = data.get("pid")
    stale_note = ""
    if status == "running" and isinstance(pid, int) and not _is_pid_alive(pid):
        stale_note = f" [STALE: pid={pid} dead]"
    total = data.get("total", 0)
    done = data.get("done", data.get("ok", 0) + data.get("fail", 0))
    ok_n = data.get("ok", 0)
    skip_n = data.get("skipped", 0)
    fail_n = data.get("fail", 0)
    in_flight = data.get("in_flight") or []
    pending = data.get("pending", max(0, total - done - len(in_flight)))
    wall_s = data.get("wall_s", 0.0)
    eta_s = data.get("eta_s")
    tel = data.get("telemetry") or {}

    pct = (done / total * 100.0) if total else 0.0
    eta_str = f"  ETA={eta_s:.0f}s ({eta_s/60:.1f}m)" if isinstance(eta_s, (int, float)) else ""
    print(f"Status: {status.upper()}{stale_note}  Progress: {done}/{total} ({pct:.1f}%)  Wall: {wall_s:.1f}s{eta_str}")
    if data.get("aborted_reason"):
        print(f"  Aborted: {data['aborted_reason']}")
    print(f"  OK={ok_n} (skip={skip_n})  FAIL={fail_n}  IN_FLIGHT={len(in_flight)}  PENDING={pending}")
    if data.get("bucket_limits"):
        print(f"  Buckets: {json.dumps(data['bucket_limits'])}")
    bstates = data.get("bucket_states") or {}
    if bstates:
        notes = []
        for bk, bs in bstates.items():
            if bs.get("disabled"):
                notes.append(f"{bk}=TRIPPED({bs.get('disabled_reason')})")
            elif bs.get("max_tasks") is not None:
                tag = "CAPPED" if bs.get("capped") else "cap"
                notes.append(f"{bk}={tag}({bs.get('tasks_dispatched', 0)}/{bs.get('max_tasks')})")
        if notes:
            print(f"  BucketStates: {'; '.join(notes)}")
    rps = data.get("retry_proxies") or {}
    if rps:
        for pname, rp in rps.items():
            if rp.get("enabled"):
                tok_part = (
                    f" tok={rp.get('input_tokens', 0)}/{rp.get('output_tokens', 0)}"
                    if (rp.get("input_tokens") or rp.get("output_tokens"))
                    else ""
                )
                q_part = (
                    f" quota_failfast={rp.get('responses_quota_exhausted', 0)}"
                    if rp.get("responses_quota_exhausted")
                    else ""
                )
                print(
                    f"  RetryProxy[{pname}]: reqs={rp.get('requests', 0)} attempts={rp.get('upstream_attempts', 0)} "
                    f"retries={rp.get('retries_total', 0)} (429={rp.get('retries_429', 0)}, "
                    f"5xx={rp.get('retries_5xx', 0)}, net={rp.get('retries_net', 0)}) "
                    f"delay={rp.get('retry_delay_ms', 0)}ms jitter={rp.get('retry_jitter_ms', 0)}ms "
                    f"backoff_max={rp.get('retry_backoff_max_ms', 0)}ms{q_part}{tok_part}"
                )
    else:
        bp = data.get("retry_proxy") or {}
        if bp.get("enabled"):
            print(
                f"  RetryProxy: reqs={bp.get('requests', 0)} attempts={bp.get('upstream_attempts', 0)} "
                f"retries={bp.get('retries_total', 0)} (429={bp.get('retries_429', 0)}, "
                f"5xx={bp.get('retries_5xx', 0)}, net={bp.get('retries_net', 0)}) "
                f"delay={bp.get('retry_delay_ms', 0)}ms"
            )
    if tel:
        print(
            f"  Telemetry: p50={tel.get('latency_p50_s', 0)}s  p95={tel.get('latency_p95_s', 0)}s  "
            f"retry_waste={tel.get('retry_waste_s', 0)}s  tools={tel.get('total_tool_calls', 0)}  "
            f"tokens={tel.get('total_input_tokens', 0)}/{tel.get('total_output_tokens', 0)} "
            f"(cache={tel.get('total_cache_read_tokens', 0)})  "
            f"credits={tel.get('total_credits', 0)}  cost=${tel.get('total_cost_usd', 0)}"
        )
    if data.get("error_breakdown"):
        print(f"  Errors: {json.dumps(data['error_breakdown'])}")
    if in_flight:
        print(f"  Active workers ({len(in_flight)}):")
        for w in in_flight[: args.top]:
            print(
                f"    {w['id']:18s} {w['backend']}/{w['model']} att={w['attempt']} "
                f"elapsed={w['elapsed_s']:5.1f}s idle={w['idle_s']:4.1f}s bytes={w['bytes_seen']}"
            )


_PRIORITY_RANK = {
    "p0": 0,
    "critical": 0,
    "blocker": 0,
    "p1": 1,
    "high": 1,
    "p2": 2,
    "medium": 2,
    "p3": 3,
    "low": 3,
}


def _priority_rank(item: dict[str, Any]) -> int:
    val = str(item.get("priority") or item.get("severity") or "").strip().lower()
    return _PRIORITY_RANK.get(val, 99)


def _norm_file_list(item: dict[str, Any]) -> list[str]:
    files = (
        item.get("files")
        or item.get("verified_files")
        or ([item["file"]] if item.get("file") else [])
    )
    if isinstance(files, str):
        files = [files]
    out: list[str] = []
    if isinstance(files, list):
        for fp in files:
            if isinstance(fp, str) and fp.strip():
                base = fp.split(":", 1)[0].strip().replace("\\", "/")
                while base.startswith("./"):
                    base = base[2:]
                if base:
                    out.append(base)
    return sorted(set(out))


def _dedup_fingerprint(item: dict[str, Any], dedup_keys: list[str] | None = None) -> str:
    if dedup_keys:
        parts: list[Any] = []
        for k in dedup_keys:
            if k in ("files", "file"):
                parts.append(_norm_file_list(item))
            else:
                v = item.get(k)
                if isinstance(v, str):
                    parts.append(" ".join(v.strip().lower().split()))
                else:
                    parts.append(v)
        raw = json.dumps(parts, ensure_ascii=False, sort_keys=True)
        return hashlib.sha256(raw.encode("utf-8")).hexdigest()[:24]

    files = _norm_file_list(item)
    cat = str(item.get("category") or item.get("rule") or item.get("kind") or "").strip().lower()
    text_src = str(item.get("title") or item.get("summary") or item.get("problem") or "").strip().lower()
    tokens = re.findall(r"[a-z0-9_]+|[\u4e00-\u9fff]+", text_src)
    sig_tokens = " ".join(tokens[:12]) if files else " ".join(tokens[:24])
    if files or cat or sig_tokens:
        raw = json.dumps([files, cat, sig_tokens], ensure_ascii=False)
        return hashlib.sha256(raw.encode("utf-8")).hexdigest()[:24]
    cleaned = {k: v for k, v in item.items() if not str(k).startswith("_")}
    raw = json.dumps(cleaned, ensure_ascii=False, sort_keys=True)
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()[:24]


# ---------------------------------------------------------------------------
# Organizational memory & skill compounding store (v2.4.0)
# ---------------------------------------------------------------------------

DEFAULT_MEMORY_STORE = Path.home() / ".config" / "agent-pool" / "memory.jsonl"

_FP_VERDICTS = frozenset({
    "false_positive",
    "falsified",
    "refuted",
    "not_a_bug",
    "invalid",
    "rejected",
    "non_issue",
})
_CONFIRMED_VERDICTS = frozenset({
    "confirmed",
    "verified",
    "true_positive",
    "real",
    "valid",
    "accepted",
})
_DOWNGRADED_VERDICTS = frozenset({"downgraded"})


def load_memory_store(path: Path) -> list[dict[str, Any]]:
    if not path.is_file():
        return []
    records: list[dict[str, Any]] = []
    for line in path.read_text(encoding="utf-8").splitlines():
        s = line.strip()
        if not s:
            continue
        try:
            obj = json.loads(s)
        except json.JSONDecodeError:
            continue
        if isinstance(obj, dict) and obj.get("kind") and obj.get("fingerprint"):
            records.append(obj)
    return records


def save_memory_store(path: Path, records: list[dict[str, Any]]) -> None:
    ordered = sorted(
        records,
        key=lambda r: (str(r.get("kind") or ""), str(r.get("repo") or ""), str(r.get("fingerprint") or "")),
    )
    lines = [json.dumps(r, ensure_ascii=False) for r in ordered]
    content = ("\n".join(lines) + "\n") if lines else ""
    atomic_write_text(path, content)


def _git_head_sha(cwd: str | None) -> str | None:
    if not cwd or not os.path.isdir(cwd):
        return None
    try:
        proc = subprocess.run(
            ["git", "-C", cwd, "rev-parse", "HEAD"],
            capture_output=True,
            text=True,
            timeout=10,
        )
        if proc.returncode == 0 and proc.stdout.strip():
            return proc.stdout.strip()
    except Exception:
        pass
    return None


def _git_files_changed_since(repo_dir: str, commit_sha: str, rel_paths: list[str]) -> bool | None:
    """Return True if any rel_path changed since commit_sha (including working tree), False if unchanged, None if unverifiable."""
    if not repo_dir or not commit_sha or not rel_paths or not os.path.isdir(repo_dir):
        return None
    try:
        chk = subprocess.run(
            ["git", "-C", repo_dir, "cat-file", "-e", f"{commit_sha}^{{commit}}"],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            timeout=10,
        )
        if chk.returncode != 0:
            return None
        diff_proc = subprocess.run(
            ["git", "-C", repo_dir, "diff", "--quiet", f"{commit_sha}..HEAD", "--", *rel_paths],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            timeout=15,
        )
        if diff_proc.returncode != 0:
            return True
        st_proc = subprocess.run(
            ["git", "-C", repo_dir, "status", "--porcelain", "--", *rel_paths],
            capture_output=True,
            text=True,
            timeout=15,
        )
        if st_proc.returncode == 0 and st_proc.stdout.strip():
            return True
        return False
    except Exception:
        return None


def _tokenize_text(text: str) -> set[str]:
    return set(re.findall(r"[a-z0-9_]+|[\u4e00-\u9fff]+", (text or "").lower()))


def _infer_repo_name(cwd: str | None) -> str:
    if not cwd:
        return ""
    root = _git_repo_root(cwd)
    return Path(root).name if root else Path(cwd).name


def _upsert_memory_record(
    index: dict[tuple[str, str], dict[str, Any]],
    rec: dict[str, Any],
) -> bool:
    """Upsert record into (kind, fingerprint) index. Returns True if newly added, False if updated."""
    key = (str(rec["kind"]), str(rec["fingerprint"]))
    now = round(time.time(), 2)
    existing = index.get(key)
    if existing is None:
        rec = dict(rec)
        rec.setdefault("created_at", now)
        rec["updated_at"] = now
        rec.setdefault("seen_count", 1)
        index[key] = rec
        return True

    existing["updated_at"] = now
    existing["seen_count"] = int(existing.get("seen_count") or 1) + 1
    merged_files = sorted(set(existing.get("files") or []) | set(rec.get("files") or []))
    if merged_files:
        existing["files"] = merged_files
    src_ids = list(existing.get("source_ids") or [])
    for sid in rec.get("source_ids") or []:
        if sid and sid not in src_ids:
            src_ids.append(sid)
    if src_ids:
        existing["source_ids"] = src_ids[:20]
    if rec.get("commit_sha"):
        existing["commit_sha"] = rec["commit_sha"]
    if rec.get("repo") and not existing.get("repo"):
        existing["repo"] = rec["repo"]
    if rec.get("category") and not existing.get("category"):
        existing["category"] = rec["category"]
    if len(str(rec.get("reason") or "")) > len(str(existing.get("reason") or "")):
        existing["reason"] = rec["reason"]
    if len(str(rec.get("fix_pattern") or "")) > len(str(existing.get("fix_pattern") or "")):
        existing["fix_pattern"] = rec["fix_pattern"]
    if rec.get("priority") and _priority_rank({"priority": rec["priority"]}) < _priority_rank({"priority": existing.get("priority", "")}):
        existing["priority"] = rec["priority"]
    return False


def ingest_verdicts_to_memory(
    items: list[dict[str, Any]],
    existing_records: list[dict[str, Any]],
    *,
    repo: str | None = None,
    commit_sha: str | None = None,
    include_confirmed: bool = True,
    include_downgraded: bool = False,
) -> tuple[list[dict[str, Any]], dict[str, int]]:
    """Harvest false_positive & confirmed_pattern memory records from adversarial verification outputs."""
    index: dict[tuple[str, str], dict[str, Any]] = {
        (str(r["kind"]), str(r["fingerprint"])): dict(r)
        for r in existing_records
        if r.get("kind") and r.get("fingerprint")
    }
    stats = {"added": 0, "updated": 0, "skipped": 0, "false_positive": 0, "confirmed_pattern": 0}

    for item in items:
        if not isinstance(item, dict):
            stats["skipped"] += 1
            continue
        verdict_raw = str(item.get("verdict") or item.get("status") or item.get("result") or "").strip().lower()
        if verdict_raw in _FP_VERDICTS:
            kind = "false_positive"
        elif include_confirmed and verdict_raw in _CONFIRMED_VERDICTS:
            kind = "confirmed_pattern"
        elif include_downgraded and verdict_raw in _DOWNGRADED_VERDICTS:
            kind = "confirmed_pattern"
        else:
            stats["skipped"] += 1
            continue

        files = _norm_file_list(item)
        repo_val = str(item.get("repo") or repo or "").strip()
        category = str(item.get("category") or item.get("rule") or item.get("track") or "").strip()
        priority = str(
            item.get("verified_priority")
            or item.get("adjusted_priority")
            or item.get("priority")
            or item.get("original_priority")
            or ""
        ).strip()
        summary = str(item.get("problem") or item.get("title") or item.get("summary") or "").strip()[:300]
        reason = str(
            item.get("verification_note")
            or item.get("refutation_or_proof")
            or item.get("reason")
            or item.get("evidence")
            or ""
        ).strip()[:500]
        fix_pattern = str(
            item.get("fix_plan")
            or item.get("actionable_fix")
            or item.get("recommendation")
            or ""
        ).strip()[:400]
        src_id = str(item.get("id") or item.get("finding_id") or "").strip()
        fp = _dedup_fingerprint(item)
        rec: dict[str, Any] = {
            "kind": kind,
            "fingerprint": fp,
            "repo": repo_val,
            "files": files,
            "category": category,
            "priority": priority,
            "summary": summary,
            "reason": reason,
            "fix_pattern": fix_pattern,
            "source_ids": [src_id] if src_id else [],
            "commit_sha": str(item.get("commit_sha") or commit_sha or "").strip(),
        }
        is_new = _upsert_memory_record(index, rec)
        stats["added" if is_new else "updated"] += 1
        stats[kind] += 1

    return list(index.values()), stats


def ingest_report_pitfalls_to_memory(
    report: dict[str, Any],
    existing_records: list[dict[str, Any]],
    *,
    repo: str | None = None,
    commit_sha: str | None = None,
) -> tuple[list[dict[str, Any]], dict[str, int]]:
    """Harvest recurring VERIFY_FAILED / SCOPE_VIOLATION / ANTI_CHEAT_VIOLATION pitfalls from a pool report."""
    index: dict[tuple[str, str], dict[str, Any]] = {
        (str(r["kind"]), str(r["fingerprint"])): dict(r)
        for r in existing_records
        if r.get("kind") and r.get("fingerprint")
    }
    snap_by_id = {
        str(t.get("id")): t
        for t in (report.get("tasks_snapshot") or [])
        if isinstance(t, dict) and t.get("id") is not None
    }
    pitfall_kinds = {"VERIFY_FAILED", "SCOPE_VIOLATION", "ANTI_CHEAT_VIOLATION"}
    stats = {"added": 0, "updated": 0, "skipped": 0, "pitfall": 0}

    for r in report.get("results", []):
        if not isinstance(r, dict):
            continue
        tid = str(r.get("id") or "")
        task_snap = snap_by_id.get(tid) or {}
        err_kind = str(r.get("error_kind") or "")
        hist_pitfalls = [h for h in (r.get("history") or []) if str(h.get("kind") or "") in pitfall_kinds]
        if err_kind not in pitfall_kinds and not hist_pitfalls:
            stats["skipped"] += 1
            continue

        chosen_kind = err_kind if err_kind in pitfall_kinds else str(hist_pitfalls[-1].get("kind"))
        files = sorted(
            set(_norm_file_list({"files": r.get("changed_files") or []}))
            | set(_norm_file_list({"files": task_snap.get("allowed_paths") or []}))
        )
        repo_val = str(repo or _infer_repo_name(task_snap.get("cwd")) or "").strip()
        err_detail = str(r.get("error") or "").strip()[:400]
        if not err_detail and hist_pitfalls:
            err_detail = f"Triggered {chosen_kind} during task {tid}"
        fp_src = {"files": files, "category": chosen_kind, "title": err_detail[:160]}
        rec: dict[str, Any] = {
            "kind": "pitfall",
            "fingerprint": _dedup_fingerprint(fp_src),
            "repo": repo_val,
            "files": files,
            "category": chosen_kind,
            "priority": "P1",
            "summary": f"{chosen_kind} on {tid}" + (f" ({', '.join(files[:3])})" if files else ""),
            "reason": err_detail,
            "fix_pattern": "Verify scope boundaries, avoid weakening tests/linters, and satisfy verify_cmd cleanly.",
            "source_ids": [tid] if tid else [],
            "commit_sha": str(commit_sha or "").strip(),
        }
        is_new = _upsert_memory_record(index, rec)
        stats["added" if is_new else "updated"] += 1
        stats["pitfall"] += 1

    return list(index.values()), stats


def _extract_path_hints(text: str) -> list[str]:
    if not text:
        return []
    matches = re.findall(r"(?:[A-Za-z0-9_.-]+/)+[A-Za-z0-9_.-]+(?:\.[A-Za-z0-9]+)?", text)
    return sorted({_normalize_rel_path(m.split(":", 1)[0]) for m in matches if len(m) >= 4})[:60]


def query_memory(
    records: list[dict[str, Any]],
    *,
    repo: str | None = None,
    paths: list[str] | None = None,
    prompt_text: str | None = None,
    kinds: set[str] | None = None,
    limit: int = 8,
) -> list[dict[str, Any]]:
    """Retrieve the most relevant memory records for a target repo, path set, and/or prompt."""
    target_repo = (repo or "").strip().lower()
    target_paths = [_normalize_rel_path(p) for p in (paths or []) if p and p.strip()]
    prompt_paths = _extract_path_hints(prompt_text or "")
    all_target_paths = sorted(set(target_paths + prompt_paths))
    target_dirs: set[str] = set()
    for tp in all_target_paths:
        parts = tp.split("/")
        for i in range(1, len(parts)):
            target_dirs.add("/".join(parts[:i]))
    prompt_lower = (prompt_text or "").lower()

    scored: list[tuple[float, dict[str, Any]]] = []
    for rec in records:
        r_kind = str(rec.get("kind") or "")
        if kinds and r_kind not in kinds:
            continue
        r_repo = str(rec.get("repo") or "").strip().lower()
        if target_repo and r_repo and r_repo != target_repo:
            continue

        score = 0.0
        if target_repo and r_repo == target_repo:
            score += 3.0

        r_files = [_normalize_rel_path(f) for f in (rec.get("files") or []) if f]
        for rf in r_files:
            if rf in all_target_paths:
                score += 12.0
            elif target_paths and match_path_patterns(rf, target_paths):
                score += 10.0
            elif prompt_lower and rf.lower() in prompt_lower:
                score += 8.0
            else:
                parts = rf.split("/")
                for depth in range(len(parts) - 1, 0, -1):
                    prefix = "/".join(parts[:depth])
                    if prefix in target_dirs:
                        score += 2.0 + min(depth, 3)
                        break

        if score == 0.0 and not all_target_paths and not target_repo:
            score = 1.0
        elif score == 0.0:
            continue

        # Favor false_positive & pitfall slightly for prompt hygiene, plus high-frequency patterns
        if r_kind == "false_positive":
            score += 1.5
        elif r_kind == "pitfall":
            score += 1.2
        elif _priority_rank({"priority": rec.get("priority", "")}) == 0:
            score += 1.0
        score += min(3.0, float(int(rec.get("seen_count") or 1) - 1) * 0.5)
        scored.append((score, rec))

    scored.sort(key=lambda x: (-x[0], -int(x[1].get("seen_count") or 1), str(x[1].get("fingerprint") or "")))
    return [r for _s, r in scored[: max(1, limit)]]


def render_memory_prompt_block(records: list[dict[str, Any]], *, max_chars: int = 2400) -> str:
    if not records:
        return ""
    fps = [r for r in records if r.get("kind") == "false_positive"]
    confirmed = [r for r in records if r.get("kind") == "confirmed_pattern"]
    pitfalls = [r for r in records if r.get("kind") == "pitfall"]

    lines: list[str] = ["<organizational_memory>"]
    if fps:
        lines.append("Known Non-Issues / Falsified False Positives (do NOT re-report unless code changed):")
        for r in fps:
            f_str = ", ".join((r.get("files") or [])[:3]) or "<general>"
            cat = r.get("category") or "fp"
            why = (r.get("reason") or r.get("summary") or "").replace("\n", " ").strip()[:220]
            lines.append(f"- [{cat}] {f_str}: {why}")
    if confirmed:
        lines.append("Recurring Confirmed Bug Patterns & Verified Fixes (check for similar defects):")
        for r in confirmed:
            f_str = ", ".join((r.get("files") or [])[:2]) or "<general>"
            cat = r.get("category") or "bug"
            prob = (r.get("summary") or "").replace("\n", " ").strip()[:160]
            fix = (r.get("fix_pattern") or "").replace("\n", " ").strip()[:160]
            suffix = f" | Fix: {fix}" if fix else ""
            lines.append(f"- [{r.get('priority') or 'BUG'}/{cat}] {f_str}: {prob}{suffix}")
    if pitfalls:
        lines.append("Known Execution / Verification Pitfalls:")
        for r in pitfalls:
            cat = r.get("category") or "pitfall"
            why = (r.get("reason") or r.get("summary") or "").replace("\n", " ").strip()[:200]
            lines.append(f"- [{cat}] {why}")
    lines.append("</organizational_memory>")
    block = "\n".join(lines)
    if len(block) > max_chars:
        block = block[: max_chars - 30].rstrip() + "\n...(truncated)...\n</organizational_memory>"
    return block


def match_known_fp(
    item: dict[str, Any],
    fp_records: list[dict[str, Any]],
    *,
    repo_dir: str | None = None,
    git_cache: dict[tuple[str, tuple[str, ...]], bool | None] | None = None,
) -> tuple[dict[str, Any] | None, str]:
    """Match a candidate finding against false_positive memory records.

    Returns (matched_record_or_None, freshness_status) where freshness_status is one of:
    'none', 'fresh', 'stale', 'unverified_fresh'.
    """
    if not fp_records:
        return None, "none"
    cand_fp = _dedup_fingerprint(item)
    cand_id = str(item.get("id") or item.get("finding_id") or "").strip()
    cand_files = set(_norm_file_list(item))
    cand_cat = str(item.get("category") or item.get("rule") or item.get("kind") or "").strip().lower()
    cand_tokens = _tokenize_text(str(item.get("problem") or item.get("title") or item.get("summary") or ""))

    matched: dict[str, Any] | None = None
    for rec in fp_records:
        if rec.get("fingerprint") == cand_fp:
            matched = rec
            break
        if cand_id and cand_id in (rec.get("source_ids") or []):
            matched = rec
            break
        rec_files = set(rec.get("files") or [])
        rec_cat = str(rec.get("category") or "").strip().lower()
        if cand_files and rec_files and cand_files == rec_files and (not cand_cat or not rec_cat or cand_cat == rec_cat):
            rec_tokens = _tokenize_text(str(rec.get("summary") or ""))
            if cand_tokens and rec_tokens:
                overlap = len(cand_tokens & rec_tokens) / max(1, len(cand_tokens | rec_tokens))
                if overlap >= 0.5:
                    matched = rec
                    break

    if matched is None:
        return None, "none"

    sha = str(matched.get("commit_sha") or "").strip()
    check_files = sorted(cand_files or set(matched.get("files") or []))
    if repo_dir and sha and check_files:
        cache_key = (sha, tuple(check_files))
        if git_cache is not None and cache_key in git_cache:
            changed = git_cache[cache_key]
        else:
            changed = _git_files_changed_since(repo_dir, sha, check_files)
            if git_cache is not None:
                git_cache[cache_key] = changed
        if changed is True:
            return matched, "stale"
        if changed is False:
            return matched, "fresh"
    return matched, "unverified_fresh"


def generate_memory_digest(
    records: list[dict[str, Any]],
    *,
    repo: str | None = None,
    min_pattern_count: int = 2,
    agents_md_snippet: bool = False,
) -> str:
    """Synthesize organizational memory into actionable Markdown: Known Non-Issues, Evaluator/Lint candidates, and optional AGENTS.md snippet."""
    target_repo = (repo or "").strip().lower()
    filtered = [
        r for r in records
        if not target_repo or str(r.get("repo") or "").strip().lower() == target_repo
    ]
    fps = [r for r in filtered if r.get("kind") == "false_positive"]
    confirmed = [r for r in filtered if r.get("kind") == "confirmed_pattern"]
    pitfalls = [r for r in filtered if r.get("kind") == "pitfall"]

    by_repo: collections.Counter[str] = collections.Counter(str(r.get("repo") or "<unspecified>") for r in filtered)
    lines: list[str] = [
        f"# Agent-Pool Organizational Memory Digest{f' ({repo})' if repo else ''}",
        "",
        f"- Total records: **{len(filtered)}** (`false_positive={len(fps)}`, `confirmed_pattern={len(confirmed)}`, `pitfall={len(pitfalls)}`)",
        f"- Repos: {', '.join(f'`{k}` ({v})' for k, v in by_repo.most_common(10)) or 'none'}",
        "",
    ]

    # 1. Recurring Confirmed Patterns -> Deterministic Evaluator / Lint Rule Candidates
    cat_groups: dict[tuple[str, str], list[dict[str, Any]]] = collections.defaultdict(list)
    for r in confirmed:
        k = (str(r.get("repo") or "<general>"), str(r.get("category") or "uncategorized"))
        cat_groups[k].append(r)
    ranked_cats = sorted(
        [(k, v) for k, v in cat_groups.items() if len(v) >= max(1, min_pattern_count)],
        key=lambda kv: (-len(kv[1]), kv[0]),
    )
    lines.append("## 1. Deterministic Evaluator / Lint Rule Candidates (Recurring Confirmed Bugs)")
    lines.append("")
    if ranked_cats:
        for (rep_name, cat), group in ranked_cats[:15]:
            p0_n = sum(1 for x in group if _priority_rank({"priority": x.get("priority", "")}) == 0)
            sample_files = sorted({f for x in group for f in (x.get("files") or [])})[:4]
            sample_fix = next((str(x.get("fix_pattern") or "").strip() for x in group if x.get("fix_pattern")), "")
            lines.append(f"- **`{rep_name}` / `{cat}`** — {len(group)} confirmed ({p0_n} P0/critical)")
            if sample_files:
                lines.append(f"  - Hotspot files: {', '.join(f'`{f}`' for f in sample_files)}")
            if sample_fix:
                lines.append(f"  - Verified fix pattern: {sample_fix.replace(chr(10), ' ')[:220]}")
    else:
        lines.append(f"_No confirmed categories met threshold `min_pattern_count >= {min_pattern_count}`._")
    lines.append("")

    # 2. Known Non-Issues / Falsified False Positives
    lines.append("## 2. Known Non-Issues (Falsified False Positives)")
    lines.append("")
    if fps:
        fp_sorted = sorted(fps, key=lambda r: (-int(r.get("seen_count") or 1), str(r.get("repo") or ""), str(r.get("category") or "")))
        for r in fp_sorted[:25]:
            rep_name = r.get("repo") or "<general>"
            cat = r.get("category") or "fp"
            f_str = ", ".join((r.get("files") or [])[:3]) or "<general>"
            why = (r.get("reason") or r.get("summary") or "").replace("\n", " ").strip()[:240]
            lines.append(f"- **`{rep_name}` / `{cat}`** (`{f_str}`, seen={r.get('seen_count', 1)}x): {why}")
    else:
        lines.append("_No false positives recorded yet._")
    lines.append("")

    # 3. Execution & Gate Pitfalls
    if pitfalls:
        lines.append("## 3. Execution & Verification Gate Pitfalls")
        lines.append("")
        for r in sorted(pitfalls, key=lambda x: -int(x.get("seen_count") or 1))[:15]:
            rep_name = r.get("repo") or "<general>"
            cat = r.get("category") or "pitfall"
            why = (r.get("reason") or r.get("summary") or "").replace("\n", " ").strip()[:240]
            lines.append(f"- **`{rep_name}` / `{cat}`** (seen={r.get('seen_count', 1)}x): {why}")
        lines.append("")

    # 4. Optional AGENTS.md / Skill pasteable snippet
    if agents_md_snippet:
        lines.append("## 4. Pasteable `AGENTS.md` / Skill Rules Snippet")
        lines.append("")
        lines.append("```markdown")
        lines.append("### Learned Audit Guardrails & Known Non-Issues")
        lines.append("")
        for r in fps[:10]:
            f_str = ", ".join((r.get("files") or [])[:2]) or "general"
            why = (r.get("reason") or r.get("summary") or "").replace("\n", " ").strip()[:180]
            lines.append(f"- **Non-issue (`{f_str}`)**: {why}")
        for (rep_name, cat), group in ranked_cats[:8]:
            sample_fix = next((str(x.get("fix_pattern") or "").strip() for x in group if x.get("fix_pattern")), "")
            fix_s = f" — {sample_fix.replace(chr(10), ' ')[:150]}" if sample_fix else ""
            lines.append(f"- **Recurring invariant (`{cat}`, {len(group)}x in `{rep_name}`)**: check explicitly{fix_s}")
        lines.append("```")
        lines.append("")

    return "\n".join(lines)


def merge_report_outputs(
    report: dict[str, Any] | list[dict[str, Any]],
    *,
    inject_meta: bool = True,
    dedup: bool = False,
    dedup_keys: list[str] | None = None,
    memory_records: list[dict[str, Any]] | None = None,
    suppress_known_fp: bool = False,
    repo_dir: str | None = None,
    suppressed_collector: list[Any] | None = None,
) -> tuple[list[Any], dict[str, Any]]:
    """Collect and merge JSON outputs from one or more pool reports (later reports override by task_id)."""
    reports = report if isinstance(report, list) else [report]
    results_by_id: dict[str, dict[str, Any]] = {}
    for rep in reports:
        for r in rep.get("results", []):
            if isinstance(r, dict) and r.get("id") is not None:
                results_by_id[str(r["id"])] = r
    effective_results = [results_by_id[k] for k in sorted(results_by_id)]

    raw_merged: list[Any] = []
    per_task_counts: list[int] = []
    missing_or_invalid: list[str] = []

    for r in effective_results:
        if not r.get("ok"):
            continue
        p = Path(str(r.get("out") or ""))
        if not p.is_file():
            missing_or_invalid.append(r["id"])
            continue
        try:
            obj = json.loads(p.read_text(encoding="utf-8"))
        except Exception:
            missing_or_invalid.append(r["id"])
            continue
        items = obj if isinstance(obj, list) else [obj]
        per_task_counts.append(len(items))
        for item in items:
            if isinstance(item, dict):
                out_item = dict(item)
                if inject_meta:
                    out_item.setdefault("_task_id", r["id"])
                    out_item.setdefault("_backend", r.get("backend"))
                    out_item.setdefault("_model", r.get("model"))
                raw_merged.append(out_item)
            else:
                raw_merged.append(item)

    raw_count = len(raw_merged)
    if dedup:
        deduped: list[Any] = []
        fp_index: dict[str, int] = {}
        for item in raw_merged:
            if not isinstance(item, dict):
                deduped.append(item)
                continue
            fp = _dedup_fingerprint(item, dedup_keys)
            src_tid = item.get("_task_id")
            if fp not in fp_index:
                rep_item = dict(item)
                if inject_meta:
                    rep_item["_duplicate_count"] = 1
                    rep_item["_sources"] = [src_tid] if src_tid else []
                fp_index[fp] = len(deduped)
                deduped.append(rep_item)
            else:
                idx = fp_index[fp]
                existing = deduped[idx]
                prev_cnt = int(existing.get("_duplicate_count", 1))
                prev_srcs = list(existing.get("_sources") or [])
                if src_tid and src_tid not in prev_srcs:
                    prev_srcs.append(src_tid)
                # Prefer higher-priority representative when collapsing duplicates
                if _priority_rank(item) < _priority_rank(existing):
                    existing = dict(item)
                if inject_meta:
                    existing["_duplicate_count"] = prev_cnt + 1
                    existing["_sources"] = prev_srcs
                deduped[idx] = existing
        merged = deduped
    else:
        merged = raw_merged

    duplicates_removed = raw_count - len(merged)

    known_fp_matched = 0
    known_fp_suppressed = 0
    known_fp_stale = 0
    if memory_records:
        fp_records = [r for r in memory_records if r.get("kind") == "false_positive"]
        git_cache: dict[tuple[str, tuple[str, ...]], bool | None] = {}
        kept: list[Any] = []
        for item in merged:
            if not isinstance(item, dict) or not fp_records:
                kept.append(item)
                continue
            rec, freshness = match_known_fp(item, fp_records, repo_dir=repo_dir, git_cache=git_cache)
            if rec is None:
                kept.append(item)
                continue
            if freshness == "stale":
                known_fp_stale += 1
                if inject_meta:
                    item = dict(item)
                    item["_memory_match"] = "stale_fp_file_changed"
                    item["_known_fp_fingerprint"] = rec.get("fingerprint")
                kept.append(item)
                continue
            known_fp_matched += 1
            annotated = dict(item)
            if inject_meta:
                annotated["_known_fp"] = True
                annotated["_known_fp_freshness"] = freshness
                annotated["_known_fp_fingerprint"] = rec.get("fingerprint")
                annotated["_known_fp_reason"] = str(rec.get("reason") or rec.get("summary") or "")[:300]
            if suppress_known_fp:
                known_fp_suppressed += 1
                if suppressed_collector is not None:
                    suppressed_collector.append(annotated)
            else:
                kept.append(annotated)
        merged = kept

    by_priority: collections.Counter[str] = collections.Counter()
    by_category: collections.Counter[str] = collections.Counter()
    by_decision: collections.Counter[str] = collections.Counter()
    file_refs: collections.Counter[str] = collections.Counter()
    for item in merged:
        if not isinstance(item, dict):
            continue
        if "priority" in item:
            by_priority[str(item["priority"])] += 1
        if "category" in item:
            by_category[str(item["category"])] += 1
        if "needs_decision" in item:
            by_decision[str(bool(item["needs_decision"]))] += 1
        for fp_norm in _norm_file_list(item):
            file_refs[fp_norm] += 1

    sorted_counts = sorted(per_task_counts)
    stats = {
        "reports_merged": len(reports),
        "tasks_merged": len(per_task_counts),
        "tasks_missing_or_invalid": missing_or_invalid,
        "raw_items": raw_count,
        "total_items": len(merged),
        "duplicates_removed": duplicates_removed,
        "known_fp_matched": known_fp_matched,
        "known_fp_suppressed": known_fp_suppressed,
        "known_fp_stale": known_fp_stale,
        "items_per_task": {
            "min": sorted_counts[0] if sorted_counts else 0,
            "median": sorted_counts[len(sorted_counts) // 2] if sorted_counts else 0,
            "max": sorted_counts[-1] if sorted_counts else 0,
        },
        "by_priority": dict(by_priority),
        "by_category": dict(by_category),
        "by_needs_decision": dict(by_decision),
        "top_hotspot_files": [{"file": k, "count": v} for k, v in file_refs.most_common(15)],
    }
    return merged, stats


def cmd_merge(args: argparse.Namespace) -> None:
    report_paths = [Path(os.path.expanduser(rp)) for rp in (args.report or [])]
    reports: list[dict[str, Any]] = []
    for rp in report_paths:
        if not rp.is_file():
            print(f"Report file not found: {rp}", file=sys.stderr)
            sys.exit(2)
        reports.append(json.loads(rp.read_text(encoding="utf-8")))
    dedup_keys = [k.strip() for k in (args.dedup_keys or "").split(",") if k.strip()] or None
    mem_records: list[dict[str, Any]] | None = None
    if getattr(args, "memory", None):
        mem_records = load_memory_store(Path(os.path.expanduser(args.memory)))
    suppressed_items: list[Any] = []
    merged, stats = merge_report_outputs(
        reports,
        inject_meta=not args.no_meta,
        dedup=bool(args.dedup or dedup_keys),
        dedup_keys=dedup_keys,
        memory_records=mem_records,
        suppress_known_fp=bool(getattr(args, "suppress_known_fp", False)),
        repo_dir=os.path.expanduser(args.repo_dir) if getattr(args, "repo_dir", None) else None,
        suppressed_collector=suppressed_items,
    )
    if args.out:
        out_path = Path(os.path.expanduser(args.out))
        atomic_write_text(out_path, json.dumps(merged, ensure_ascii=False, indent=2) + "\n")
        dedup_note = f" (deduped from {stats['raw_items']}, removed {stats['duplicates_removed']})" if stats["duplicates_removed"] else ""
        fp_note = f" (suppressed {stats['known_fp_suppressed']} known FPs)" if stats["known_fp_suppressed"] else ""
        print(f"Merged {stats['total_items']} items{dedup_note}{fp_note} from {stats['tasks_merged']} tasks ({stats['reports_merged']} reports) -> {out_path}")
    if getattr(args, "suppressed_out", None):
        sup_path = Path(os.path.expanduser(args.suppressed_out))
        atomic_write_text(sup_path, json.dumps(suppressed_items, ensure_ascii=False, indent=2) + "\n")
        print(f"Wrote {len(suppressed_items)} suppressed known-FP items -> {sup_path}")
    if args.stats_out:
        sp = Path(os.path.expanduser(args.stats_out))
        atomic_write_text(sp, json.dumps(stats, ensure_ascii=False, indent=2) + "\n")
    if args.json:
        print(json.dumps(stats, ensure_ascii=False, indent=2))
        return
    print(f"Items/task: {stats['items_per_task']}")
    if stats["duplicates_removed"]:
        print(f"Dedup: raw={stats['raw_items']} -> unique={stats['total_items']} (removed={stats['duplicates_removed']})")
    if stats["known_fp_matched"] or stats["known_fp_stale"]:
        print(
            f"Memory FP check: matched={stats['known_fp_matched']} "
            f"suppressed={stats['known_fp_suppressed']} stale_file_changed={stats['known_fp_stale']}"
        )
    if stats["by_priority"]:
        print(f"By priority: {stats['by_priority']}")
    if stats["by_category"]:
        print(f"By category: {stats['by_category']}")
    if stats["by_needs_decision"]:
        print(f"Needs decision: {stats['by_needs_decision']}")
    if stats["top_hotspot_files"]:
        print("Top hotspot files:")
        for row in stats["top_hotspot_files"][:10]:
            print(f"  {row['count']:4d}x  {row['file']}")


def _load_json_or_jsonl_list(path: Path) -> list[dict[str, Any]]:
    raw = path.read_text(encoding="utf-8").strip()
    if not raw:
        return []
    if raw.startswith("["):
        parsed = json.loads(raw)
        return [x for x in parsed if isinstance(x, dict)] if isinstance(parsed, list) else []
    if raw.startswith("{"):
        try:
            obj = json.loads(raw)
            if isinstance(obj, dict):
                return [obj]
        except json.JSONDecodeError:
            pass
    out: list[dict[str, Any]] = []
    for line in raw.splitlines():
        s = line.strip()
        if not s:
            continue
        obj = json.loads(s)
        if isinstance(obj, dict):
            out.append(obj)
    return out


def cmd_memory_ingest(args: argparse.Namespace) -> None:
    store_path = Path(os.path.expanduser(args.store))
    records = load_memory_store(store_path)
    commit_sha = args.commit_sha or (_git_head_sha(os.path.expanduser(args.repo_dir)) if args.repo_dir else None)
    repo_name = args.repo or (_infer_repo_name(os.path.expanduser(args.repo_dir)) if args.repo_dir else None)
    summary: dict[str, Any] = {"store": str(store_path), "before": len(records)}

    if not args.verdicts and not args.report:
        print("Provide at least one of --verdicts <file.json|jsonl> or --report <pool_report.json>.", file=sys.stderr)
        sys.exit(2)

    if args.verdicts:
        all_items: list[dict[str, Any]] = []
        for vp in args.verdicts:
            p = Path(os.path.expanduser(vp))
            if not p.is_file():
                print(f"Verdicts file not found: {p}", file=sys.stderr)
                sys.exit(2)
            all_items.extend(_load_json_or_jsonl_list(p))
        records, v_stats = ingest_verdicts_to_memory(
            all_items,
            records,
            repo=repo_name,
            commit_sha=commit_sha,
            include_confirmed=not args.fp_only,
            include_downgraded=args.include_downgraded,
        )
        summary["verdicts"] = v_stats

    if args.report:
        all_p_stats = {"added": 0, "updated": 0, "skipped": 0, "pitfall": 0}
        for rp in args.report:
            p = Path(os.path.expanduser(rp))
            if not p.is_file():
                print(f"Report file not found: {p}", file=sys.stderr)
                sys.exit(2)
            rep = json.loads(p.read_text(encoding="utf-8"))
            records, p_stats = ingest_report_pitfalls_to_memory(rep, records, repo=repo_name, commit_sha=commit_sha)
            for k in all_p_stats:
                all_p_stats[k] += p_stats.get(k, 0)
        summary["pitfalls"] = all_p_stats

    save_memory_store(store_path, records)
    summary["after"] = len(records)
    if args.json:
        print(json.dumps(summary, ensure_ascii=False, indent=2))
        return
    print(f"Memory store updated: {store_path} ({summary['before']} -> {summary['after']} records)")
    if "verdicts" in summary:
        print(f"  Verdicts ingested: {summary['verdicts']}")
    if "pitfalls" in summary:
        print(f"  Pitfalls ingested: {summary['pitfalls']}")


def cmd_memory_query(args: argparse.Namespace) -> None:
    store_path = Path(os.path.expanduser(args.store))
    records = load_memory_store(store_path)
    kinds = {k.strip() for k in (args.kind or "").split(",") if k.strip()} or None
    paths = [p.strip() for p in (args.path or []) if p.strip()]
    matched = query_memory(
        records,
        repo=args.repo,
        paths=paths or None,
        prompt_text=args.text,
        kinds=kinds,
        limit=args.limit,
    )
    if args.json:
        print(json.dumps(matched, ensure_ascii=False, indent=2))
        return
    if args.prompt_block:
        print(render_memory_prompt_block(matched))
        return
    print(f"Matched {len(matched)}/{len(records)} records from {store_path}:")
    for r in matched:
        f_str = ", ".join((r.get("files") or [])[:3]) or "<general>"
        print(f"  [{r['kind']}] repo={r.get('repo') or '-'} cat={r.get('category') or '-'} files={f_str} seen={r.get('seen_count', 1)}x")
        why = (r.get("reason") or r.get("summary") or "").replace("\n", " ").strip()[:180]
        if why:
            print(f"    {why}")


def cmd_memory_digest(args: argparse.Namespace) -> None:
    store_path = Path(os.path.expanduser(args.store))
    records = load_memory_store(store_path)
    md = generate_memory_digest(
        records,
        repo=args.repo,
        min_pattern_count=args.min_pattern_count,
        agents_md_snippet=args.agents_md_snippet,
    )
    if args.out:
        out_path = Path(os.path.expanduser(args.out))
        atomic_write_text(out_path, md)
        print(f"Wrote organizational memory digest ({len(records)} records) -> {out_path}")
    else:
        print(md)


def cmd_memory_stats(args: argparse.Namespace) -> None:
    store_path = Path(os.path.expanduser(args.store))
    records = load_memory_store(store_path)
    by_kind = dict(collections.Counter(str(r.get("kind") or "") for r in records))
    by_repo = dict(collections.Counter(str(r.get("repo") or "<unspecified>") for r in records))
    top_cats = [{"category": k, "count": v} for k, v in collections.Counter(str(r.get("category") or "") for r in records if r.get("category")).most_common(12)]
    out = {"store": str(store_path), "total": len(records), "by_kind": by_kind, "by_repo": by_repo, "top_categories": top_cats}
    if args.json:
        print(json.dumps(out, ensure_ascii=False, indent=2))
        return
    print(f"Memory store: {store_path}  Total: {len(records)}")
    print(f"  By kind: {by_kind}")
    print(f"  By repo: {by_repo}")
    if top_cats:
        print("  Top categories: " + ", ".join(f"{c['category']}({c['count']})" for c in top_cats[:8]))


# ---------------------------------------------------------------------------
# CLI argument parser
# ---------------------------------------------------------------------------

def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        prog="agent-pool",
        description="High-concurrency headless worker pool for Kimi Code (kimi) and Qoder CLI (qodercli).",
    )
    p.add_argument("--version", action="version", version=f"agent-pool {VERSION}")
    sub = p.add_subparsers(dest="cmd", required=True)

    # models
    sm = sub.add_parser("models", help="Show supported backends, default models (kimi=openai/gpt-4.1, qoder=auto), and aliases.")
    sm.add_argument("--backend", choices=["kimi", "qoder", "all"], default="all")
    sm.add_argument("--json", action="store_true")
    sm.set_defaults(func=cmd_models)

    # doctor
    sd = sub.add_parser("doctor", help="Check backend binaries/config homes and run a 1-worker smoke test.")
    sd.add_argument("--backend", choices=["kimi", "qoder", "all"], default="all")
    sd.add_argument("--model", default=None, help="Override model alias (default: kimi=openai/gpt-4.1, qoder=auto).")
    sd.add_argument("--timeout", type=int, default=60)
    sd.add_argument("--no-smoke", action="store_true", help="Only verify binaries and config homes.")
    sd.add_argument("--retry-proxy", action="store_true", help="Route proxied kimi calls through local zero-backoff infinite-retry proxy during doctor smoke.")
    sd.add_argument("--kimi-retry-proxy", action="store_true", help="Route selected kimi model's provider through local infinite-retry proxy during doctor smoke.")
    sd.add_argument("--proxy-retry-delay-ms", type=int, default=0, help="Base retry delay in ms for local retry proxy (default: 0, no backoff).")
    sd.add_argument("--proxy-retry-jitter-ms", type=int, default=None, help="Override random jitter in ms for local retry proxy.")
    sd.add_argument("--proxy-retry-backoff-max-ms", type=int, default=None, help="Override capped exponential backoff max in ms for local retry proxy.")
    sd.set_defaults(func=cmd_doctor)

    # probe
    sp = sub.add_parser("probe", help="Run a non-destructive concurrency ladder test to find max stable concurrency.")
    sp.add_argument("--backend", choices=["kimi", "qoder"], required=True)
    sp.add_argument("--model", default=None, help="Model alias or raw ID (default: kimi=openai/gpt-4.1, qoder=auto).")
    sp.add_argument("--binary", default=None, help="Explicit CLI binary path.")
    sp.add_argument("--levels", default="5,10,20,40,80", help="Comma-separated concurrency ladder.")
    sp.add_argument("--stagger", type=float, default=0.25, help="Per-worker launch stagger in seconds.")
    sp.add_argument("--timeout", type=int, default=90)
    sp.add_argument("--min-success-rate", type=float, default=0.85)
    sp.add_argument("--kimi-infinite-retry", action="store_true", help="Enable KIMI_CODE_INFINITE_RETRY=1 during probe (default off to expose raw 429 limits).")
    sp.add_argument("--retry-proxy", action="store_true", help="Enable local zero-backoff infinite-retry proxy during probe (default off to expose raw 429 limits).")
    sp.add_argument("--kimi-retry-proxy", action="store_true", help="Enable local infinite-retry proxy for selected kimi provider during probe.")
    sp.add_argument("--proxy-retry-delay-ms", type=int, default=0, help="Base retry delay in ms for local retry proxy (default: 0, no backoff).")
    sp.add_argument("--proxy-retry-jitter-ms", type=int, default=None, help="Override random jitter in ms for local retry proxy.")
    sp.add_argument("--proxy-retry-backoff-max-ms", type=int, default=None, help="Override capped exponential backoff max in ms for local retry proxy.")
    sp.add_argument("--out", default=None, help="Optional JSON report path.")
    sp.set_defaults(func=cmd_probe)

    # run
    sr = sub.add_parser("run", help="Run a batch of tasks across a high-concurrency headless worker pool.")
    sr.add_argument("--backend", choices=["kimi", "qoder"], default="kimi", help="Default backend for tasks (default: kimi).")
    sr.add_argument("--model", default=None, help="Default model alias/ID (default: kimi=openai/gpt-4.1, qoder=auto).")
    sr.add_argument("--model-pool", default=None, help="Ordered model pool ('default' => kimi/openai/gpt-4.1,kimi/anthropic/claude-sonnet-4,qoder/auto,kimi/qwen/qwen-max with qoder cap=120; or custom comma-separated list).")
    sr.add_argument("--pool-strategy", choices=["cascade", "parallel"], default=None, help="Model pool scheduling: 'cascade' drains buckets in strict priority order failing over on quota/health issues (default for --model-pool default); 'parallel' steals concurrently across all healthy buckets (default for custom pools).")
    sr.add_argument("--bucket-max-tasks", default=None, help="Optional per-bucket task cap, e.g. 'qoder/auto=120'; spills remaining tasks to next healthy bucket once reached.")
    sr.add_argument("--bucket-fail-threshold", type=int, default=5, help="Consecutive provider-level failures before tripping a bucket and failing over (0 disables; QUOTA_EXHAUSTED/AUTH_ERROR trip immediately; default: 5).")
    sr.add_argument("--fallback-backend", choices=["kimi", "qoder"], default=None, help="Optional failover backend on final retry attempt.")
    sr.add_argument("--fallback-model", default=None, help="Optional failover model on final retry attempt.")
    sr.add_argument("--tasks", default=None, help="Path to JSON array or JSONL task manifest.")
    sr.add_argument("--prompts-dir", default=None, help="Directory of .md/.txt prompt files (alternative to --tasks).")
    sr.add_argument("--out-dir", default="/tmp/agent_pool_out", help="Default output directory when tasks omit 'out'.")
    sr.add_argument("--cwd", default=os.getcwd(), help="Default working directory for tasks.")
    sr.add_argument(
        "--mode",
        choices=["yolo", "readonly", "edit", "auto"],
        default="yolo",
        help="Execution permission mode (default: yolo; kimi native YOLO, qoder --permission-mode bypass_permissions).",
    )
    sr.add_argument("--output-mode", choices=["text", "json-array", "json-object"], default="text")
    sr.add_argument("--min-items", type=int, default=1, help="Minimum array length for json-array validation (0 allowed for clean audits).")
    sr.add_argument("--max-items", type=int, default=None, help="Optional maximum array length for json-array validation.")
    sr.add_argument("--min-chars", type=int, default=1, help="Minimum characters for text validation.")
    sr.add_argument("--required-keys", default="", help="Comma-separated required keys for JSON objects/items.")
    sr.add_argument("--verify-cmd", default=None, help="Optional post-run shell verification hook (receives AGENT_POOL_TASK_ID, AGENT_POOL_OUT, AGENT_POOL_CWD, AGENT_POOL_BASE_CWD, AGENT_POOL_WORKTREE, AGENT_POOL_VERIFY_REPORT).")
    sr.add_argument("--verify-timeout", type=int, default=DEFAULT_VERIFY_TIMEOUT_S, help=f"Timeout seconds for --verify-cmd (default: {DEFAULT_VERIFY_TIMEOUT_S}s).")
    sr.add_argument("--no-feedback-on-retry", action="store_true", help="Disable injecting previous attempt failure/verify feedback into retry prompts.")
    sr.add_argument("--worktree", choices=["none", "auto", "keep"], default="none", help="Per-task detached git worktree isolation (auto removes after run, keep preserves on disk).")
    sr.add_argument("--worktree-base", default=None, help="Base git ref for --worktree (default: HEAD).")
    sr.add_argument("--worktree-dir", default=None, help="Base directory for per-task git worktrees.")
    sr.add_argument("--patch-dir", default=None, help="Optional directory to export per-task git patches (<task_id>.patch).")
    sr.add_argument("--allowed-paths", default=None, help="Comma-separated glob whitelist for modified files (out-of-scope edits trigger SCOPE_VIOLATION).")
    sr.add_argument("--forbidden-paths", default=None, help="Comma-separated glob blacklist for protected files (e.g. golden fixtures; edits trigger ANTI_CHEAT_VIOLATION).")
    sr.add_argument("--anti-cheat", action="store_true", help="Reject added diff lines introducing test skips or lint/type suppressions (ANTI_CHEAT_VIOLATION).")
    sr.add_argument("--max-credits", type=float, default=None, help="Circuit breaker: stop dispatching pending tasks once cumulative credits reach this limit.")
    sr.add_argument("--quota-switch-pct", type=float, default=None, help="Auto-switch provider bucket once cross-pool ledger reaches this %% of its quota (default: 90%% from quota ledger; 0 disables).")
    sr.add_argument("--max-fail-rate", type=float, default=None, help="Circuit breaker: stop dispatching pending tasks once failure rate (0..1) reaches this threshold.")
    sr.add_argument("--min-samples-for-abort", type=int, default=10, help="Minimum completed non-skipped tasks before --max-fail-rate can trigger (default: 10).")
    sr.add_argument("--memory", default=None, help="Optional organizational memory JSONL store; relevant known non-issues, confirmed patterns & pitfalls are injected into each task prompt.")
    sr.add_argument("--memory-max-items", type=int, default=6, help="Max memory records injected per task prompt when --memory is active (default: 6).")
    sr.add_argument("--concurrency", type=int, default=16, help="Default max concurrent workers per (backend, model) bucket.")
    sr.add_argument("--bucket-limits", default=None, help="Per-bucket concurrency map, e.g. 'qoder/auto=12,kimi/openai/gpt-4.1=20'.")
    sr.add_argument("--min-concurrency", type=int, default=None, help="Lower bound for adaptive throttling.")
    sr.add_argument("--max-concurrency", type=int, default=None, help="Upper ceiling when --probe-up or --control-file is active.")
    sr.add_argument("--probe-up", action="store_true", help="Allow AIMD to step up above initial --concurrency after sustained successes.")
    sr.add_argument("--control-file", default=None, help="Optional JSON file polled live to tune concurrency without restarting.")
    sr.add_argument("--no-adaptive", action="store_true", help="Disable AIMD adaptive concurrency throttling.")
    sr.add_argument("--stagger", type=float, default=0.3, help="Launch stagger seconds for initial cold-start wave only.")
    sr.add_argument("--retries", type=int, default=3, help="Retry attempts per task on transient errors.")
    sr.add_argument("--inner-retries", type=int, default=2, help="Provider-level retries (qoder --max-model-request-retries).")
    sr.add_argument("--no-kimi-infinite-retry", action="store_true", help="Disable KIMI_CODE_INFINITE_RETRY=1 for kimi workers (enabled by default, bounded by --timeout).")
    sr.add_argument("--no-retry-proxy", action="store_true", help="Disable local zero-backoff infinite-retry proxy & no-throttle mode for proxied kimi providers (enabled by default).")
    sr.add_argument("--no-kimi-retry-proxy", action="store_true", help="Disable local infinite-retry proxy for all kimi providers.")
    sr.add_argument("--kimi-retry-proxy-providers", default=",".join(DEFAULT_KIMI_PROXY_PROVIDERS), help="Comma-separated kimi providers routed through local infinite-retry proxy (default: openai,anthropic,qwen,deepseek,openrouter).")
    sr.add_argument("--proxy-retry-delay-ms", type=int, default=0, help="Base retry delay in ms inside local retry proxy (default: 0, immediate retry with no backoff).")
    sr.add_argument("--proxy-retry-jitter-ms", type=int, default=None, help="Override random jitter in ms inside local retry proxy (default: 0).")
    sr.add_argument("--proxy-retry-backoff-max-ms", type=int, default=None, help="Override capped exponential backoff max in ms inside local retry proxy (default: 0, no backoff).")
    sr.add_argument("--backoff-base", type=float, default=3.0, help="Base exponential backoff seconds.")
    sr.add_argument("--backoff-max", type=float, default=60.0, help="Max exponential backoff seconds.")
    sr.add_argument("--timeout", type=int, default=None, help="Hard per-attempt total timeout seconds (default: 1800s/30m for kimi, 600s for qoder; timed-out task is re-dispatched by pool).")
    sr.add_argument("--idle-timeout", type=int, default=None, help="Kill & retry attempt if stdout/stderr is silent for this many seconds (default: 0/disabled for kimi, 120s for qoder).")
    sr.add_argument("--reasoning-effort", default=None, help="Optional reasoning effort (qoder backend).")
    sr.add_argument("--add-dir", action="append", default=[], help="Additional workspace dir (kimi & qoder --add-dir, repeatable).")
    sr.add_argument("--log-dir", default="/tmp/agent_pool_logs", help="Directory for per-attempt logs and events.jsonl.")
    sr.add_argument("--report", default="/tmp/agent_pool_report.json", help="Path for live/final summary report JSON.")
    sr.add_argument("--force", action="store_true", help="Re-run even if valid output already exists.")
    sr.add_argument("--kimi-bin", default=None)
    sr.add_argument("--qoder-bin", default=None)
    sr.set_defaults(func=cmd_run)

    # retry
    srt = sub.add_parser("retry", help="Retry only failed tasks from a previous agent-pool report.")
    srt.add_argument("--report", required=True, help="Previous report JSON containing tasks_snapshot.")
    srt.add_argument("--out-report", default=None, help="Output path for retry report JSON.")
    srt.add_argument("--in-place", action="store_true", help="Also reconcile retried results back into --report so downstream merge reads a single up-to-date file.")
    srt.add_argument("--max-credits", type=float, default=None, help="Circuit breaker: max cumulative credits.")
    srt.add_argument("--max-fail-rate", type=float, default=None, help="Circuit breaker: max failure rate (0..1).")
    srt.add_argument("--min-samples-for-abort", type=int, default=10, help="Min completed tasks before --max-fail-rate triggers.")
    srt.add_argument("--backend", choices=["kimi", "qoder"], default=None, help="Optional override backend (e.g. switch failed qoder tasks to kimi).")
    srt.add_argument("--model", default=None, help="Optional override model.")
    srt.add_argument("--model-pool", default=None, help="Optional override model pool ('default' or comma-separated list).")
    srt.add_argument("--pool-strategy", choices=["cascade", "parallel"], default=None, help="Model pool strategy: cascade or parallel.")
    srt.add_argument("--bucket-max-tasks", default=None, help="Optional per-bucket task cap, e.g. 'qoder/auto=120'.")
    srt.add_argument("--bucket-fail-threshold", type=int, default=5, help="Consecutive provider failures before tripping a bucket (default: 5).")
    srt.add_argument("--concurrency", type=int, default=None)
    srt.add_argument("--bucket-limits", default=None)
    srt.add_argument("--min-concurrency", type=int, default=None)
    srt.add_argument("--max-concurrency", type=int, default=None)
    srt.add_argument("--probe-up", action="store_true")
    srt.add_argument("--no-adaptive", action="store_true")
    srt.add_argument("--stagger", type=float, default=0.35)
    srt.add_argument("--retries", type=int, default=None)
    srt.add_argument("--inner-retries", type=int, default=2)
    srt.add_argument("--no-kimi-infinite-retry", action="store_true", help="Disable KIMI_CODE_INFINITE_RETRY=1 for kimi workers.")
    srt.add_argument("--no-retry-proxy", action="store_true", help="Disable local zero-backoff infinite-retry proxy & no-throttle mode for proxied kimi providers (enabled by default).")
    srt.add_argument("--no-kimi-retry-proxy", action="store_true", help="Disable local infinite-retry proxy for all kimi providers.")
    srt.add_argument("--kimi-retry-proxy-providers", default=",".join(DEFAULT_KIMI_PROXY_PROVIDERS), help="Comma-separated kimi providers routed through local infinite-retry proxy (default: openai,anthropic,qwen,deepseek,openrouter).")
    srt.add_argument("--proxy-retry-delay-ms", type=int, default=0, help="Base retry delay in ms inside local retry proxy (default: 0, immediate retry with no backoff).")
    srt.add_argument("--proxy-retry-jitter-ms", type=int, default=None, help="Override random jitter in ms inside local retry proxy.")
    srt.add_argument("--proxy-retry-backoff-max-ms", type=int, default=None, help="Override capped exponential backoff max in ms inside local retry proxy.")
    srt.add_argument("--backoff-base", type=float, default=4.0)
    srt.add_argument("--backoff-max", type=float, default=60.0)
    srt.add_argument("--timeout", type=int, default=None)
    srt.add_argument("--idle-timeout", type=int, default=None)
    srt.add_argument("--log-dir", default=None)
    srt.add_argument("--kimi-bin", default=None)
    srt.add_argument("--qoder-bin", default=None)
    srt.set_defaults(func=cmd_retry)

    # status
    sst = sub.add_parser("status", help="Inspect live or final progress, ETA, active workers, and telemetry from a report JSON.")
    sst.add_argument("--report", required=True, help="Path to pool_report.json.")
    sst.add_argument("--top", type=int, default=15, help="Max active in-flight workers to display.")
    sst.add_argument("--json", action="store_true")
    sst.set_defaults(func=cmd_status)

    # merge
    smg = sub.add_parser("merge", help="Merge all valid JSON task outputs from one or more reports (later reports override by task_id) and print hotspot/distribution stats.")
    smg.add_argument("--report", action="append", required=True, help="Path to pool_report.json (repeatable; later reports override earlier ones by task_id).")
    smg.add_argument("--out", default=None, help="Output path for merged JSON array.")
    smg.add_argument("--stats-out", default=None, help="Optional path to write stats JSON.")
    smg.add_argument("--dedup", action="store_true", help="Deduplicate merged JSON objects by normalized file/category/title fingerprint (tracks _duplicate_count & _sources).")
    smg.add_argument("--dedup-keys", default=None, help="Comma-separated custom keys for --dedup fingerprinting (implies --dedup).")
    smg.add_argument("--memory", default=None, help="Optional organizational memory JSONL store to match known false positives.")
    smg.add_argument("--suppress-known-fp", action="store_true", help="Suppress items matching fresh known false positives in --memory (stale/changed files are never suppressed).")
    smg.add_argument("--suppressed-out", default=None, help="Optional JSON path to save items suppressed by --suppress-known-fp.")
    smg.add_argument("--repo-dir", default=None, help="Optional git repo dir for verifying whether files changed since a false positive's commit_sha.")
    smg.add_argument("--no-meta", action="store_true", help="Do not inject _task_id/_backend/_model metadata.")
    smg.add_argument("--json", action="store_true")
    smg.set_defaults(func=cmd_merge)

    # memory
    smem = sub.add_parser("memory", help="Manage organizational memory (known false positives, recurring bug patterns, gate pitfalls) for compounding across runs.")
    msub = smem.add_subparsers(dest="memory_cmd", required=True)

    smi = msub.add_parser("ingest", help="Harvest verdicts (Wave 2 JSON/JSONL) and/or pool report pitfalls into a memory JSONL store.")
    smi.add_argument("--store", default=str(DEFAULT_MEMORY_STORE), help=f"Memory JSONL path (default: {DEFAULT_MEMORY_STORE}).")
    smi.add_argument("--verdicts", action="append", default=[], help="Path to verified findings JSON/JSONL (repeatable).")
    smi.add_argument("--report", action="append", default=[], help="Path to pool_report.json to harvest VERIFY_FAILED / SCOPE_VIOLATION / ANTI_CHEAT_VIOLATION pitfalls (repeatable).")
    smi.add_argument("--repo", default=None, help="Default repo name when records omit 'repo'.")
    smi.add_argument("--repo-dir", default=None, help="Optional git repo dir to stamp HEAD commit_sha for freshness checks.")
    smi.add_argument("--commit-sha", default=None, help="Explicit commit SHA stamp (overrides --repo-dir HEAD).")
    smi.add_argument("--fp-only", action="store_true", help="Ingest only false positives (skip confirmed patterns).")
    smi.add_argument("--include-downgraded", action="store_true", help="Also ingest DOWNGRADED verdicts as confirmed patterns.")
    smi.add_argument("--json", action="store_true")
    smi.set_defaults(func=cmd_memory_ingest)

    smq = msub.add_parser("query", help="Query relevant memory records for a repo, path(s), or prompt text.")
    smq.add_argument("--store", default=str(DEFAULT_MEMORY_STORE), help=f"Memory JSONL path (default: {DEFAULT_MEMORY_STORE}).")
    smq.add_argument("--repo", default=None, help="Filter by repo name.")
    smq.add_argument("--path", action="append", default=[], help="Target file/glob path to match against (repeatable).")
    smq.add_argument("--text", default=None, help="Optional prompt text to extract path hints from.")
    smq.add_argument("--kind", default=None, help="Comma-separated kinds: false_positive,confirmed_pattern,pitfall.")
    smq.add_argument("--limit", type=int, default=8)
    smq.add_argument("--prompt-block", action="store_true", help="Print ready-to-inject <organizational_memory> prompt block.")
    smq.add_argument("--json", action="store_true")
    smq.set_defaults(func=cmd_memory_query)

    smd = msub.add_parser("digest", help="Synthesize memory into Markdown: Evaluator/Lint rule candidates, Known Non-Issues, pitfalls & optional AGENTS.md snippet.")
    smd.add_argument("--store", default=str(DEFAULT_MEMORY_STORE), help=f"Memory JSONL path (default: {DEFAULT_MEMORY_STORE}).")
    smd.add_argument("--repo", default=None, help="Optional filter to a single repo.")
    smd.add_argument("--min-pattern-count", type=int, default=2, help="Min confirmed occurrences to highlight as a deterministic Evaluator/Lint candidate (default: 2).")
    smd.add_argument("--agents-md-snippet", action="store_true", help="Append a pasteable AGENTS.md / Skill rules snippet.")
    smd.add_argument("--out", default=None, help="Optional output Markdown path.")
    smd.set_defaults(func=cmd_memory_digest)

    sms = msub.add_parser("stats", help="Show summary counts for a memory JSONL store.")
    sms.add_argument("--store", default=str(DEFAULT_MEMORY_STORE), help=f"Memory JSONL path (default: {DEFAULT_MEMORY_STORE}).")
    sms.add_argument("--json", action="store_true")
    sms.set_defaults(func=cmd_memory_stats)

    # quota
    sq = sub.add_parser("quota", help="Inspect or calibrate cross-pool provider quotas and 90%% auto-switch thresholds.")
    qsub = sq.add_subparsers(dest="quota_cmd", required=True)

    sqs = qsub.add_parser("status", help="Show current daily/monthly provider quota usage and remaining balance.")
    sqs.add_argument("--json", action="store_true")
    sqs.set_defaults(func=cmd_quota_status)

    sqc = qsub.add_parser("calibrate", help="Calibrate a provider's used amount, percentage, limit, or auto-switch threshold.")
    sqc.add_argument("provider", help="Provider name (openai, anthropic, qoder, qwen, deepseek, or custom).")
    sqc.add_argument("--used", type=float, default=None, help="Baseline used amount (credits or tokens).")
    sqc.add_argument("--used-pct", type=float, default=None, help="Baseline used percentage (0..100, e.g. from provider billing dashboard).")
    sqc.add_argument("--remaining-pct", type=float, default=None, help="Baseline remaining percentage (0..100; shorthand for used-pct = 100 - remaining-pct).")
    sqc.add_argument("--limit", type=float, default=None, help="Period quota cap (e.g. 50000 for qoder monthly credits; 0 clears).")
    sqc.add_argument("--switch-pct", type=float, default=None, help="Auto-switch threshold percentage (default: 90; 0 disables).")
    sqc.add_argument("--json", action="store_true")
    sqc.set_defaults(func=cmd_quota_calibrate)

    sqr = qsub.add_parser("reset", help="Reset current-period counters for a provider.")
    sqr.add_argument("provider", help="Provider name (openai, anthropic, qoder, qwen, deepseek, or custom).")
    sqr.set_defaults(func=cmd_quota_reset)

    sqy = qsub.add_parser("sync", help="Sync live quota from supported providers (e.g. Qoder via `qodercli /usage`).")
    sqy.add_argument("provider", nargs="?", default="all", help="Provider to sync: all (default) or qoder.")
    sqy.add_argument("--timeout", type=float, default=12.0, help="Sync timeout in seconds (default: 12).")
    sqy.add_argument("--json", action="store_true")
    sqy.set_defaults(func=cmd_quota_sync)

    delivery.register(sub)
    evolution.register(sub)
    pipeline.register(sub)
    return p


def cmd_quota_status(args: argparse.Namespace) -> None:
    if _quota_ledger is None:
        print("quota_ledger module unavailable", file=sys.stderr)
        sys.exit(2)
    snap = _quota_ledger.snapshot()
    if args.json:
        print(json.dumps(snap, ensure_ascii=False, indent=2))
        return
    print(f"Quota Ledger: {snap['path']}")
    for pname, pv in snap["providers"].items():
        pct = f"{pv['used_pct']:.1f}%" if pv.get("used_pct") is not None else "n/a"
        rem_pct = f"{pv['remaining_pct']:.1f}%" if pv.get("remaining_pct") is not None else "n/a"
        lim = pv.get("effective_limit")
        lim_s = f"{lim:,.0f}" if isinstance(lim, (int, float)) else "unconfigured"
        used = pv.get("effective_used", 0)
        sw = f"{pv['switch_pct']:.0f}%" if pv.get("switch_pct") else "off"
        flag = " [SWITCHED >= threshold]" if pv.get("threshold_reached") else ""
        if pv.get("auth_expired"):
            flag += " [AUTH EXPIRED]"
        exp = f"  expires={pv['plan_expires_at']}" if pv.get("plan_expires_at") else ""
        tops = pv.get("top_models") or []
        top_s = f"  top={tops[0]['name']}:{tops[0]['used_pct']}%" if tops else ""
        print(
            f"  {pname:14s} ({pv['period']} {pv['window']:7s})  used={used:,.1f} / {lim_s} {pv['unit']}  "
            f"({pct} used, {rem_pct} left, switch@{sw}){exp}{top_s}{flag}"
        )


def cmd_quota_calibrate(args: argparse.Namespace) -> None:
    if _quota_ledger is None:
        print("quota_ledger module unavailable", file=sys.stderr)
        sys.exit(2)
    view = _quota_ledger.calibrate(
        args.provider,
        used=args.used,
        limit=args.limit,
        used_pct=args.used_pct,
        remaining_pct=args.remaining_pct,
        switch_pct=args.switch_pct,
    )
    if args.json:
        print(json.dumps(view, ensure_ascii=False, indent=2))
    else:
        pct = f"{view['used_pct']:.1f}%" if view.get("used_pct") is not None else "n/a"
        print(f"Calibrated {args.provider}: used={view['effective_used']} limit={view['effective_limit']} ({pct} used, switch@{view.get('switch_pct')}%)")


def cmd_quota_reset(args: argparse.Namespace) -> None:
    if _quota_ledger is None:
        print("quota_ledger module unavailable", file=sys.stderr)
        sys.exit(2)
    _quota_ledger.reset_provider(args.provider)
    print(f"Reset quota counters for {args.provider}.")


def cmd_quota_sync(args: argparse.Namespace) -> None:
    if _quota_ledger is None:
        print("quota_ledger module unavailable", file=sys.stderr)
        sys.exit(2)
    prov = (args.provider or "all").strip().lower()
    if prov not in ("all", "qoder"):
        print(f"Auto-sync supports 'all' or 'qoder' (got {prov!r}).", file=sys.stderr)
        sys.exit(2)

    results: dict[str, Any] = {}
    errors: dict[str, str] = {}
    if prov in ("all", "qoder"):
        try:
            results["qoder"] = _quota_ledger.sync_qoder(timeout_s=args.timeout)
        except Exception as exc:
            errors["qoder"] = str(exc)

    if args.json:
        print(json.dumps({"ok": not errors, "synced": results, "errors": errors}, ensure_ascii=False, indent=2))
        if errors and not results:
            sys.exit(1)
        return

    if "qoder" in results:
        view = results["qoder"]
        pct = f"{view['used_pct']:.1f}%" if view.get("used_pct") is not None else "n/a"
        exp = f", expires {view['plan_expires_at']}" if view.get("plan_expires_at") else ""
        print(
            f"Synced qoder: used={view['effective_used']:,.0f} / {view['effective_limit']:,.0f} "
            f"{view['unit']} ({pct} used, remaining={view.get('remaining', 0):,.0f}{exp})"
        )
    for k, msg in errors.items():
        print(f"Failed to sync {k}: {msg}", file=sys.stderr)
    if errors:
        sys.exit(1)


def main(argv: list[str] | None = None) -> None:
    signal.signal(signal.SIGINT, _signal_handler)
    signal.signal(signal.SIGTERM, _signal_handler)
    parser = build_parser()
    args = parser.parse_args(argv)
    args.func(args)


if __name__ == "__main__":
    main()
