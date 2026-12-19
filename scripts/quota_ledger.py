#!/usr/bin/env python3
"""Cross-pool persistent provider quota ledger for agent-pool & monitor (v2.7).

Tracks daily (openai, anthropic, qwen, deepseek, custom) and monthly (qoder) consumption across all
concurrent agent-pool processes with atomic file locking (fcntl.flock), supports
percentage or absolute-unit calibration, and evaluates auto-switch thresholds
(default 90%) so ModelPool switches providers before hitting 402 or exhausting
monthly Qoder credits.
"""

from __future__ import annotations

import datetime
import fcntl
import json
import os
import pty
import re
import select
import shutil
import subprocess
import threading
import time
import tomllib
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any

_qoder_sync_lock = threading.Lock()

LEDGER_PATH = Path(os.environ.get("AGENT_POOL_QUOTA_LEDGER", "~/.config/agent-pool/quota_ledger.json")).expanduser()
LOCK_PATH = LEDGER_PATH.with_suffix(".lock")


DEFAULT_PROVIDERS: dict[str, dict[str, Any]] = {
    "openai": {
        "label": "OpenAI · gpt-4.1",
        "window": "daily",
        "unit": "tokens",
        "limit": None,
        "switch_pct": 90.0,
        "quota_url": "",
        "note": "Primary daily token pool; auto-switches at 90% or on HTTP 402",
    },
    "anthropic": {
        "label": "Anthropic · claude-sonnet-4",
        "window": "daily",
        "unit": "tokens",
        "limit": None,
        "switch_pct": 90.0,
        "quota_url": "",
        "note": "Secondary daily token pool; auto-switches at 90% or on HTTP 402",
    },
    "qoder": {
        "label": "Qoder Monthly Credits",
        "window": "monthly",
        "unit": "credits",
        "limit": 50000.0,
        "switch_pct": 90.0,
        "quota_url": "",
        "note": "Monthly credits cap (50,000); auto-switches at 90%",
    },
    "qwen": {
        "label": "Qwen · qwen-max (Fallback)",
        "window": "daily",
        "unit": "tokens",
        "limit": None,
        "switch_pct": 90.0,
        "quota_url": "",
        "note": "Daily fallback OpenAI-compatible token pool",
    },
}


def _period_key(window: str, now_ts: float | None = None) -> str:
    dt = datetime.datetime.fromtimestamp(now_ts if now_ts is not None else time.time())
    if window == "monthly":
        return dt.strftime("%Y-%m")
    return dt.strftime("%Y-%m-%d")


def _canonical_provider_name(name: str) -> str:
    p = str(name or "").strip().lower()
    return p or "unknown"


def normalize_provider(backend: str | None, model: str | None) -> str:
    b = str(backend or "").strip().lower()
    m = str(model or "").strip().lower()
    if b == "qoder":
        return "qoder"
    if "/" in m:
        prefix, _sub = m.split("/", 1)
        return _canonical_provider_name(prefix)
    return _canonical_provider_name(b)


def _default_entry(name: str, now_ts: float) -> dict[str, Any]:
    spec = DEFAULT_PROVIDERS.get(name, {
        "label": name,
        "window": "daily",
        "unit": "tokens",
        "limit": None,
        "switch_pct": 90.0,
        "quota_url": "",
        "note": "",
    })
    return {
        "provider": name,
        "label": spec["label"],
        "window": spec["window"],
        "period": _period_key(spec["window"], now_ts),
        "unit": spec["unit"],
        "limit": spec["limit"],
        "switch_pct": spec["switch_pct"],
        "quota_url": spec.get("quota_url", ""),
        "note": spec.get("note", ""),
        # Accumulated local usage in current period
        "used_tokens": 0,
        "input_tokens": 0,
        "output_tokens": 0,
        "cache_read_tokens": 0,
        "used_credits": 0.0,
        "tasks": 0,
        # Calibration anchors (allows percentage-only calibration from provider dashboards)
        "calibrated_used": None,           # Absolute baseline used value at calibration time
        "calibrated_pct": None,            # Percentage [0..100] reported by user at calibration time
        "calibrated_at_tokens": 0,         # used_tokens snapshot at calibration time
        "calibrated_at_credits": 0.0,      # used_credits snapshot at calibration time
        "calibrated_at": None,
        "synced_at": None,
        "sync_source": None,
        "auth_expired": False,
        "sync_error": None,
        "group_name": None,
        "top_models": [],
        "plan_name": None,
        "plan_expires_at": None,
        "plan_expires_raw": None,
        "updated_at": now_ts,
    }


def _roll_period_if_needed(entry: dict[str, Any], now_ts: float) -> bool:
    window = entry.get("window") or "daily"
    cur_period = _period_key(window, now_ts)
    if entry.get("period") == cur_period:
        return False
    entry["period"] = cur_period
    entry["used_tokens"] = 0
    entry["input_tokens"] = 0
    entry["output_tokens"] = 0
    entry["cache_read_tokens"] = 0
    entry["used_credits"] = 0.0
    entry["tasks"] = 0
    entry["calibrated_used"] = None
    entry["calibrated_pct"] = None
    entry["calibrated_at_tokens"] = 0
    entry["calibrated_at_credits"] = 0.0
    entry["calibrated_at"] = None
    entry["updated_at"] = now_ts
    return True


def _load_unlocked(path: Path, now_ts: float) -> dict[str, Any]:
    data: dict[str, Any] = {"version": 1, "providers": {}}
    if path.exists():
        try:
            loaded = json.loads(path.read_text(encoding="utf-8"))
            if isinstance(loaded, dict) and isinstance(loaded.get("providers"), dict):
                data = loaded
        except (OSError, json.JSONDecodeError):
            pass
    provs = data.setdefault("providers", {})
    for pname in DEFAULT_PROVIDERS:
        if pname not in provs or not isinstance(provs[pname], dict):
            provs[pname] = _default_entry(pname, now_ts)
        else:
            # Ensure metadata fields exist without clobbering user limits
            spec = DEFAULT_PROVIDERS[pname]
            provs[pname].setdefault("label", spec["label"])
            provs[pname].setdefault("window", spec["window"])
            provs[pname].setdefault("unit", spec["unit"])
            provs[pname].setdefault("switch_pct", spec["switch_pct"])
            provs[pname].setdefault("quota_url", spec.get("quota_url", ""))
            provs[pname].setdefault("note", spec.get("note", ""))
            provs[pname].setdefault("auth_expired", False)
            provs[pname].setdefault("sync_error", None)
            provs[pname].setdefault("top_models", [])
            _roll_period_if_needed(provs[pname], now_ts)
    for pname, entry in list(provs.items()):
        if isinstance(entry, dict):
            _roll_period_if_needed(entry, now_ts)
    data["updated_at"] = now_ts
    return data


def _save_unlocked(path: Path, data: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(data, ensure_ascii=False, indent=2), encoding="utf-8")
    tmp.replace(path)


def _with_lock(fn, path: Path | None = None):
    target = path or LEDGER_PATH
    lock_file = target.with_suffix(".lock")
    target.parent.mkdir(parents=True, exist_ok=True)
    with open(lock_file, "a+", encoding="utf-8") as lf:
        fcntl.flock(lf.fileno(), fcntl.LOCK_EX)
        try:
            return fn(target)
        finally:
            fcntl.flock(lf.fileno(), fcntl.LOCK_UN)


def compute_view(entry: dict[str, Any]) -> dict[str, Any]:
    """Compute effective used, remaining, used_pct, and threshold status for one provider."""
    unit = entry.get("unit", "tokens")
    limit = entry.get("limit")
    switch_pct = entry.get("switch_pct")
    used_tokens = int(entry.get("used_tokens") or 0)
    used_credits = float(entry.get("used_credits") or 0.0)
    cal_used = entry.get("calibrated_used")
    cal_pct = entry.get("calibrated_pct")
    cal_at_tok = int(entry.get("calibrated_at_tokens") or 0)
    cal_at_cred = float(entry.get("calibrated_at_credits") or 0.0)

    if unit == "credits":
        delta = max(0.0, used_credits - cal_at_cred)
        effective_used = (float(cal_used) + delta) if cal_used is not None else used_credits
        effective_limit = float(limit) if limit is not None and float(limit) > 0 else None
    else:
        delta = max(0, used_tokens - cal_at_tok)
        effective_used = (float(cal_used) + delta) if cal_used is not None else float(used_tokens)
        effective_limit = float(limit) if limit is not None and float(limit) > 0 else None

    used_pct: float | None = None
    pct_source = "unconfigured"
    if effective_limit is not None and effective_limit > 0:
        if cal_pct is not None and cal_used is None:
            # Anchored by percentage + known limit
            base_used = effective_limit * (float(cal_pct) / 100.0)
            effective_used = base_used + delta
            pct_source = "calibrated_pct+limit"
        elif cal_used is not None:
            pct_source = "calibrated_used+limit"
        else:
            pct_source = "local_ledger"
        used_pct = round(effective_used / effective_limit * 100.0, 2)
    elif cal_pct is not None:
        # User calibrated percentage (e.g. from provider billing page) without token limit yet.
        # If we have a prior delta or no limit, show exact calibrated_pct (plus inferred limit if cal_pct > 0 and cal_at_tok > 0).
        used_pct = round(float(cal_pct), 2)
        pct_source = "calibrated_pct"
        if float(cal_pct) >= 5.0 and cal_at_tok > 0:
            inferred_limit = cal_at_tok / (float(cal_pct) / 100.0)
            if inferred_limit > 0:
                used_pct = round(min(100.0, float(cal_pct) + (delta / inferred_limit * 100.0)), 2)
                effective_limit = round(inferred_limit, 0)
                pct_source = "calibrated_pct+inferred_rate"

    remaining = None
    remaining_pct = None
    if effective_limit is not None:
        remaining = max(0.0, effective_limit - effective_used)
    if used_pct is not None:
        remaining_pct = round(max(0.0, 100.0 - used_pct), 2)

    threshold_reached = bool(
        used_pct is not None
        and switch_pct is not None
        and float(switch_pct) > 0
        and used_pct >= float(switch_pct)
    )

    return {
        **entry,
        "effective_used": round(effective_used, 2) if unit == "credits" else int(round(effective_used)),
        "effective_limit": round(effective_limit, 2) if (effective_limit is not None and unit == "credits") else (int(round(effective_limit)) if effective_limit is not None else None),
        "remaining": round(remaining, 2) if (remaining is not None and unit == "credits") else (int(round(remaining)) if remaining is not None else None),
        "used_pct": used_pct,
        "remaining_pct": remaining_pct,
        "pct_source": pct_source,
        "threshold_reached": threshold_reached,
    }


def record_usage(
    provider: str,
    *,
    input_tokens: int = 0,
    output_tokens: int = 0,
    cache_read_tokens: int = 0,
    credits: float = 0.0,
    tasks: int = 1,
    path: Path | None = None,
) -> dict[str, Any]:
    """Atomically record usage into the cross-pool ledger and return updated view."""
    now_ts = time.time()
    pname = _canonical_provider_name(provider)

    def _op(target: Path) -> dict[str, Any]:
        data = _load_unlocked(target, now_ts)
        provs = data["providers"]
        entry = provs.get(pname)
        if entry is None:
            entry = _default_entry(pname, now_ts)
            provs[pname] = entry
        _roll_period_if_needed(entry, now_ts)
        in_t = max(0, int(input_tokens or 0))
        out_t = max(0, int(output_tokens or 0))
        cache_t = max(0, int(cache_read_tokens or 0))
        cred = max(0.0, float(credits or 0.0))
        entry["input_tokens"] = int(entry.get("input_tokens") or 0) + in_t
        entry["output_tokens"] = int(entry.get("output_tokens") or 0) + out_t
        entry["cache_read_tokens"] = int(entry.get("cache_read_tokens") or 0) + cache_t
        entry["used_tokens"] = int(entry.get("used_tokens") or 0) + in_t + out_t
        entry["used_credits"] = round(float(entry.get("used_credits") or 0.0) + cred, 4)
        entry["tasks"] = int(entry.get("tasks") or 0) + max(0, int(tasks or 0))
        entry["updated_at"] = now_ts
        _save_unlocked(target, data)
        return compute_view(entry)

    return _with_lock(_op, path=path)


def calibrate(
    provider: str,
    *,
    used: float | None = None,
    limit: float | None = None,
    used_pct: float | None = None,
    remaining_pct: float | None = None,
    switch_pct: float | None = None,
    path: Path | None = None,
) -> dict[str, Any]:
    """Calibrate a provider's baseline usage/percentage/limit/switch threshold."""
    now_ts = time.time()
    pname = _canonical_provider_name(provider)
    if remaining_pct is not None and used_pct is None:
        used_pct = max(0.0, min(100.0, 100.0 - float(remaining_pct)))

    def _op(target: Path) -> dict[str, Any]:
        data = _load_unlocked(target, now_ts)
        provs = data["providers"]
        entry = provs.get(pname)
        if entry is None:
            entry = _default_entry(pname, now_ts)
            provs[pname] = entry
        _roll_period_if_needed(entry, now_ts)
        if limit is not None:
            entry["limit"] = float(limit) if float(limit) > 0 else None
        if switch_pct is not None:
            entry["switch_pct"] = float(switch_pct) if float(switch_pct) > 0 else None
        if used is not None:
            entry["calibrated_used"] = max(0.0, float(used))
            entry["calibrated_pct"] = None
            entry["calibrated_at_tokens"] = int(entry.get("used_tokens") or 0)
            entry["calibrated_at_credits"] = float(entry.get("used_credits") or 0.0)
            entry["calibrated_at"] = now_ts
        elif used_pct is not None:
            clamped = max(0.0, min(100.0, float(used_pct)))
            entry["calibrated_pct"] = clamped
            # If a limit is known, also sync calibrated_used cleanly
            lim = entry.get("limit")
            if lim is not None and float(lim) > 0:
                entry["calibrated_used"] = float(lim) * (clamped / 100.0)
            else:
                entry["calibrated_used"] = None
            entry["calibrated_at_tokens"] = int(entry.get("used_tokens") or 0)
            entry["calibrated_at_credits"] = float(entry.get("used_credits") or 0.0)
            entry["calibrated_at"] = now_ts
        entry["updated_at"] = now_ts
        _save_unlocked(target, data)
        return compute_view(entry)

    return _with_lock(_op, path=path)


def reset_provider(provider: str, *, path: Path | None = None) -> dict[str, Any]:
    """Reset current-period usage & calibration counters for a provider (keeps limit/switch_pct)."""
    now_ts = time.time()
    pname = _canonical_provider_name(provider)

    def _op(target: Path) -> dict[str, Any]:
        data = _load_unlocked(target, now_ts)
        provs = data["providers"]
        entry = provs.get(pname) or _default_entry(pname, now_ts)
        provs[pname] = entry
        entry["used_tokens"] = 0
        entry["input_tokens"] = 0
        entry["output_tokens"] = 0
        entry["cache_read_tokens"] = 0
        entry["used_credits"] = 0.0
        entry["tasks"] = 0
        entry["calibrated_used"] = None
        entry["calibrated_pct"] = None
        entry["calibrated_at_tokens"] = 0
        entry["calibrated_at_credits"] = 0.0
        entry["calibrated_at"] = None
        entry["updated_at"] = now_ts
        _save_unlocked(target, data)
        return compute_view(entry)

    return _with_lock(_op, path=path)


def check_threshold(
    provider: str,
    *,
    switch_pct_override: float | None = None,
    path: Path | None = None,
) -> tuple[bool, float | None, str | None]:
    """Check whether provider reached its auto-switch quota percentage (default 90%)."""
    snap = snapshot(path=path)
    entry = snap["providers"].get(_canonical_provider_name(provider))
    if not entry:
        return False, None, None
    used_pct = entry.get("used_pct")
    thresh = switch_pct_override if switch_pct_override is not None else entry.get("switch_pct")
    if used_pct is None or thresh is None or float(thresh) <= 0:
        return False, used_pct, None
    if float(used_pct) >= float(thresh):
        return (
            True,
            float(used_pct),
            f"quota threshold reached ({used_pct:.1f}% >= {float(thresh):.0f}% of {entry.get('period')})",
        )
    return False, float(used_pct), None


def _strip_pty_ansi(raw_text: str) -> str:
    """Convert CSI cursor-forward sequences to spaces and strip ANSI escape codes."""
    text = re.sub(r"\x1b\[(\d*)C", lambda m: " " * int(m.group(1) or 1), raw_text)
    text = re.sub(r"\x1b\[[0-9;?]*[ -/]*[@-~]", "", text)
    text = re.sub(r"\x1b\][^\x07\x1b]*(?:\x07|\x1b\\)", "", text)
    text = re.sub(r"[\x00-\x08\x0b\x0c\x0e-\x1f]", "", text)
    return text


def _parse_ratio_pair(val: str) -> tuple[float, float] | None:
    m = re.search(r"([0-9][0-9,]*(?:\.[0-9]+)?)\s*/\s*([0-9][0-9,]*(?:\.[0-9]+)?)", val)
    if not m:
        return None
    return float(m.group(1).replace(",", "")), float(m.group(2).replace(",", ""))


def _normalize_expires_date(raw: str) -> str | None:
    s = re.sub(r"\s+", " ", raw.strip())
    # Handle both spaced ("Dec 23, 2026, 00:00:00 GMT+8") and compact ("Dec23,2026,00:00:00GMT+8")
    m = re.search(r"([A-Za-z]{3,9})\s*(\d{1,2})\s*,\s*(\d{4})", s)
    if m:
        mon_s, day_s, yr_s = m.group(1), m.group(2), m.group(3)
        for fmt in ("%b %d %Y", "%B %d %Y"):
            try:
                dt = datetime.datetime.strptime(f"{mon_s} {day_s} {yr_s}", fmt)
                return dt.strftime("%Y-%m-%d")
            except ValueError:
                pass
    m2 = re.search(r"(\d{4}-\d{2}-\d{2})", s)
    return m2.group(1) if m2 else None


def parse_qoder_usage_output(raw_text: str) -> dict[str, Any]:
    """Parse `qodercli` `/usage` TUI screen output into structured credits & plan info."""
    clean = _strip_pty_ansi(raw_text)
    info: dict[str, Any] = {
        "plan_name": None,
        "plan_expires_raw": None,
        "plan_expires_at": None,
        "plan_credits": None,
        "addon_credits": None,
        "org_credits": None,
        "used": None,
        "limit": None,
    }
    for line in clean.splitlines():
        compact = re.sub(r"\s+", "", line)
        if not compact:
            continue
        if ":" not in line:
            continue
        key_raw, val_raw = line.split(":", 1)
        key = re.sub(r"[^a-z0-9]", "", key_raw.lower())
        val = val_raw.strip()
        if key == "qoderplan" and val:
            info["plan_name"] = val
        elif key == "planexpiresat" and val:
            info["plan_expires_raw"] = val
            info["plan_expires_at"] = _normalize_expires_date(val)
        elif key == "plancreditsused":
            info["plan_credits"] = _parse_ratio_pair(val)
        elif key == "addoncreditsused":
            info["addon_credits"] = _parse_ratio_pair(val)
        elif key == "orgresourcepackage":
            info["org_credits"] = _parse_ratio_pair(val)

    # Aggregate active non-zero pools (org package + plan + add-on if any have positive limit)
    total_used = 0.0
    total_limit = 0.0
    found_any = False
    for pair in (info["plan_credits"], info["org_credits"], info["addon_credits"]):
        if pair is not None and pair[1] > 0:
            total_used += pair[0]
            total_limit += pair[1]
            found_any = True
    if not found_any and info["plan_credits"] is not None:
        total_used, total_limit = info["plan_credits"]
        found_any = True
    if found_any:
        info["used"] = round(total_used, 2)
        info["limit"] = round(total_limit, 2) if total_limit > 0 else None
    return info


def fetch_qoder_usage_via_cli(*, timeout_s: float = 12.0, qoder_bin: str | None = None) -> dict[str, Any]:
    """Run `qodercli` `/usage` in a headless PTY (0 LLM calls, 0 credits) and parse live quota."""
    exe = qoder_bin or shutil.which("qodercli") or str(Path.home() / ".local/bin/qodercli")
    if not exe or not Path(exe).exists():
        raise FileNotFoundError(f"qodercli not found: {exe}")

    master, slave = pty.openpty()
    env = os.environ.copy()
    env["TERM"] = "xterm-256color"
    env["COLUMNS"] = "120"
    env["LINES"] = "40"
    proc = None
    buf = bytearray()
    try:
        proc = subprocess.Popen(
            [exe],
            stdin=slave,
            stdout=slave,
            stderr=slave,
            cwd="/tmp",
            env=env,
            close_fds=True,
        )
        os.close(slave)
        slave = -1

        deadline = time.time() + max(4.0, float(timeout_s))
        sent_usage = False
        boot_deadline = min(deadline, time.time() + 3.5)

        while time.time() < deadline:
            r, _, _ = select.select([master], [], [], 0.12)
            if r:
                try:
                    chunk = os.read(master, 65536)
                    if not chunk:
                        break
                    buf.extend(chunk)
                except OSError:
                    break
            text = _strip_pty_ansi(buf.decode("utf-8", "replace"))
            compact = re.sub(r"\s+", "", text)
            if not sent_usage:
                if ("Typeyourmessage" in compact or "QoderCLI" in compact and time.time() >= boot_deadline - 1.5) or time.time() >= boot_deadline:
                    os.write(master, b"/usage\r")
                    sent_usage = True
            else:
                if ("OrgResourcePackage:" in compact or "PlanCreditsUsed:" in compact) and (
                    "TotalDuration" in compact or "Escback" in compact or "Add-onCreditsUsed:" in compact
                ):
                    break
        raw_text = buf.decode("utf-8", "replace")
    finally:
        if slave >= 0:
            try:
                os.close(slave)
            except OSError:
                pass
        if proc is not None:
            try:
                os.write(master, b"\x03\x03")
            except OSError:
                pass
            try:
                proc.terminate()
                proc.wait(timeout=2.0)
            except Exception:
                try:
                    proc.kill()
                    proc.wait(timeout=1.0)
                except Exception:
                    pass
        try:
            os.close(master)
        except OSError:
            pass

    parsed = parse_qoder_usage_output(raw_text)
    if parsed.get("used") is None and parsed.get("limit") is None:
        raise RuntimeError("failed to parse Qoder usage from `qodercli /usage` output")
    return parsed


def sync_qoder(*, timeout_s: float = 12.0, path: Path | None = None, qoder_bin: str | None = None) -> dict[str, Any]:
    """Fetch live Qoder credits via `qodercli /usage` (0 credits) and update the shared ledger."""
    with _qoder_sync_lock:
        parsed = fetch_qoder_usage_via_cli(timeout_s=timeout_s, qoder_bin=qoder_bin)
        now_ts = time.time()

        def _op(target: Path) -> dict[str, Any]:
            data = _load_unlocked(target, now_ts)
            provs = data["providers"]
            entry = provs.get("qoder") or _default_entry("qoder", now_ts)
            provs["qoder"] = entry
            _roll_period_if_needed(entry, now_ts)
            if parsed.get("limit") is not None and float(parsed["limit"]) > 0:
                entry["limit"] = float(parsed["limit"])
            if parsed.get("used") is not None:
                entry["calibrated_used"] = max(0.0, float(parsed["used"]))
                entry["calibrated_pct"] = None
                entry["calibrated_at_credits"] = float(entry.get("used_credits") or 0.0)
                entry["calibrated_at_tokens"] = int(entry.get("used_tokens") or 0)
                entry["calibrated_at"] = now_ts
            if parsed.get("plan_name"):
                entry["plan_name"] = parsed["plan_name"]
            if parsed.get("plan_expires_at"):
                entry["plan_expires_at"] = parsed["plan_expires_at"]
            if parsed.get("plan_expires_raw"):
                entry["plan_expires_raw"] = parsed["plan_expires_raw"]
            entry["synced_at"] = now_ts
            entry["sync_source"] = "qodercli:/usage"
            if parsed.get("plan_name") or parsed.get("plan_expires_at"):
                parts = []
                if parsed.get("plan_name"):
                    parts.append(f"Plan: {parsed['plan_name']}")
                if parsed.get("plan_expires_at"):
                    parts.append(f"账期到期 {parsed['plan_expires_at']}")
                parts.append("自动通过 qodercli /usage 同步")
                entry["note"] = " · ".join(parts)
            entry["updated_at"] = now_ts
            _save_unlocked(target, data)
            return compute_view(entry)

        return _with_lock(_op, path=path)




def snapshot(*, path: Path | None = None) -> dict[str, Any]:
    """Read-only snapshot of all providers with computed remaining / percentage fields."""
    now_ts = time.time()
    target = path or LEDGER_PATH
    data = _load_unlocked(target, now_ts)
    ordered = {}
    for pname in list(DEFAULT_PROVIDERS.keys()) + [k for k in data["providers"] if k not in DEFAULT_PROVIDERS]:
        if pname in data["providers"]:
            ordered[pname] = compute_view(data["providers"][pname])
    return {
        "path": str(target),
        "updated_at": data.get("updated_at", now_ts),
        "providers": ordered,
    }
