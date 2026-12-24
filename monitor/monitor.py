#!/usr/bin/env python3
"""agent-pool 实时监控 (v3.0 · Raft Workspace Edition)。

从 /proc 发现本机运行中的 `agent-pool run/retry` 进程（正确按 /proc/<pid>/cwd 解析相对路径），
读取各自 --report 指向的 pool_report.json（支持 5s 心跳刷盘），汇总成进度 API 和 Raft 风格监控台。
新增能力：
- Raft Sketch 3-Pane 工作区（左侧导航+活跃池快跳+宿主机健康+右侧检查器抽屉）
- 实时 15 分钟吞吐与在跑并发 SVG 趋势曲线 + 级联路由余量条
- 任务明细检查器（筛选 在跑/失败/成功/跳过）+ 实时 `.stream.log` 日志尾部预览 + 一键复制 Retry 命令
- 历史记录检索/状态过滤/一键移除无效历史项 + 自托管 Inter/JetBrains Mono 字体（零外链 CDN）

用法: python3 monitor/monitor.py [--host 127.0.0.1] [--port 8130]
"""

import argparse
import collections
import json
import os
import re
import shlex
import socket
import sys
import threading
import time
import urllib.parse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

HERE = Path(__file__).resolve().parent
try:
    from .. import quota_ledger as _quota_ledger
except ImportError:
    _AP_SCRIPTS = HERE.parent / "scripts"
    if str(_AP_SCRIPTS) not in sys.path and _AP_SCRIPTS.is_dir():
        sys.path.insert(0, str(_AP_SCRIPTS))
    try:
        import quota_ledger as _quota_ledger
    except Exception:
        _quota_ledger = None
except Exception:
    _quota_ledger = None

UI_HTML = HERE / "ui.html"
FONT_DIR = Path(os.environ.get("AGENT_POOL_FONT_DIR", str(HERE / "assets/fonts")))
ALLOWED_FONTS = frozenset({"inter-var.woff2", "jetbrains-mono-var.woff2"})
_DEFAULT_REGISTRY = (
    HERE / "pools.json"
    if (HERE.parent / "scripts").is_dir() and "site-packages" not in HERE.parts
    else Path.home() / ".config" / "agent-pool" / "pools.json"
)
REGISTRY = Path(os.environ.get("AGENT_POOL_MONITOR_REGISTRY", str(_DEFAULT_REGISTRY))).expanduser()
GENERIC_STEMS = {"pool_report", "report", "pool"}
GENERIC_DIRS = {"scratch", "logs", "out", "output", "results"}
RETENTION_S = 30 * 86400
FINISHED_LIMIT = 50
DETAIL_PAGE_LIMIT = 150
COLLECT_CACHE_TTL_S = 2.0
WINDOW_S = 600.0
QUOTA_SYNC_INTERVAL_S = 300.0
_SAFE_TASK_ID_RE = re.compile(r"^[A-Za-z0-9._:@-]{1,160}$")

_lock = threading.Lock()
_registry = {}
_history_view_cache = {}
_collect_lock = threading.Lock()
_collect_cache_at = 0.0
_collect_cache_data = None
_throughput_history = collections.defaultdict(lambda: collections.deque(maxlen=180))
_global_series = collections.deque(maxlen=180)
_sync_status = {
    "qoder": {"syncing": False, "last_error": None, "last_attempt_at": None},
}


def _run_qoder_sync(reason="auto"):
    if _quota_ledger is None:
        return {"ok": False, "error": "quota_ledger unavailable"}
    st = _sync_status["qoder"]
    st["syncing"] = True
    st["last_attempt_at"] = time.time()
    try:
        view = _quota_ledger.sync_qoder(timeout_s=12.0)
        st["last_error"] = None
        return {"ok": True, "provider": view, "reason": reason}
    except Exception as exc:
        st["last_error"] = str(exc)
        return {"ok": False, "error": str(exc), "reason": reason}
    finally:
        st["syncing"] = False


def _quota_autosync_loop():
    time.sleep(1.0)
    while True:
        _run_qoder_sync(reason="periodic")
        time.sleep(QUOTA_SYNC_INTERVAL_S)


class _ReuseThreadingHTTPServer(ThreadingHTTPServer):
    allow_reuse_address = True
    daemon_threads = True


def load_registry():
    global _registry
    try:
        _registry = json.loads(REGISTRY.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        _registry = {}
    cutoff = time.time() - RETENTION_S
    _registry = {k: v for k, v in _registry.items() if (v.get("last_live_at") or 0) >= cutoff}


def save_registry():
    REGISTRY.parent.mkdir(parents=True, exist_ok=True)
    tmp = REGISTRY.with_suffix(".tmp")
    tmp.write_text(json.dumps(_registry, ensure_ascii=False, indent=1), encoding="utf-8")
    tmp.replace(REGISTRY)


def short_path(p):
    home = str(Path.home())
    return "~" + p[len(home):] if p.startswith(home) else p


def make_label(report_path):
    p = Path(report_path)
    stem = p.stem
    for suf in ("_report", "-report"):
        if stem.endswith(suf):
            stem = stem[: -len(suf)]
    if stem in GENERIC_STEMS:
        stem = ""
    parent = p.parent.name
    if parent in GENERIC_DIRS:
        parent = p.parent.parent.name
    if not stem:
        return parent or p.name
    if parent == stem:
        return stem
    return f"{parent} · {stem}"


def _infer_provider(backend, model):
    b = str(backend or "").lower()
    m = str(model or "")
    if b == "kimi" and "/" in m:
        return m.split("/", 1)[0]
    return b or "unknown"


def _resolve_report_path(report_arg, pid_str):
    p = Path(os.path.expanduser(report_arg))
    if p.is_absolute():
        return str(p.resolve())
    try:
        proc_cwd = Path(os.readlink(f"/proc/{pid_str}/cwd"))
        return str((proc_cwd / p).resolve())
    except OSError:
        return str(p.resolve())


def _pool_command(args):
    """Match a launcher, not an agent command quoted in a worker prompt."""
    if not args:
        return None
    index = 0
    if re.fullmatch(r"python(?:\d+(?:\.\d+)?)?", os.path.basename(args[0])):
        index = 1
        while index < len(args) and args[index] in ('-B', '-u', '-I', '-s', '-E', '-O'):
            index += 1
        if args[index:index + 2] == ['-m', 'agent_pool_pkg.agent_pool']:
            index += 1
        elif index >= len(args) or os.path.basename(args[index]) not in (
            'agent-pool', 'agent-pool-v3', 'agent-pool-local', 'agent_pool.py'
        ):
            return None
    elif os.path.basename(args[0]) not in ('agent-pool', 'agent-pool-v3', 'agent-pool-local', 'agent_pool.py'):
        return None
    if index + 1 < len(args) and args[index + 1] in ('run', 'retry'):
        return index + 1
    return None


def scan_processes():
    """Return (pools_dict, worker_proc_counts)."""
    pools = {}
    worker_procs = {"kimi": 0, "qoder": 0}
    for entry in os.listdir("/proc"):
        if not entry.isdigit():
            continue
        try:
            cmdline = Path(f"/proc/{entry}/cmdline")
            if cmdline.stat().st_uid != os.getuid():
                continue
            raw = cmdline.read_bytes()
        except OSError:
            continue
        args = [a.decode("utf-8", "replace") for a in raw.split(b"\0") if a]
        if not args:
            continue
        base0 = os.path.basename(args[0])
        if (
            base0 in ("kimi", "kimi-cli")
            or any(os.path.basename(a) in ("kimi", "kimi-cli") for a in args[1:3])
        ):
            worker_procs["kimi"] += 1
        elif base0 == "qodercli":
            worker_procs["qoder"] += 1

        idx = _pool_command(args)
        if idx is None:
            continue
        flags = {}
        rest = args[idx + 1:]
        i = 0
        while i < len(rest):
            a = rest[i]
            if a.startswith("--"):
                if "=" in a:
                    k, v = a[2:].split("=", 1)
                    flags[k] = v
                elif i + 1 < len(rest) and not rest[i + 1].startswith("--"):
                    flags[a[2:]] = rest[i + 1]
                    i += 1
                else:
                    flags[a[2:]] = True
            i += 1
        report = flags.get("out-report") if args[idx] == 'retry' else None
        if not report:
            report = flags.get("report")
            if not report or report is True:
                continue
            if args[idx] == 'retry':
                source = Path(report)
                if not source.name:
                    continue
                report = str(source.with_name(source.stem + '.retry.json'))
        if report is True:
            continue
        try:
            report = _resolve_report_path(report, entry)
        except (OSError, RuntimeError, ValueError):
            continue
        info = pools.setdefault(report, {"pids": [], "flags": flags})
        info["pids"].append(int(entry))
    return pools, worker_procs


def collect_host_metrics(worker_procs):
    cpu_count = os.cpu_count() or 1
    load1 = load5 = load15 = 0.0
    try:
        parts = Path("/proc/loadavg").read_text(encoding="utf-8").split()
        load1, load5, load15 = float(parts[0]), float(parts[1]), float(parts[2])
    except (OSError, ValueError, IndexError):
        pass
    mem_total_kb = mem_avail_kb = 0
    try:
        for line in Path("/proc/meminfo").read_text(encoding="utf-8").splitlines():
            if line.startswith("MemTotal:"):
                mem_total_kb = int(line.split()[1])
            elif line.startswith("MemAvailable:"):
                mem_avail_kb = int(line.split()[1])
            if mem_total_kb and mem_avail_kb:
                break
    except (OSError, ValueError, IndexError):
        pass
    mem_total_gb = mem_total_kb / (1024.0 * 1024.0)
    mem_used_gb = max(0.0, (mem_total_kb - mem_avail_kb) / (1024.0 * 1024.0))
    mem_pct = round(mem_used_gb / mem_total_gb * 100.0, 1) if mem_total_gb > 0 else 0.0
    return {
        "cpu_count": cpu_count,
        "load1": round(load1, 2),
        "load5": round(load5, 2),
        "load15": round(load15, 2),
        "load_pct": round(min(100.0, load1 / cpu_count * 100.0), 1),
        "mem_total_gb": round(mem_total_gb, 1),
        "mem_used_gb": round(mem_used_gb, 1),
        "mem_pct": mem_pct,
        "worker_procs": worker_procs,
    }


def read_report(path):
    for _ in range(2):
        try:
            with open(path, encoding="utf-8") as f:
                return json.load(f)
        except FileNotFoundError:
            return None
        except (json.JSONDecodeError, OSError):
            time.sleep(0.05)
    return None


def _compute_sliding_rate(report_path, now, non_skip_done, wall_s, started_at):
    dq = _throughput_history[report_path]
    if dq and (dq[-1][2] != started_at or non_skip_done < dq[-1][1]):
        dq.clear()
    if not dq or (now - dq[-1][0]) >= 4.0 or dq[-1][1] != non_skip_done:
        dq.append((now, non_skip_done, started_at))
    cutoff = now - WINDOW_S
    while len(dq) > 2 and dq[0][0] < cutoff:
        dq.popleft()
    if len(dq) >= 2:
        dt = dq[-1][0] - dq[0][0]
        dn = dq[-1][1] - dq[0][1]
        if dt >= 30.0 and dn > 0:
            return round(dn / dt * 60.0, 2), True
    if wall_s and wall_s > 5.0 and non_skip_done > 0:
        return round(non_skip_done / wall_s * 60.0, 2), False
    return None, False


def build_pool_view(report_path, meta, proc, now):
    live = proc is not None
    view = {
        "report": report_path,
        "report_short": short_path(report_path),
        "label": meta["label"],
        "live": live,
        "stale": False,
        "pids": proc["pids"] if proc else [],
        "first_seen": meta.get("first_seen"),
    }
    r = read_report(report_path)
    if r is None:
        view.update(
            status="starting" if live else "missing",
            total=0, done=0, ok=0, skipped=0, fail=0,
            in_flight_count=0, pending=0,
            bucket_details=[], proxies=[], in_flight=[], error_breakdown={},
            provider_in_flight={},
        )
        return view

    raw_status = str(r.get("status") or ("running" if live else "done"))
    stale = (not live) and (raw_status == "running")
    status = "stale" if stale else raw_status

    tel = r.get("telemetry") or {}
    raw_in_flight = (r.get("in_flight") or []) if live else []
    in_flight_count = len(raw_in_flight) if live else 0
    total = int(r.get("total") or 0)
    done = int(r.get("done") or 0)
    ok_n = int(r.get("ok") or 0)
    skipped = int(r.get("skipped") or 0)
    fail_n = int(r.get("fail") or 0)
    pending = max(0, total - done - in_flight_count)
    wall_s = r.get("wall_s")
    started_at = r.get("started_at")

    bucket_limits = r.get("bucket_limits") or {}
    bucket_states = r.get("bucket_states") or {}
    by_bucket = tel.get("by_bucket") or {}
    in_flight_by_bucket = collections.Counter()
    provider_in_flight = collections.Counter()
    for w in raw_in_flight:
        bk = f"{w.get('backend', '')}/{w.get('model', '')}"
        in_flight_by_bucket[bk] += 1
        provider_in_flight[_infer_provider(w.get("backend"), w.get("model"))] += 1

    all_bks = sorted(set(bucket_limits.keys()) | set(bucket_states.keys()) | set(by_bucket.keys()) | set(in_flight_by_bucket.keys()))
    bucket_details = []
    for bk in all_bks:
        lim = int(bucket_limits.get(bk) or 0)
        inf = int(in_flight_by_bucket.get(bk) or 0)
        st = by_bucket.get(bk) or {}
        bs = bucket_states.get(bk) or {}
        disabled = bool(bs.get("disabled"))
        capped = bool(bs.get("capped"))
        starved = bool(live and pending > 0 and not disabled and not capped and lim >= 4 and inf < max(1, int(lim * 0.75)))
        bucket_details.append({
            "key": bk,
            "limit": lim,
            "in_flight": inf,
            "ok": int(st.get("ok") or 0),
            "fail": int(st.get("fail") or 0),
            "skipped": int(st.get("skipped") or 0),
            "tool_calls": int(st.get("tool_calls") or 0),
            "input_tokens": int(st.get("input_tokens") or 0),
            "output_tokens": int(st.get("output_tokens") or 0),
            "cache_read_tokens": int(st.get("cache_read_tokens") or 0),
            "starved": starved,
            "disabled": disabled,
            "disabled_reason": bs.get("disabled_reason"),
            "capped": capped,
            "tasks_dispatched": int(bs.get("tasks_dispatched") or 0),
            "max_tasks": bs.get("max_tasks"),
        })

    proxies = []
    rps = r.get("retry_proxies") or {}
    if not rps:
        bp = r.get("retry_proxy") or {}
        if bp.get("enabled"):
            rps = {bp.get("provider", "openai"): bp}
    proxy_in_tok = proxy_out_tok = proxy_cache_tok = 0
    proxy_429 = proxy_5xx = proxy_net = 0
    for pname, rp in sorted(rps.items()):
        if not isinstance(rp, dict) or not rp.get("enabled"):
            continue
        reqs = int(rp.get("requests") or 0)
        r429 = int(rp.get("retries_429") or 0)
        r5xx = int(rp.get("retries_5xx") or 0)
        rnet = int(rp.get("retries_net") or 0)
        rtot = int(rp.get("retries_total") or 0)
        pin = int(rp.get("input_tokens") or 0)
        pout = int(rp.get("output_tokens") or 0)
        pcache = int(rp.get("cache_read_tokens") or 0)
        proxy_in_tok += pin
        proxy_out_tok += pout
        proxy_cache_tok += pcache
        proxy_429 += r429
        proxy_5xx += r5xx
        proxy_net += rnet
        proxies.append({
            "provider": pname,
            "requests": reqs,
            "retries_total": rtot,
            "retries_429": r429,
            "retries_5xx": r5xx,
            "retries_net": rnet,
            "client_aborts": int(rp.get("client_aborts") or 0),
            "retry_ratio": round(rtot / reqs, 1) if reqs > 0 else 0.0,
            "input_tokens": pin,
            "output_tokens": pout,
            "cache_read_tokens": pcache,
        })

    in_tok = max(int(tel.get("total_input_tokens") or 0), proxy_in_tok)
    out_tok = max(int(tel.get("total_output_tokens") or 0), proxy_out_tok)
    cache_tok = max(int(tel.get("total_cache_read_tokens") or 0), proxy_cache_tok)
    cache_hit_pct = round(cache_tok / in_tok * 100.0, 1) if in_tok > 0 and cache_tok > 0 else None

    results = r.get("results") or []
    mem_injected_tasks = sum(1 for x in results if int(x.get("memory_injected") or 0) > 0)
    mem_injected_items = sum(int(x.get("memory_injected") or 0) for x in results)
    patches_count = sum(1 for x in results if x.get("patch"))

    non_skip_done = max(0, done - skipped)
    rate_per_min, rate_is_window = (
        _compute_sliding_rate(report_path, now, non_skip_done, wall_s, started_at) if live else (None, False)
    )
    eta_s = r.get("eta_s")
    if live and rate_per_min and rate_per_min > 0:
        remaining = max(0, total - done)
        eta_s = round(remaining / (rate_per_min / 60.0), 1)
    elif not live:
        eta_s = None

    view.update(
        version=r.get("version"),
        status=status,
        stale=stale,
        aborted_reason=r.get("aborted_reason"),
        total=total,
        done=done,
        ok=ok_n,
        skipped=skipped,
        fail=fail_n,
        in_flight_count=in_flight_count,
        pending=pending,
        started_at=started_at,
        updated_at=r.get("updated_at"),
        wall_s=wall_s,
        eta_s=eta_s,
        rate_per_min=rate_per_min,
        rate_is_window=rate_is_window,
        concurrency_requested=r.get("concurrency_requested"),
        concurrency_final=r.get("concurrency_final"),
        buckets=all_bks,
        bucket_details=bucket_details,
        provider_in_flight=dict(provider_in_flight),
        proxies=proxies,
        retries_429=proxy_429,
        retries_5xx=proxy_5xx,
        retries_net=proxy_net,
        in_flight=raw_in_flight,
        error_breakdown=r.get("error_breakdown") or {},
        latency_p50_s=tel.get("latency_p50_s"),
        latency_p95_s=tel.get("latency_p95_s"),
        retry_waste_s=tel.get("retry_waste_s"),
        credits=tel.get("total_credits"),
        cost_usd=tel.get("total_cost_usd"),
        tool_calls=int(tel.get("total_tool_calls") or 0),
        input_tokens=in_tok,
        output_tokens=out_tok,
        cache_read_tokens=cache_tok,
        cache_hit_pct=cache_hit_pct,
        memory_injected_tasks=mem_injected_tasks,
        memory_injected_items=mem_injected_items,
        patches_count=patches_count,
    )
    return view


def _resolve_log_dir(report_path, report_data):
    candidates = []
    if isinstance(report_data, dict):
        ld = report_data.get("log_dir")
        if ld:
            candidates.append(Path(ld))
    rp = Path(report_path)
    candidates.append(rp.parent / "logs")
    for c in candidates:
        if c.is_dir():
            return c
    return None


def build_pool_detail(report_path, state="all", offset=0, limit=None):
    with _lock:
        meta = _registry.get(report_path)
    if meta is None:
        return None
    if state not in ("all", "running", "fail", "ok", "skip"):
        raise ValueError(f"unsupported task state: {state}")
    offset = max(0, int(offset))
    if limit is not None:
        limit = max(1, min(500, int(limit)))
    procs, _ = scan_processes()
    live = report_path in procs
    r = read_report(report_path) or {}
    raw_status = str(r.get("status") or ("running" if live else "done"))
    stale = (not live) and (raw_status == "running")

    tasks = []
    task_counts = {"all": 0, "running": 0, "fail": 0, "ok": 0, "skip": 0}
    seen_ids = set()

    def add_task(task):
        tasks.append(task)
        task_counts["all"] += 1
        task_counts[task["state"]] += 1

    if live:
        for w in r.get("in_flight") or []:
            tid = str(w.get("id") or "")
            if not tid:
                continue
            seen_ids.add(tid)
            add_task({
                "id": tid,
                "state": "running",
                "elapsed_s": w.get("elapsed_s"),
                "idle_s": w.get("idle_s"),
                "attempt": w.get("attempt") or 1,
                "backend": w.get("backend") or "",
                "model": w.get("model") or "",
                "error": "",
                "patch": False,
            })

    for x in r.get("results") or []:
        tid = str(x.get("id") or "")
        if not tid or tid in seen_ids:
            continue
        ok = bool(x.get("ok"))
        skipped = bool(x.get("skipped"))
        task_state = "skip" if skipped else ("ok" if ok else "fail")
        add_task({
            "id": tid,
            "state": task_state,
            "elapsed_s": x.get("elapsed_s") or x.get("wall_s"),
            "attempt": x.get("attempts") or x.get("attempt") or 1,
            "backend": x.get("backend") or "",
            "model": x.get("model") or "",
            "error": str(x.get("error") or "")[:180],
            "patch": bool(x.get("patch")),
        })

    # Sort: running first (longest elapsed), then fail, then ok, then skip
    rank = {"running": 0, "fail": 1, "ok": 2, "skip": 3}
    tasks.sort(key=lambda t: (rank.get(t["state"], 9), -(float(t.get("elapsed_s") or 0))))
    filtered = tasks if state == "all" else [t for t in tasks if t["state"] == state]
    tasks_total = len(filtered)
    page = filtered[offset:] if limit is None else filtered[offset:offset + limit]

    retry_cmd = ""
    if task_counts["fail"] > 0:
        tasks_file = Path(report_path).parent / "tasks.json"
        if tasks_file.is_file():
            retry_cmd = f"agent-pool retry --model-pool default --report {shlex.quote(report_path)} --tasks {shlex.quote(str(tasks_file))}"
        else:
            retry_cmd = f"agent-pool retry --model-pool default --report {shlex.quote(report_path)}"

    return {
        "report": report_path,
        "report_short": short_path(report_path),
        "label": meta["label"],
        "live": live,
        "stale": stale,
        "status": "stale" if stale else raw_status,
        "total": int(r.get("total") or 0),
        "done": int(r.get("done") or 0),
        "retry_cmd": retry_cmd,
        "task_counts": task_counts,
        "tasks_total": tasks_total,
        "tasks_offset": offset,
        "has_more": offset + len(page) < tasks_total,
        "tasks": page,
    }


def _format_stream_line(raw_line):
    s = raw_line.strip()
    if not s.startswith("{"):
        return raw_line[:400]
    try:
        obj = json.loads(s)
    except Exception:
        return raw_line[:400]
    if not isinstance(obj, dict):
        return raw_line[:400]
    role = obj.get("role")
    if role == "assistant":
        parts = []
        txt = obj.get("content")
        if isinstance(txt, str) and txt.strip():
            parts.append(txt.strip().replace("\n", " ")[:240])
        elif isinstance(txt, list):
            for blk in txt:
                if isinstance(blk, dict) and blk.get("type") == "text" and blk.get("text"):
                    parts.append(str(blk["text"]).strip().replace("\n", " ")[:220])
        tcs = obj.get("tool_calls") or []
        if isinstance(tcs, list) and tcs:
            names = []
            for tc in tcs[:4]:
                fn = (tc.get("function") or {}) if isinstance(tc, dict) else {}
                nm = fn.get("name") or tc.get("name") or "tool"
                names.append(str(nm))
            parts.append("-> " + ", ".join(names))
        return "[assistant] " + (" | ".join(parts) if parts else "(step)")
    if role == "tool":
        content = str(obj.get("content") or "").strip().replace("\n", " \\n ")
        return f"[tool] {content[:240]}"
    if role == "meta":
        return f"[meta] {obj.get('type', '')} {obj.get('version', '')}".strip()
    return raw_line[:360]


def read_task_log_tail(report_path, task_id, max_lines=140):
    with _lock:
        if report_path not in _registry:
            return {"ok": False, "error": "unknown pool report"}
    if not task_id or not _SAFE_TASK_ID_RE.fullmatch(task_id) or ".." in task_id:
        return {"ok": False, "error": "invalid task_id"}
    r = read_report(report_path) or {}
    log_dir = _resolve_log_dir(report_path, r)
    if log_dir is None:
        return {"ok": False, "error": "该池没有日志目录 (logs/)"}
    matches = sorted(
        (p for p in log_dir.glob(f"{task_id}.*") if p.is_file() and p.name.endswith(".log")),
        key=lambda p: p.stat().st_mtime,
        reverse=True,
    )
    if not matches:
        return {"ok": False, "error": f"未找到任务 {task_id} 的日志文件"}
    target = matches[0]
    try:
        size = target.stat().st_size
        with open(target, "rb") as f:
            if size > 131072:
                f.seek(size - 131072)
            raw = f.read().decode("utf-8", "replace")
        lines = [_format_stream_line(ln) for ln in raw.splitlines()[-max_lines:] if ln.strip()]
        return {"ok": True, "log_file": target.name, "size_bytes": size, "tail": "\n".join(lines)}
    except OSError as exc:
        return {"ok": False, "error": str(exc)}


_last_live = None


def _report_signature(report_path):
    try:
        st = os.stat(report_path)
        return st.st_mtime_ns, st.st_size
    except OSError:
        return None


def _recent_history(registry_items, procs):
    candidates = []
    for rp, meta in registry_items:
        if rp in procs:
            continue
        signature = _report_signature(rp)
        mtime_ns = signature[0] if signature is not None else int(
            (meta.get("last_live_at") or meta.get("first_seen") or 0) * 1e9
        )
        candidates.append((mtime_ns, rp, meta, signature))
    candidates.sort(key=lambda item: item[0], reverse=True)
    return candidates[:FINISHED_LIMIT]


def _cached_history_view(report_path, meta, signature, now):
    with _lock:
        cached = _history_view_cache.get(report_path)
        if cached is not None and cached[0] == signature:
            return cached[1]
    view = build_pool_view(report_path, meta, None, now)
    with _lock:
        _history_view_cache[report_path] = (signature, view)
    return view


def _invalidate_collect_cache():
    global _collect_cache_at
    _collect_cache_at = 0.0


def recent_outcomes():
    """Read only aggregate numbers from the newest pipeline receipts."""
    root = Path(os.environ.get("AGENT_POOL_STATE", Path.home() / ".local/state/agent-pool"))
    fields = ("updated_at", "planned", "gated", "cases", "recovered", "recovery_pct", "pass_pct",
              "reject_pct", "fixes_per_100", "merged", "published", "merge_pct",
              "regression_pct", "regression_observed", "fixes", "held", "pending")
    records = []
    for path in (root / "outcomes").glob("*.json"):
        try:
            if not path.is_symlink() and re.fullmatch("[0-9a-f]{64}", path.stem):
                records.append((path.stat().st_mtime, path))
        except OSError:
            continue
    outcomes = []
    for _, path in sorted(records, reverse=True)[:10]:
        try:
            data = json.loads(path.read_text())
            if not isinstance(data, dict) or data.get("status") not in ("running", "partial", "done", "deferred", "blocked"):
                continue
            row = {key: data.get(key) if type(data.get(key)) in (int, float) else None for key in fields}
            gains = [n for n in data.get("gains_pct", []) if type(n) in (int, float)]
            outcomes.append(dict(row, id=path.stem[:10], status=data["status"],
                                 gain_min=min(gains, default=None), gain_max=max(gains, default=None)))
        except (OSError, TypeError, ValueError):
            continue
    return outcomes


def _import_receipts(now):
    """Drain explicit, local completion receipts even if no dashboard was open."""
    inbox = Path(os.environ.get('AGENT_POOL_STATE', Path.home() / '.local/state/agent-pool')) / 'monitor-inbox'
    consumed = []
    for receipt in inbox.glob('*.json'):
        try:
            if receipt.is_symlink() or receipt.stat().st_uid != os.getuid() or receipt.stat().st_size > 8192:
                continue
            if not re.fullmatch('[0-9a-f]{64}', receipt.stem):
                continue
            data = json.loads(receipt.read_text())
            path = Path(data['report'])
            if not path.is_absolute() or path.name != 'pool_report.json' or path.resolve() != path:
                continue
            st = path.stat()
            if not path.is_file() or st.st_uid != os.getuid() or st.st_mtime_ns != data['mtime_ns']:
                continue
            if st.st_mtime < now - RETENTION_S:
                continue
            rp = str(path)
            _registry.setdefault(rp, dict(label=make_label(rp), first_seen=st.st_mtime, last_live_at=st.st_mtime))
            consumed.append(receipt)
        except (OSError, ValueError, KeyError, TypeError, RuntimeError):
            continue
    return consumed


def _collect_fresh():
    global _last_live
    now = time.time()
    procs, worker_procs = scan_processes()
    host = collect_host_metrics(worker_procs)
    with _lock:
        receipts = _import_receipts(now)
        changed = bool(receipts)
        for rp in procs:
            meta = _registry.get(rp)
            if meta is None:
                _registry[rp] = {"label": make_label(rp), "first_seen": now, "last_live_at": now}
                changed = True
            else:
                meta["last_live_at"] = now
        live_set = set(procs)
        if changed or live_set != _last_live:
            _last_live = live_set
            save_registry()
            for receipt in receipts:
                try:
                    receipt.unlink(missing_ok=True)
                except OSError:
                    pass
        registry_items = list(_registry.items())
        finished_total = sum(1 for rp in _registry if rp not in procs)

    recent_history = _recent_history(registry_items, procs)
    items = [build_pool_view(rp, meta, procs[rp], now) for rp, meta in registry_items if rp in procs]
    items.extend(_cached_history_view(rp, meta, signature, now) for _, rp, meta, signature in recent_history)
    items.sort(key=lambda v: (not v["live"], -(v.get("updated_at") or v.get("first_seen") or 0)))
    live_views = [v for v in items if v["live"]]
    finished = [v for v in items if not v["live"]]

    totals = {
        k: sum(v.get(k) or 0 for v in live_views)
        for k in (
            "total", "done", "ok", "skipped", "fail", "in_flight_count", "pending",
            "input_tokens", "output_tokens", "cache_read_tokens", "tool_calls",
            "retries_429", "retries_5xx", "retries_net",
        )
    }
    prov_inf = collections.Counter()
    for v in live_views:
        for pk, cnt in (v.get("provider_in_flight") or {}).items():
            prov_inf[pk] += cnt
    totals["by_provider_in_flight"] = dict(prov_inf)
    totals["rate_per_min"] = round(sum(float(v.get("rate_per_min") or 0.0) for v in live_views), 2)
    totals["cache_hit_pct"] = (
        round(totals["cache_read_tokens"] / totals["input_tokens"] * 100.0, 1)
        if totals["input_tokens"] > 0 and totals["cache_read_tokens"] > 0
        else None
    )
    totals["pools_live"] = len(live_views)
    totals["pools_finished"] = finished_total

    with _lock:
        if not _global_series or (now - _global_series[-1]["ts"]) >= 4.0:
            _global_series.append({
                "ts": round(now, 1),
                "rate": totals["rate_per_min"],
                "in_flight": totals["in_flight_count"],
            })
        series = list(_global_series)

    quota_snap = _quota_ledger.snapshot() if _quota_ledger is not None else None
    if quota_snap is not None:
        quota_snap["sync_status"] = dict(_sync_status)
    return {
        "now": now,
        "host": host,
        "series": series,
        "totals": totals,
        "outcomes": recent_outcomes(),
        "quota": quota_snap,
        "pools": live_views + finished,
    }


def collect():
    global _collect_cache_at, _collect_cache_data
    now = time.monotonic()
    if _collect_cache_data is not None and now - _collect_cache_at < COLLECT_CACHE_TTL_S:
        return _collect_cache_data
    with _collect_lock:
        now = time.monotonic()
        if _collect_cache_data is not None and now - _collect_cache_at < COLLECT_CACHE_TTL_S:
            return _collect_cache_data
        data = _collect_fresh()
        _collect_cache_data = data
        _collect_cache_at = time.monotonic()
        return data


class Handler(BaseHTTPRequestHandler):
    server_version = "AgentPoolMonitor/3.0"

    def _send(self, code, body, ctype, cache="no-store"):
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", cache)
        self.end_headers()
        self.wfile.write(body)

    def _send_json(self, code, obj):
        self._send(code, json.dumps(obj, ensure_ascii=False).encode("utf-8"), "application/json; charset=utf-8")

    def do_GET(self):
        parsed = urllib.parse.urlsplit(self.path)
        path = parsed.path
        qs = urllib.parse.parse_qs(parsed.query)

        if path == "/api/pools":
            self._send_json(200, collect())
            return
        if path == "/api/quota":
            snap = _quota_ledger.snapshot() if _quota_ledger is not None else {"providers": {}}
            self._send_json(200, snap)
            return
        if path == "/api/pool/detail":
            rep = (qs.get("report") or [""])[0]
            try:
                state = (qs.get("state") or ["all"])[0]
                offset = max(0, int((qs.get("offset") or ["0"])[0]))
                limit = max(1, min(500, int((qs.get("limit") or [str(DETAIL_PAGE_LIMIT)])[0]))) if "limit" in qs else None
                detail = build_pool_detail(rep, state=state, offset=offset, limit=limit)
            except (TypeError, ValueError) as exc:
                self._send_json(400, {"ok": False, "error": str(exc)})
                return
            if detail is None:
                self._send_json(404, {"ok": False, "error": "pool not found"})
                return
            self._send_json(200, detail)
            return
        if path == "/api/pool/task-log":
            rep = (qs.get("report") or [""])[0]
            tid = (qs.get("task_id") or [""])[0]
            try:
                lines = max(20, min(400, int((qs.get("lines") or ["140"])[0])))
            except ValueError:
                lines = 140
            res = read_task_log_tail(rep, tid, max_lines=lines)
            self._send_json(200 if res.get("ok") else 404, res)
            return
        if path.startswith("/assets/fonts/"):
            fname = path.split("/")[-1]
            if fname in ALLOWED_FONTS:
                fpath = FONT_DIR / fname
                if fpath.is_file():
                    self._send(200, fpath.read_bytes(), "font/woff2", cache="public, max-age=86400")
                    return
            self.send_error(404)
            return
        if path in ("/", "/index.html"):
            body = UI_HTML.read_bytes()
            self._send(200, body, "text/html; charset=utf-8")
            return
        if path == "/healthz":
            self._send(200, b"ok", "text/plain; charset=utf-8")
            return
        self.send_error(404)

    def _read_json_body(self, limit=65536):
        length = int(self.headers.get("Content-Length", "0"))
        raw = self.rfile.read(min(length, limit)) if length > 0 else b"{}"
        return json.loads(raw.decode("utf-8") or "{}")

    def do_POST(self):
        path = self.path.split("?", 1)[0]
        if path == "/api/pool/remove":
            try:
                payload = self._read_json_body()
                rep = str(payload.get("report") or "")
                procs, _ = scan_processes()
                if rep in procs:
                    self._send_json(409, {"ok": False, "error": "不能移除仍在运行的池"})
                    return
                with _lock:
                    if rep not in _registry:
                        self._send_json(404, {"ok": False, "error": "未找到该历史记录"})
                        return
                    del _registry[rep]
                    _history_view_cache.pop(rep, None)
                    save_registry()
                _invalidate_collect_cache()
                self._send_json(200, {"ok": True})
                return
            except Exception as exc:
                self._send_json(400, {"ok": False, "error": str(exc)})
                return

        if path == "/api/quota/sync" and _quota_ledger is not None:
            try:
                payload = self._read_json_body()
                prov = str(payload.get("provider") or "all").strip().lower()
                if prov in ("qoder", "all"):
                    rq = _run_qoder_sync(reason="manual")
                    res = {"ok": bool(rq.get("ok")), "qoder": rq} if prov == "all" else rq
                    code = 200 if res["ok"] else 500
                else:
                    raise ValueError(f"auto-sync not supported for {prov}")
                _invalidate_collect_cache()
                self._send_json(code, res)
                return
            except Exception as exc:
                self._send_json(400, {"ok": False, "error": str(exc)})
                return

        if path == "/api/quota/calibrate" and _quota_ledger is not None:
            try:
                payload = self._read_json_body()
                prov = str(payload.get("provider") or "").strip().lower()
                if not prov:
                    raise ValueError("provider required")
                view = _quota_ledger.calibrate(
                    prov,
                    used=payload.get("used"),
                    limit=payload.get("limit"),
                    used_pct=payload.get("used_pct"),
                    remaining_pct=payload.get("remaining_pct"),
                    switch_pct=payload.get("switch_pct"),
                )
                _invalidate_collect_cache()
                self._send_json(200, {"ok": True, "provider": view})
                return
            except Exception as exc:
                self._send_json(400, {"ok": False, "error": str(exc)})
                return

        self.send_error(404)

    def log_message(self, fmt, *args):
        pass


def primary_ip():
    try:
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        try:
            s.connect(("10.255.255.1", 1))
            return s.getsockname()[0]
        finally:
            s.close()
    except OSError:
        return "0.0.0.0"


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--host", default="127.0.0.1", help="Bind host (default 127.0.0.1)")
    ap.add_argument("--port", type=int, default=8130)
    args = ap.parse_args()
    load_registry()
    if _quota_ledger is not None:
        threading.Thread(target=_quota_autosync_loop, daemon=True, name="quota-autosync").start()
    host = args.host or "127.0.0.1"
    srv = _ReuseThreadingHTTPServer((host, args.port), Handler)
    print(f"agent-pool monitor v3.0 listening on http://{host}:{args.port}/", flush=True)
    srv.serve_forever()


if __name__ == "__main__":
    main()
