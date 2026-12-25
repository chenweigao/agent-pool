"""Share bounded admissions across concurrent pipeline coordinators."""

from __future__ import annotations

import math
import os
import re
import time
from datetime import datetime
from pathlib import Path

if __package__:
    from . import delivery as d
    from . import quota_ledger
else:
    import delivery as d
    import quota_ledger


MODEL_ROUTE = re.compile(r"(?:kimi|qoder)/[^,\s]+")


class Deferred(Exception):
    """No safe capacity. The queue remains resumable."""


def home():
    return Path(os.environ.get("AGENT_POOL_STATE", Path.home() / ".local/state/agent-pool"))


def capacity(policy, stage, count, *, reserve=False):
    """Issue one batch against a fresh provider observation under a process lock.

    Reconcile reservations only when the provider has reported a newer measurement.
    Estimates are admission bounds, not evidence of billed usage.
    Every route names one explicit backend/model in delivery.run_pool syntax.
    """
    budget = policy["budget"]
    cap = float(budget.get("cutoff_pct", 90))
    margin = float(budget.get("reserve_pct", 10)) if stage == "edit" else 0
    price = float(budget["cost_pct"][stage])
    if not (0 < price <= cap <= 100 and 0 <= margin < cap and count > 0):
        raise ValueError("Invalid capacity policy")
    for route in budget["routes"]:
        model = route.get("model")
        if not isinstance(model, str) or not MODEL_ROUTE.fullmatch(model):
            raise ValueError(f"Route needs one explicit backend/model: {model!r}")
    root = home() / "admissions"
    with d.lock(root / "lock", blocking=True):
        providers = quota_ledger.snapshot()["providers"]
        path = root / "reserved.json"
        pending = d.load(path) if path.exists() else {}
        now = time.time()
        cutoff = budget.get("deadline")
        seconds = datetime.fromisoformat(cutoff).timestamp() - now if cutoff else None
        if seconds is not None and seconds <= 0:
            raise Deferred("Deadline reached")
        for route in budget["routes"]:
            if stage not in route.get("stages", ["edit", "repair", "review"]):
                continue
            model = route["model"]
            backend, model_id = model.split("/", 1)
            provider = route.get("provider") or quota_ledger.normalize_provider(backend, model_id)
            entry = providers.get(provider) or {}
            stamp = max(entry.get("synced_at") or 0, entry.get("calibrated_at") or 0)
            used = entry.get("used_pct")
            if (
                entry.get("auth_expired")
                or entry.get("sync_error")
                or not stamp
                or not 0 <= now - stamp <= budget.get("max_age_s", 900)
                or used is None
                or not 0 <= used <= 100
            ):
                continue
            record = pending.get(provider, {})
            held = record.get("points", 0) if record.get("stamp") == stamp else 0
            limit = min(cap, float(entry.get("switch_pct") or cap)) - margin
            available = math.floor((limit - used - held + 1e-9) / price)
            if available <= 0:
                continue
            workers = min(policy.get("concurrency", 4), count, available)
            if seconds:
                workers = min(workers, max(1, math.ceil(available * budget["duration_s"][stage] / seconds)))
            batch = min(count, available, workers * int(policy.get("batch_waves", 1)))
            if batch < 1:
                raise ValueError("Non-positive concurrency")
            if reserve:
                pending[provider] = dict(stamp=stamp, points=held + batch * price)
                d.save(path, pending)
            return dict(
                model_pool=model,
                concurrency=workers,
                quota_switch_pct=limit,
                capacity=available,
                batch=batch,
                provider=provider,
                planned_pct=batch * price,
            )
    raise Deferred(f"No fresh quota with room for {stage}")


def dispatch(folder, tasks, cfg, stage, runner):
    """Resume already recorded results before reserving any additional workers."""
    results = {}
    queue = []
    for task in tasks:
        receipt = folder / "results" / (task["id"] + ".json")
        if receipt.exists():
            cached = d.load(receipt)
            row = cached["row"]
            if cached["key"] != d.digest(task):
                raise ValueError("Task changed within a stage")
            if any(d.sha(file) != sha for file, sha in cached["artifacts"].items()):
                raise ValueError("Stage output changed")
            results[task["id"]] = row
        else:
            queue.append(task)
    while queue:
        grant = capacity(cfg, stage, len(queue), reserve=True)
        batch, queue = queue[: grant["batch"]], queue[grant["batch"] :]
        dest = folder / ("batch-" + batch[0]["id"])
        d.save(dest / "allocation.json", grant)
        rows = runner(dest, batch, dict(cfg, **grant))
        for task in batch:
            tid = task["id"]
            row = rows[tid]
            files = {row[k]: d.sha(row[k]) for k in ("patch", "out") if row.get(k) and row.get("ok")}
            d.save(
                folder / "results" / (tid + ".json"),
                {"key": d.digest(task), "row": row, "artifacts": files, "stage": stage, "route": grant["model_pool"]},
            )
            results[tid] = row
    return results
