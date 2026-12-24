#!/usr/bin/env python3
from __future__ import annotations

import collections
import concurrent.futures
import importlib.util
import json
import os
import sys
import tempfile
import time
import unittest
from pathlib import Path
from unittest import mock

MONITOR_PATH = Path(__file__).resolve().parent.parent / "monitor" / "monitor.py"
SPEC = importlib.util.spec_from_file_location("agent_pool_monitor", MONITOR_PATH)
assert SPEC and SPEC.loader
monitor = importlib.util.module_from_spec(SPEC)
sys.modules["agent_pool_monitor"] = monitor
SPEC.loader.exec_module(monitor)


class MonitorScalingTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temp_dir = tempfile.TemporaryDirectory()
        self.root = Path(self.temp_dir.name)
        monitor.REGISTRY = self.root / "pools.json"
        monitor._registry = {}
        monitor._history_view_cache = {}
        monitor._collect_cache_at = 0.0
        monitor._collect_cache_data = None
        monitor._last_live = None
        monitor._global_series = collections.deque(maxlen=180)
        monitor._throughput_history = collections.defaultdict(lambda: collections.deque(maxlen=180))
        monitor._quota_ledger = None

    def tearDown(self) -> None:
        self.temp_dir.cleanup()

    def write_report(self, name: str, index: int, status: str = "done") -> Path:
        path = self.root / name
        result = {
            "id": f"task-{index}",
            "ok": status != "failed",
            "skipped": False,
            "elapsed_s": index,
        }
        path.write_text(json.dumps({
            "status": status,
            "total": 1,
            "done": 0 if status == "running" else 1,
            "ok": 0 if status == "failed" else 1,
            "fail": 1 if status == "failed" else 0,
            "updated_at": index,
            "started_at": index,
            "wall_s": 10,
            "results": [] if status == "running" else [result],
            "in_flight": [],
            "telemetry": {},
        }))
        timestamp = 1_700_000_000 + index * 10
        os.utime(path, (timestamp, timestamp))
        return path

    def register(self, path: Path, index: int) -> None:
        monitor._registry[str(path)] = {
            "label": path.stem,
            "first_seen": index,
            "last_live_at": index,
        }

    def test_collect_reads_only_visible_history_and_reuses_unchanged_views(self) -> None:
        history = [self.write_report(f"history-{i}.json", i) for i in range(60)]
        live = self.write_report("live.json", 100, status="running")
        for i, path in enumerate(history):
            self.register(path, i)
        self.register(live, 100)
        procs = {str(live): {"pids": [123], "flags": {}}}
        reads = []
        original_read = monitor.read_report

        def counted_read(path):
            reads.append(path)
            return original_read(path)

        with mock.patch.object(monitor, "scan_processes", return_value=(procs, {"kimi": 0, "qoder": 0})), \
             mock.patch.object(monitor, "collect_host_metrics", return_value={}), \
             mock.patch.object(monitor, "read_report", side_effect=counted_read):
            first = monitor._collect_fresh()
            self.assertEqual(len(first["pools"]), 51)
            self.assertEqual(first["totals"]["pools_finished"], 60)
            self.assertEqual(len(reads), 51)
            self.assertNotIn(str(history[0]), {pool["report"] for pool in first["pools"]})

            reads.clear()
            monitor._collect_fresh()
            self.assertEqual(reads, [str(live)])

            changed = history[-1]
            changed.write_text(json.dumps({"status": "done", "total": 2, "done": 2, "ok": 2, "updated_at": 999}))
            timestamp = 1_700_000_100
            os.utime(changed, (timestamp, timestamp))
            reads.clear()
            monitor._collect_fresh()
            self.assertEqual(set(reads), {str(live), str(changed)})

    def test_collect_coalesces_concurrent_requests(self) -> None:
        calls = 0

        def fake_collect():
            nonlocal calls
            calls += 1
            time.sleep(0.05)
            return {"calls": calls}

        with mock.patch.object(monitor, "_collect_fresh", side_effect=fake_collect):
            with concurrent.futures.ThreadPoolExecutor(max_workers=8) as executor:
                results = list(executor.map(lambda _: monitor.collect(), range(8)))
            self.assertEqual(calls, 1)
            self.assertTrue(all(result is results[0] for result in results))

            monitor.collect()
            self.assertEqual(calls, 1)
            monitor._collect_cache_at -= monitor.COLLECT_CACHE_TTL_S + 1
            monitor.collect()
            self.assertEqual(calls, 2)

    def test_detail_paginates_without_losing_state_counts(self) -> None:
        path = self.root / "detail.json"
        results = [
            {"id": "ok-1", "ok": True},
            {"id": "fail-1", "ok": False, "error": "first"},
            {"id": "skip-1", "ok": True, "skipped": True},
            {"id": "ok-2", "ok": True},
            {"id": "fail-2", "ok": False, "error": "second"},
            {"id": "ok-3", "ok": True},
        ]
        path.write_text(json.dumps({"status": "done", "total": 6, "done": 6, "ok": 4, "fail": 2, "results": results}))
        self.register(path, 1)

        with mock.patch.object(monitor, "scan_processes", return_value=({}, {"kimi": 0, "qoder": 0})):
            first = monitor.build_pool_detail(str(path), state="fail", offset=0, limit=1)
            self.assertEqual(first["task_counts"], {"all": 6, "running": 0, "fail": 2, "ok": 3, "skip": 1})
            self.assertEqual(first["tasks_total"], 2)
            self.assertEqual(len(first["tasks"]), 1)
            self.assertTrue(first["has_more"])
            self.assertIn("agent-pool retry", first["retry_cmd"])

            second = monitor.build_pool_detail(str(path), state="fail", offset=1, limit=1)
            self.assertEqual(len(second["tasks"]), 1)
            self.assertFalse(second["has_more"])
            self.assertNotEqual(first["tasks"][0]["id"], second["tasks"][0]["id"])

            legacy = monitor.build_pool_detail(str(path))
            self.assertEqual(len(legacy["tasks"]), 6)
            with self.assertRaises(ValueError):
                monitor.build_pool_detail(str(path), state="unknown")


if __name__ == "__main__":
    unittest.main()


def test_outcomes_only_returns_aggregate_data(tmp_path, monkeypatch):
    monkeypatch.setenv("AGENT_POOL_STATE", str(tmp_path))
    root = tmp_path / "outcomes"
    root.mkdir()
    (root / ("a" * 64 + ".json")).write_text(json.dumps(dict(
        status="done", planned=3, gated=2, gains_pct=[7, 12], prompt="unpublished", votes=["private"])))
    (root / ("b" * 64 + ".json")).write_text("invalid")
    first, = monitor.recent_outcomes()
    assert (first["planned"], first["gain_min"], first["gain_max"]) == (3, 7, 12)
    assert first["regression_pct"] is None and "prompt" not in first and "votes" not in first
