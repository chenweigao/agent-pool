#!/usr/bin/env python3
"""Unit tests for agent-pool CLI engine (v2.0.0)."""
from __future__ import annotations

import http.client
import http.server
import importlib.util
import json
import os
import socket
import sys
import tempfile
import threading
import time
import tomllib
import unittest
from pathlib import Path

SCRIPT_PATH = Path(__file__).resolve().parent.parent / "scripts" / "agent_pool.py"
SPEC = importlib.util.spec_from_file_location("agent_pool", SCRIPT_PATH)
assert SPEC and SPEC.loader
agent_pool = importlib.util.module_from_spec(SPEC)
sys.modules["agent_pool"] = agent_pool
SPEC.loader.exec_module(agent_pool)


class ModelResolutionTests(unittest.TestCase):
    def test_defaults_per_backend(self) -> None:
        self.assertEqual(agent_pool.resolve_model("kimi", None), "openai/gpt-4.1")
        self.assertEqual(agent_pool.resolve_model("kimi", "gpt-4.1"), "openai/gpt-4.1")
        self.assertEqual(agent_pool.resolve_model("qoder", None), "auto")
        self.assertEqual(agent_pool.resolve_model("qoder", "fast"), "fast")
        args = agent_pool.build_parser().parse_args(["run", "--backend", "qoder", "--tasks", "x.json"])
        self.assertEqual(args.mode, "yolo")
        self.assertIsNone(args.idle_timeout)
        self.assertIsNone(args.timeout)
        self.assertFalse(args.no_kimi_infinite_retry)
        p_args = agent_pool.build_parser().parse_args(["probe", "--backend", "kimi"])
        self.assertFalse(p_args.kimi_infinite_retry)

    def test_aliases_and_passthrough(self) -> None:
        self.assertEqual(agent_pool.resolve_model("kimi", "claude-sonnet"), "anthropic/claude-sonnet-4")
        self.assertEqual(agent_pool.resolve_model("kimi", "secondary/custom-model"), "secondary/custom-model")
        self.assertEqual(agent_pool.resolve_model("kimi", "custom/my-model"), "custom/my-model")
        self.assertEqual(agent_pool.resolve_model("qoder", "ultimate"), "ultimate")
        self.assertEqual(agent_pool.resolve_model("qoder", "FAST"), "fast")
        self.assertEqual(agent_pool.resolve_model("qoder", "auto"), "auto")

    def test_parse_bucket_limits(self) -> None:
        parsed = agent_pool.parse_bucket_limits("qoder/auto=12, qoder/fast:10, kimi/gpt-4.1=24")
        self.assertEqual(parsed, {
            "qoder/auto": 12,
            "qoder/fast": 10,
            "kimi/openai/gpt-4.1": 24,
        })


class ErrorClassificationTests(unittest.TestCase):
    def test_retryable_classes(self) -> None:
        self.assertEqual(agent_pool.classify_error(1, "", "HTTP 429 Too Many Requests"), "RATE_LIMIT")
        self.assertEqual(agent_pool.classify_error(1, "[Error] fetch failed", ""), "NETWORK_TRANSIENT")
        self.assertEqual(agent_pool.classify_error(-1, "", "", timed_out=True), "TIMEOUT")
        self.assertEqual(agent_pool.classify_error(-9, "", "", idle_timed_out=True), "IDLE_TIMEOUT")
        self.assertEqual(agent_pool.classify_error(0, "plain prose", "", output_invalid=True), "INVALID_OUTPUT")
        self.assertEqual(agent_pool.classify_error(0, "", "bad", verify_failed=True), "VERIFY_FAILED")
        self.assertEqual(agent_pool.classify_error(137, "", "Killed"), "PROCESS_CRASH")

    def test_fatal_classes_fail_fast(self) -> None:
        self.assertEqual(agent_pool.classify_error(1, "", "Error 401 Unauthorized: invalid api key"), "AUTH_ERROR")
        self.assertEqual(agent_pool.classify_error(1, "", "error: Cannot combine --prompt with --auto."), "BAD_CONFIG")
        self.assertEqual(agent_pool.classify_error(42, "", ""), "BAD_CONFIG")


class StreamJsonParserTests(unittest.TestCase):
    def test_parses_kimi_multi_turn_stream_json(self) -> None:
        raw = "\n".join([
            json.dumps({"role": "meta", "type": "system.version", "version": "2.10.0"}),
            json.dumps({"role": "assistant", "content": "Checking file..."}),
            json.dumps({"role": "assistant", "tool_calls": [{"id": "c1", "function": {"name": "Read"}}]}),
            json.dumps({"role": "tool", "tool_call_id": "c1", "content": "file body"}),
            json.dumps({"role": "assistant", "content": '[{"id":"A1","ok":true}]'}),
            json.dumps({"role": "meta", "type": "session.resume_hint", "session_id": "session_123"}),
        ])
        parsed = agent_pool.parse_kimi_stream_json(raw)
        self.assertTrue(parsed["parsed_stream_json"])
        self.assertEqual(parsed["tool_calls"], 1)
        self.assertEqual(parsed["session_id"], "session_123")
        self.assertEqual(parsed["final_text"], '[{"id":"A1","ok":true}]')
        self.assertEqual(parsed["errors"], [])

    def test_parses_qoder_stream_json_and_telemetry(self) -> None:
        raw = "\n".join([
            json.dumps({"type": "system", "subtype": "init", "session_id": "qsess-1"}),
            json.dumps({
                "type": "assistant",
                "message": {
                    "role": "assistant",
                    "content": [
                        {"type": "tool_use", "id": "t1", "name": "Read", "input": {"file_path": "a.py"}},
                        {"type": "tool_use", "id": "t2", "name": "Grep", "input": {"pattern": "foo"}},
                    ],
                },
                "session_id": "qsess-1",
            }),
            json.dumps({
                "type": "assistant",
                "message": {
                    "role": "assistant",
                    "content": [{"type": "text", "text": '[{"id":"Q1","ok":true}]'}],
                },
                "session_id": "qsess-1",
            }),
            json.dumps({
                "type": "result",
                "subtype": "success",
                "is_error": False,
                "num_turns": 2,
                "result": '[{"id":"Q1","ok":true}]',
                "total_credits": 2.75,
                "total_cost_usd": 0.012,
                "usage": {"input_tokens": 1200, "output_tokens": 300, "cache_read_input_tokens": 800},
                "permission_denials": [{"tool_name": "Bash"}],
                "session_id": "qsess-1",
            }),
        ])
        parsed = agent_pool.parse_qoder_stream_json(raw)
        self.assertTrue(parsed["parsed_stream_json"])
        self.assertEqual(parsed["tool_calls"], 2)
        self.assertEqual(parsed["num_turns"], 2)
        self.assertEqual(parsed["session_id"], "qsess-1")
        self.assertAlmostEqual(parsed["credits"], 2.75)
        self.assertAlmostEqual(parsed["cost_usd"], 0.012)
        self.assertEqual(parsed["input_tokens"], 1200)
        self.assertEqual(parsed["output_tokens"], 300)
        self.assertEqual(parsed["cache_read_tokens"], 800)
        self.assertEqual(parsed["permission_denials"], 1)
        self.assertEqual(parsed["final_text"], '[{"id":"Q1","ok":true}]')
        self.assertEqual(parsed["errors"], [])

    def test_qoder_parser_plain_text_fallback(self) -> None:
        parsed = agent_pool.parse_qoder_stream_json("OK\n")
        self.assertFalse(parsed["parsed_stream_json"])
        self.assertEqual(parsed["final_text"], "OK")


class StreamingSubprocessTests(unittest.TestCase):
    def test_idle_timeout_kills_fast_and_preserves_partial_stdout(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            stream_log = Path(td) / "live.stream.log"
            t0 = time.monotonic()
            seen = {"bytes": 0}
            rc, out, _err, hard_to, idle_to = agent_pool._run_streaming_subprocess(
                [sys.executable, "-u", "-c", "import time; print('LINE_BEFORE_HANG', flush=True); time.sleep(30)"],
                cwd=td,
                env=dict(os.environ),
                timeout_s=15,
                idle_timeout_s=1,
                on_activity=lambda n: seen.__setitem__("bytes", seen["bytes"] + n),
                stream_log_path=stream_log,
            )
            dt = time.monotonic() - t0
            self.assertTrue(idle_to)
            self.assertFalse(hard_to)
            self.assertLess(dt, 6.0)
            self.assertIn("LINE_BEFORE_HANG", out)
            self.assertGreater(seen["bytes"], 0)
            self.assertIn("LINE_BEFORE_HANG", stream_log.read_text(encoding="utf-8"))
            self.assertNotEqual(rc, 0)


class JsonExtractionTests(unittest.TestCase):
    def test_extracts_fenced_json_array_with_required_keys(self) -> None:
        text = (
            "Analysis complete.\n"
            "```json\n"
            '[{"id": "F1", "severity": "high", "note": "bracket [inside] string"}]\n'
            "```\n"
        )
        arr = agent_pool.extract_json_value(text, expect="json-array", min_items=1, required_keys=["id", "severity"])
        self.assertIsInstance(arr, list)
        self.assertEqual(arr[0]["id"], "F1")
        self.assertEqual(arr[0]["note"], "bracket [inside] string")

    def test_allows_min_items_zero_and_enforces_max_items(self) -> None:
        arr = agent_pool.extract_json_value("[]", expect="json-array", min_items=0, max_items=5, required_keys=["id"])
        self.assertEqual(arr, [])
        too_many = agent_pool.extract_json_value('[{"id":1},{"id":2},{"id":3}]', expect="json-array", min_items=0, max_items=2, required_keys=["id"])
        self.assertIsNone(too_many)

    def test_extracts_last_balanced_object_from_prose(self) -> None:
        text = 'Noise {not json} then {"bad": 1} and final answer: {"budget": 300, "ok": true} done.'
        obj = agent_pool.extract_json_value(text, expect="json-object", required_keys=["budget", "ok"])
        self.assertEqual(obj, {"budget": 300, "ok": True})


class AdaptiveGateAndBucketTests(unittest.TestCase):
    def test_step_down_recover_and_probe_up(self) -> None:
        gate = agent_pool.AdaptiveConcurrencyGate(
            max_limit=6, adaptive=True, min_limit=2, recover_after_ok=2, probe_up=True, hard_max_limit=8
        )
        self.assertEqual(gate.current_limit, 6)
        gate.record_throttle("RATE_LIMIT")
        self.assertLess(gate.current_limit, 6)
        dropped = gate.current_limit
        for _ in range(2):
            gate.record_success()
        self.assertEqual(gate.current_limit, dropped + 1)
        # Keep succeeding past initial 6 up to hard_max_limit 8
        for _ in range(20):
            gate.record_success()
        self.assertEqual(gate.current_limit, 8)

    def test_bucket_manager_isolates_buckets_and_live_control_file(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            ctrl = Path(td) / "control.json"
            mgr = agent_pool.BucketGateManager(
                default_limit=8,
                bucket_limits={"qoder/auto": 10, "kimi/openai/gpt-4.1": 20},
                adaptive=True,
                control_file=ctrl,
            )
            gq = mgr.get("qoder", "auto")
            gk = mgr.get("kimi", "openai/gpt-4.1")
            self.assertEqual(gq.current_limit, 10)
            self.assertEqual(gk.current_limit, 20)
            # Throttling qoder must NOT affect kimi
            gq.record_throttle("RATE_LIMIT")
            self.assertLess(gq.current_limit, 10)
            self.assertEqual(gk.current_limit, 20)
            # Live control file tuning
            ctrl.write_text(json.dumps({"qoder/auto": 14}), encoding="utf-8")
            mgr._last_ctrl_check = 0.0
            mgr.poll_control_file()
            self.assertEqual(gq.current_limit, 14)


class RetryFailoverVerifyAndStaggerTests(unittest.TestCase):
    def test_stagger_skips_queued_waves(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            def fake_worker(**_kwargs):
                return agent_pool.RunResult(rc=0, stdout="ok", stderr="", assistant_text="ok", duration_s=0.01)

            task = {
                "id": "S099",
                "backend": "qoder",
                "model": "auto",
                "mode": "readonly",
                "cwd": str(root),
                "prompt": "test",
                "out": str(root / "S099.txt"),
                "output_mode": "text",
                "min_items": 1,
                "max_items": None,
                "min_chars": 1,
                "required_keys": [],
                "retries": 0,
                "timeout": 30,
                "idle_timeout": 10,
                "reasoning_effort": None,
                "add_dirs": [],
            }
            gate = agent_pool.AdaptiveConcurrencyGate(max_limit=4, adaptive=False)
            t0 = time.monotonic()
            r = agent_pool.execute_task(
                task,
                binaries={"qoder": "/bin/true"},
                cfg_base=root,
                log_dir=root / "logs",
                gate=gate,
                stagger_idx=99,
                stagger_s=1.0,
                backoff_base_s=0.01,
                backoff_max_s=0.05,
                inner_retries=1,
                force=True,
                initial_wave_size=12,
                pool_t0=t0 - 100.0,
                worker_fn=fake_worker,
            )
            dt = time.monotonic() - t0
            self.assertTrue(r["ok"])
            self.assertLess(dt, 1.0)

    def test_last_attempt_failover_and_verify_cmd(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            seen_backends: list[tuple[str, str]] = []

            def fake_worker(**kwargs):
                seen_backends.append((kwargs["backend"], kwargs["model"]))
                if kwargs["backend"] == "qoder":
                    return agent_pool.RunResult(rc=1, stdout="[Error] fetch failed", stderr="", assistant_text="", duration_s=0.1)
                return agent_pool.RunResult(
                    rc=0,
                    stdout='[{"id":"F1","priority":"P0","files":["a.py:1"]}]',
                    stderr="",
                    assistant_text='[{"id":"F1","priority":"P0","files":["a.py:1"]}]',
                    duration_s=0.2,
                    tool_calls=3,
                    credits=1.5,
                )

            task = {
                "id": "T_FB",
                "backend": "qoder",
                "model": "auto",
                "fallback_backend": "kimi",
                "fallback_model": "openai/gpt-4.1",
                "mode": "readonly",
                "cwd": str(root),
                "prompt": "test",
                "out": str(root / "out" / "T_FB.json"),
                "output_mode": "json-array",
                "min_items": 1,
                "max_items": 5,
                "min_chars": 1,
                "required_keys": ["id", "priority"],
                "retries": 1,
                "timeout": 30,
                "idle_timeout": 10,
                "reasoning_effort": None,
                "add_dirs": [],
                "verify_cmd": 'test -s "$AGENT_POOL_OUT"',
            }
            gate_mgr = agent_pool.BucketGateManager(default_limit=4, adaptive=False)
            r = agent_pool.execute_task(
                task,
                binaries={"qoder": "/bin/true", "kimi": "/bin/true"},
                cfg_base=root,
                log_dir=root / "logs",
                gate=gate_mgr,
                stagger_idx=0,
                stagger_s=0.0,
                backoff_base_s=0.01,
                backoff_max_s=0.05,
                inner_retries=1,
                force=True,
                worker_fn=fake_worker,
            )
            self.assertTrue(r["ok"])
            self.assertEqual(seen_backends, [("qoder", "auto"), ("kimi", "openai/gpt-4.1")])
            self.assertEqual(r["backend"], "kimi")
            self.assertEqual(r["tool_calls"], 3)
            self.assertAlmostEqual(r["credits"], 1.5)

    def test_retries_transient_error_then_succeeds_and_skips_checkpoint(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            out_file = root / "out" / "T1.json"
            log_dir = root / "logs"
            cfg_base = root / "cfg"
            cfg_base.mkdir()
            calls = {"n": 0}

            def fake_worker(**_kwargs):
                calls["n"] += 1
                if calls["n"] == 1:
                    return agent_pool.RunResult(rc=1, stdout="[Error] fetch failed", stderr="", assistant_text="", duration_s=0.1)
                return agent_pool.RunResult(
                    rc=0,
                    stdout='[{"id":"T1","status":"ok"}]',
                    stderr="",
                    assistant_text='[{"id":"T1","status":"ok"}]',
                    duration_s=0.1,
                )

            task = {
                "id": "T1",
                "backend": "qoder",
                "model": "fast",
                "mode": "readonly",
                "cwd": str(root),
                "prompt": "test",
                "out": str(out_file),
                "output_mode": "json-array",
                "min_items": 1,
                "min_chars": 1,
                "required_keys": ["id", "status"],
                "retries": 2,
                "timeout": 30,
                "reasoning_effort": None,
                "add_dirs": [],
            }
            gate = agent_pool.AdaptiveConcurrencyGate(max_limit=4, adaptive=False)
            r1 = agent_pool.execute_task(
                task,
                binaries={"qoder": "/bin/true"},
                cfg_base=cfg_base,
                log_dir=log_dir,
                gate=gate,
                stagger_idx=0,
                stagger_s=0.0,
                backoff_base_s=0.01,
                backoff_max_s=0.05,
                inner_retries=1,
                force=False,
                worker_fn=fake_worker,
            )
            self.assertTrue(r1["ok"])
            self.assertEqual(r1["attempts"], 2)
            self.assertEqual(calls["n"], 2)
            self.assertTrue(out_file.is_file())

            r2 = agent_pool.execute_task(
                task,
                binaries={"qoder": "/bin/true"},
                cfg_base=cfg_base,
                log_dir=log_dir,
                gate=gate,
                stagger_idx=0,
                stagger_s=0.0,
                backoff_base_s=0.01,
                backoff_max_s=0.05,
                inner_retries=1,
                force=False,
                worker_fn=fake_worker,
            )
            self.assertTrue(r2["ok"])
            self.assertTrue(r2["skipped"])
            self.assertEqual(calls["n"], 2)

    def test_fatal_auth_error_does_not_retry(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            calls = {"n": 0}

            def fake_worker(**_kwargs):
                calls["n"] += 1
                return agent_pool.RunResult(rc=1, stdout="", stderr="HTTP 401 Unauthorized", assistant_text="", duration_s=0.1)

            task = {
                "id": "T_AUTH",
                "backend": "kimi",
                "model": "openai/gpt-4.1",
                "mode": "readonly",
                "cwd": str(root),
                "prompt": "test",
                "out": str(root / "out.txt"),
                "output_mode": "text",
                "min_items": 1,
                "min_chars": 1,
                "required_keys": [],
                "retries": 3,
                "timeout": 30,
                "reasoning_effort": None,
                "add_dirs": [],
            }
            gate = agent_pool.AdaptiveConcurrencyGate(max_limit=2, adaptive=False)
            res = agent_pool.execute_task(
                task,
                binaries={"kimi": "/bin/true"},
                cfg_base=root,
                log_dir=root / "logs",
                gate=gate,
                stagger_idx=0,
                stagger_s=0.0,
                backoff_base_s=0.01,
                backoff_max_s=0.05,
                inner_retries=1,
                force=True,
                worker_fn=fake_worker,
            )
            self.assertFalse(res["ok"])
            self.assertEqual(res["error_kind"], "AUTH_ERROR")
            self.assertEqual(calls["n"], 1)


class TrackerAndMergeTests(unittest.TestCase):
    def test_live_tracker_and_merge_outputs(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            o1 = root / "A1.json"
            o2 = root / "A2.json"
            o1.write_text(json.dumps([
                {"id": "A1-1", "priority": "P0", "category": "bug", "needs_decision": False, "files": ["app.ts:10-20"]},
                {"id": "A1-2", "priority": "P1", "category": "ux", "needs_decision": True, "files": ["app.ts:30"]},
            ]), encoding="utf-8")
            o2.write_text(json.dumps([
                {"id": "A2-1", "priority": "P0", "category": "bug", "needs_decision": False, "files": ["app.ts:50", "api.go:12"]},
            ]), encoding="utf-8")

            report_path = root / "report.json"
            log_dir = root / "logs"
            mgr = agent_pool.BucketGateManager(default_limit=4, adaptive=False)
            tracker = agent_pool.LivePoolTracker(
                total=2,
                report_path=report_path,
                log_dir=log_dir,
                tasks=[],
                concurrency_requested=4,
                kimi_infinite_retry=True,
                gate_mgr=mgr,
            )
            tracker.mark_start("A1", backend="qoder", model="auto", attempt=1)
            tracker.mark_activity("A1", 128)
            mid = tracker.flush_report(status="running")
            self.assertEqual(mid["status"], "running")
            self.assertEqual(mid["in_flight_count"], 1)
            self.assertEqual(mid["in_flight"][0]["bytes_seen"], 128)

            tracker.record_result({"id": "A1", "backend": "qoder", "model": "auto", "ok": True, "skipped": False, "attempts": 1, "sec": 10.0, "out": str(o1), "credits": 1.2, "tool_calls": 4})
            tracker.record_result({"id": "A2", "backend": "qoder", "model": "auto", "ok": True, "skipped": False, "attempts": 1, "sec": 20.0, "out": str(o2), "credits": 2.3, "tool_calls": 6})
            final = tracker.flush_report(status="done")
            self.assertEqual(final["telemetry"]["total_credits"], 3.5)
            self.assertEqual(final["telemetry"]["total_tool_calls"], 10)
            self.assertTrue((log_dir / "events.jsonl").is_file())

            merged, stats = agent_pool.merge_report_outputs(final, inject_meta=True)
            self.assertEqual(len(merged), 3)
            self.assertEqual(merged[0]["_task_id"], "A1")
            self.assertEqual(stats["by_priority"], {"P0": 2, "P1": 1})
            self.assertEqual(stats["top_hotspot_files"][0], {"file": "app.ts", "count": 3})


class LocalZeroBackoffProxyTests(unittest.TestCase):
    def test_rewrite_kimi_config_provider_urls_only_touches_target(self) -> None:
        raw_toml = (
            'default_model = "openai/gpt-4.1"\n\n'
            "[providers.openai]\n"
            'type = "openai"\n'
            'base_url = "https://api.openai.com/v1" # keep comment\n'
            'api_key = "sk-test-openai"\n\n'
            "[providers.secondary]\n"
            'type = "anthropic"\n'
            'base_url = "https://api.example.com/anthropic"\n'
            'api_key = "sk-test-secondary"\n'
        )
        rewritten = agent_pool.rewrite_kimi_config_provider_urls(
            raw_toml,
            {"openai": "http://127.0.0.1:54321/compatible-mode/v1"},
        )
        parsed = tomllib.loads(rewritten)
        self.assertEqual(parsed["providers"]["openai"]["base_url"], "http://127.0.0.1:54321/compatible-mode/v1")
        self.assertEqual(parsed["providers"]["openai"]["api_key"], "sk-test-openai")
        self.assertEqual(parsed["providers"]["secondary"]["base_url"], "https://api.example.com/anthropic")
        self.assertIn("# keep comment", rewritten)

    def test_prepare_kimi_config_dir_applies_override_with_0600(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            src = Path(td) / "src"
            base = Path(td) / "work"
            src.mkdir()
            base.mkdir()
            (src / "config.toml").write_text(
                '[providers.openai]\ntype = "openai"\nbase_url = "https://api.openai.com/v1"\napi_key = "sk-dummy"\n',
                encoding="utf-8",
            )
            cfg, _ = agent_pool.prepare_kimi_config_dir(
                base,
                "w1",
                readonly=True,
                source_home=src,
                provider_url_overrides={"openai": "http://127.0.0.1:12345/compatible-mode/v1"},
            )
            cfg_toml = cfg / "config.toml"
            parsed = tomllib.loads(cfg_toml.read_text(encoding="utf-8"))
            self.assertEqual(parsed["providers"]["openai"]["base_url"], "http://127.0.0.1:12345/compatible-mode/v1")
            self.assertEqual(os.stat(cfg_toml).st_mode & 0o777, 0o600)

    def test_proxy_infinitely_retries_429_503_and_drop_without_backoff_then_streams_sse(self) -> None:
        state = {"hits": 0, "bodies": [], "auths": []}
        lock = threading.Lock()

        class FlakyUpstream(http.server.BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, *_args) -> None:
                return

            def do_POST(self) -> None:
                cl = int(self.headers.get("Content-Length") or "0")
                body = self.rfile.read(cl)
                with lock:
                    state["hits"] += 1
                    hit = state["hits"]
                    state["bodies"].append(body)
                    state["auths"].append(self.headers.get("Authorization"))

                if hit <= 12:
                    msg = b'{"error":{"message":"Too many requests."}}'
                    self.send_response(429)
                    self.send_header("Content-Type", "application/json")
                    self.send_header("Content-Length", str(len(msg)))
                    self.end_headers()
                    self.wfile.write(msg)
                    return
                if hit <= 14:
                    msg = b"service unavailable"
                    self.send_response(503)
                    self.send_header("Content-Length", str(len(msg)))
                    self.end_headers()
                    self.wfile.write(msg)
                    return
                if hit == 15:
                    # Abrupt drop before sending status
                    self.connection.close()
                    return

                self.send_response(200)
                self.send_header("Content-Type", "text/event-stream")
                self.send_header("Transfer-Encoding", "chunked")
                self.end_headers()
                for part in (b"data: hello\n\n", b"data: [DONE]\n\n"):
                    self.wfile.write(f"{len(part):x}\r\n".encode("ascii") + part + b"\r\n")
                    self.wfile.flush()
                self.wfile.write(b"0\r\n\r\n")
                self.wfile.flush()

        upstream = http.server.ThreadingHTTPServer(("127.0.0.1", 0), FlakyUpstream)
        uport = upstream.server_address[1]
        ut = threading.Thread(target=upstream.serve_forever, daemon=True)
        ut.start()

        proxy = agent_pool.LocalRetryProxy(
            f"http://127.0.0.1:{uport}/compatible-mode/v1",
            retry_delay_ms=0,
            upstream_timeout_s=5.0,
        )
        try:
            local_url = proxy.start()
            self.assertTrue(local_url.endswith("/compatible-mode/v1"))
            t0 = time.monotonic()
            conn = http.client.HTTPConnection("127.0.0.1", proxy.port, timeout=5)
            payload = b'{"model":"gpt-4.1","stream":true}'
            conn.request(
                "POST",
                "/compatible-mode/v1/chat/completions",
                body=payload,
                headers={"Content-Type": "application/json", "Authorization": "Bearer sk-unit-test"},
            )
            resp = conn.getresponse()
            data = resp.read()
            dt = time.monotonic() - t0
            conn.close()

            self.assertEqual(resp.status, 200)
            self.assertEqual(data, b"data: hello\n\ndata: [DONE]\n\n")
            # 15 retries with zero backoff must finish fast (well under 3s)
            self.assertLess(dt, 3.0)
            self.assertEqual(state["hits"], 16)
            self.assertTrue(all(b == payload for b in state["bodies"]))
            self.assertTrue(all(a == "Bearer sk-unit-test" for a in state["auths"]))
            stats = proxy.stats_snapshot()
            self.assertEqual(stats["retries_429"], 12)
            self.assertEqual(stats["retries_5xx"], 2)
            self.assertEqual(stats["retries_net"], 1)
            self.assertEqual(stats["retries_total"], 15)
            self.assertEqual(stats["responses_2xx"], 1)
        finally:
            proxy.stop()
            upstream.shutdown()
            upstream.server_close()

    def test_proxy_does_not_retry_401_or_400(self) -> None:
        hits = {"n": 0}

        class AuthFailUpstream(http.server.BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, *_args) -> None:
                return

            def do_POST(self) -> None:
                cl = int(self.headers.get("Content-Length") or "0")
                _ = self.rfile.read(cl)
                hits["n"] += 1
                body = b'{"error":"invalid_api_key"}'
                self.send_response(401)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

        upstream = http.server.ThreadingHTTPServer(("127.0.0.1", 0), AuthFailUpstream)
        uport = upstream.server_address[1]
        threading.Thread(target=upstream.serve_forever, daemon=True).start()
        proxy = agent_pool.LocalRetryProxy(f"http://127.0.0.1:{uport}/v1", retry_delay_ms=0)
        try:
            proxy.start()
            conn = http.client.HTTPConnection("127.0.0.1", proxy.port, timeout=5)
            conn.request("POST", "/v1/chat/completions", body=b"{}", headers={"Content-Type": "application/json"})
            resp = conn.getresponse()
            body = resp.read()
            conn.close()
            self.assertEqual(resp.status, 401)
            self.assertEqual(body, b'{"error":"invalid_api_key"}')
            self.assertEqual(hits["n"], 1)
            stats = proxy.stats_snapshot()
            self.assertEqual(stats["retries_total"], 0)
            self.assertEqual(stats["responses_4xx"], 1)
        finally:
            proxy.stop()
            upstream.shutdown()
            upstream.server_close()

    def test_proxy_stops_retrying_when_client_disconnects(self) -> None:
        class Always429Upstream(http.server.BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, *_args) -> None:
                return

            def do_POST(self) -> None:
                cl = int(self.headers.get("Content-Length") or "0")
                _ = self.rfile.read(cl)
                body = b'{"error":"rate_limit"}'
                self.send_response(429)
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

        upstream = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Always429Upstream)
        uport = upstream.server_address[1]
        threading.Thread(target=upstream.serve_forever, daemon=True).start()
        proxy = agent_pool.LocalRetryProxy(f"http://127.0.0.1:{uport}/v1", retry_delay_ms=10)
        try:
            proxy.start()
            s = socket.create_connection(("127.0.0.1", proxy.port), timeout=5)
            s.sendall(b"POST /v1/chat/completions HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Length: 2\r\n\r\n{}")
            time.sleep(0.08)
            s.close()
            deadline = time.monotonic() + 2.0
            while time.monotonic() < deadline and proxy.stats_snapshot()["client_aborts"] == 0:
                time.sleep(0.02)
            stats = proxy.stats_snapshot()
            self.assertGreaterEqual(stats["retries_429"], 1)
            self.assertGreaterEqual(stats["client_aborts"], 1)
        finally:
            proxy.stop()
            upstream.shutdown()
            upstream.server_close()

    def test_retry_proxy_outer_backoff_and_aimd_no_throttle(self) -> None:
        self.assertEqual(
            agent_pool.compute_backoff_seconds("RATE_LIMIT", 5, base_s=3.0, max_s=60.0, no_backoff=True),
            0.0,
        )
        self.assertGreater(
            agent_pool.compute_backoff_seconds("RATE_LIMIT", 5, base_s=3.0, max_s=60.0, no_backoff=False),
            0.0,
        )
        mgr = agent_pool.BucketGateManager(
            default_limit=16,
            adaptive=True,
            no_throttle_pred=lambda b, m: agent_pool.is_primary_proxy_model(b, m),
        )
        gb = mgr.get("kimi", "openai/gpt-4.1")
        gi = mgr.get("kimi", "secondary/gpt-4.1")
        gb.record_throttle("RATE_LIMIT")
        gi.record_throttle("RATE_LIMIT")
        self.assertEqual(gb.current_limit, 16)
        self.assertEqual(gb._cooldown_until, 0.0)
        self.assertLess(gi.current_limit, 16)

    def test_cli_flags_defaults_for_retry_proxy(self) -> None:
        p = agent_pool.build_parser()
        r_args = p.parse_args(["run", "--backend", "kimi", "--tasks", "x.json"])
        self.assertFalse(r_args.no_retry_proxy)
        self.assertEqual(r_args.proxy_retry_delay_ms, 0)
        rt_args = p.parse_args(["retry", "--report", "r.json"])
        self.assertFalse(rt_args.no_retry_proxy)
        self.assertEqual(rt_args.proxy_retry_delay_ms, 0)
        pr_args = p.parse_args(["probe", "--backend", "kimi"])
        self.assertFalse(pr_args.retry_proxy)
        dr_args = p.parse_args(["doctor", "--backend", "kimi", "--retry-proxy"])
        self.assertTrue(dr_args.retry_proxy)
        self.assertEqual(
            r_args.kimi_retry_proxy_providers,
            "openai,anthropic,qwen,deepseek,openrouter",
        )
        self.assertFalse(r_args.no_kimi_retry_proxy)

    def test_anthropic_provider_proxy_defaults_and_kimi_timeout_policy(self) -> None:
        self.assertEqual(agent_pool.resolve_model("kimi", "anthropic/claude-sonnet-4"), "anthropic/claude-sonnet-4")
        self.assertEqual(agent_pool.resolve_model("kimi", "anthropic/claude-sonnet-4"), "anthropic/claude-sonnet-4")
        self.assertEqual(agent_pool.resolve_kimi_provider("kimi", "anthropic/claude-sonnet-4"), "anthropic")
        self.assertEqual(
            agent_pool.resolve_kimi_provider("kimi", "custom", {"custom": "anthropic"}),
            "anthropic",
        )
        # Both openai and anthropic default to zero-backoff infinite retry (no exponential backoff waste)
        p_openai = agent_pool._build_provider_proxy("openai", "https://api.openai.com/v1")
        self.assertEqual(p_openai.retry_delay_ms, 0)
        self.assertEqual(p_openai.retry_jitter_ms, 0)
        self.assertEqual(p_openai.retry_backoff_max_ms, 0)
        self.assertEqual(p_openai.compute_retry_sleep_s(3), 0.0)

        p_anth = agent_pool._build_provider_proxy("anthropic", "https://api.example.com/proxy/v1")
        self.assertEqual(p_anth.provider_name, "anthropic")
        self.assertEqual(p_anth.retry_delay_ms, 0)
        self.assertEqual(p_anth.retry_jitter_ms, 0)
        self.assertEqual(p_anth.retry_backoff_max_ms, 0)
        self.assertEqual(p_anth.compute_retry_sleep_s(6), 0.0)

        # Optional explicit jitter/backoff still works when requested
        p_custom = agent_pool._build_provider_proxy(
            "anthropic",
            "https://api.example.com/proxy/v1",
            proxy_retry_delay_ms=250,
            proxy_retry_jitter_ms=350,
            proxy_retry_backoff_max_ms=3000,
        )
        self.assertTrue(0.25 <= p_custom.compute_retry_sleep_s(0) <= 0.60)
        self.assertTrue(3.0 <= p_custom.compute_retry_sleep_s(6) <= 3.35)

        # Kimi defaults: 30-min process timeout (1800s), idle timeout disabled (0s); Qoder keeps 600s/120s
        base_defaults = {
            "backend": "kimi",
            "model": "anthropic/claude-sonnet-4",
            "mode": "readonly",
            "cwd": "/tmp",
            "out_dir": "/tmp",
            "output_mode": "text",
            "min_items": 1,
            "max_items": None,
            "min_chars": 1,
            "required_keys": [],
            "retries": 3,
            "timeout": None,
            "idle_timeout": None,
            "reasoning_effort": None,
            "add_dirs": [],
            "verify_cmd": None,
        }
        tk = agent_pool.normalize_task({"id": "k1", "prompt": "hi"}, base_defaults, 0)
        self.assertEqual(tk["timeout"], 1800)
        self.assertEqual(tk["idle_timeout"], 0)
        tq = agent_pool.normalize_task({"id": "q1", "backend": "qoder", "model": "auto", "prompt": "hi"}, base_defaults, 1)
        self.assertEqual(tq["timeout"], 600)
        self.assertEqual(tq["idle_timeout"], 120)

        # Proxied anthropic models also bypass AIMD throttling
        mgr = agent_pool.BucketGateManager(
            default_limit=24,
            adaptive=True,
            no_throttle_pred=lambda b, m: agent_pool.is_proxied_kimi_model(b, m, {"openai", "anthropic"}),
        )
        ga = mgr.get("kimi", "anthropic/claude-sonnet-4")
        ga.record_throttle("TIMEOUT")
        self.assertEqual(ga.current_limit, 24)

    def test_classify_error_rc0_invalid_output_ignores_stdout_markers(self) -> None:
        # Audit text mentioning 401/unauthorized/429 in assistant stdout must NOT
        # be misclassified as fatal AUTH_ERROR or RATE_LIMIT when rc == 0.
        audit_stdout = '{"finding": "endpoint returns unauthorized HTTP 401 and rate limit 429"}\n'
        self.assertEqual(
            agent_pool.classify_error(0, audit_stdout, "", output_invalid=True),
            "INVALID_OUTPUT",
        )
        # Real stream/stderr auth error with rc == 0 is still caught from stderr
        self.assertEqual(
            agent_pool.classify_error(0, audit_stdout, "HTTP 401 unauthorized", output_invalid=True),
            "AUTH_ERROR",
        )
        # Non-zero exit still inspects plain-text stdout for CLI errors
        self.assertEqual(
            agent_pool.classify_error(1, "HTTP 401 unauthorized", "", output_invalid=True),
            "AUTH_ERROR",
        )


class V23ReliabilityGuardrailsAndMergeTests(unittest.TestCase):
    def test_classify_error_nonzero_ignores_stream_json_tool_payload(self) -> None:
        stream_stdout = "\n".join([
            json.dumps({"role": "meta", "type": "system.version", "version": "2.10.0"}),
            json.dumps({"role": "tool", "tool_call_id": "c1", "content": "error: unknown option --foo; HTTP 401 unauthorized"}),
            json.dumps({"role": "assistant", "content": "Found 401 unauthorized in auth.go"}),
        ])
        self.assertEqual(
            agent_pool.classify_error(1, stream_stdout, "", output_invalid=True),
            "PROCESS_CRASH",
        )
        # Real stream error event is still classified accurately
        stream_with_err = stream_stdout + "\n" + json.dumps({"role": "error", "error": "HTTP 401 Unauthorized: invalid api key"})
        self.assertEqual(
            agent_pool.classify_error(1, stream_with_err, "", output_invalid=True),
            "AUTH_ERROR",
        )

    def test_proxy_usage_sniffing_and_per_worker_attribution(self) -> None:
        seen_paths: list[str] = []

        class UsageUpstream(http.server.BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, *_args) -> None:
                return

            def do_POST(self) -> None:
                cl = int(self.headers.get("Content-Length") or "0")
                _ = self.rfile.read(cl)
                seen_paths.append(self.path)
                self.send_response(200)
                self.send_header("Content-Type", "text/event-stream")
                self.send_header("Transfer-Encoding", "chunked")
                self.end_headers()
                if self.path.endswith("/openai"):
                    chunks = [
                        b'data: {"choices":[{"delta":{"content":"hi"}}]}\n\n',
                        b'data: {"choices":[],"usage":{"prompt_tokens":1200,"completion_tokens":340,"prompt_tokens_details":{"cached_tokens":600}}}\n\n',
                        b"data: [DONE]\n\n",
                    ]
                else:
                    chunks = [
                        b'data: {"type":"message_start","message":{"usage":{"input_tokens":500,"output_tokens":1,"cache_read_input_tokens":200}}}\n\n',
                        b'data: {"type":"message_delta","usage":{"output_tokens":180}}\n\n',
                    ]
                for part in chunks:
                    self.wfile.write(f"{len(part):x}\r\n".encode("ascii") + part + b"\r\n")
                    self.wfile.flush()
                self.wfile.write(b"0\r\n\r\n")
                self.wfile.flush()

        upstream = http.server.ThreadingHTTPServer(("127.0.0.1", 0), UsageUpstream)
        uport = upstream.server_address[1]
        threading.Thread(target=upstream.serve_forever, daemon=True).start()
        proxy = agent_pool.LocalRetryProxy(f"http://127.0.0.1:{uport}/v1", retry_delay_ms=0)
        try:
            proxy.start()
            w1_url = proxy.worker_base_url("w1_a1")
            w2_url = proxy.worker_base_url("w2_a1")
            self.assertIn("/_apw/w1_a1/v1", w1_url)

            conn = http.client.HTTPConnection("127.0.0.1", proxy.port, timeout=5)
            conn.request("POST", "/_apw/w1_a1/v1/openai", body=b"{}", headers={"Content-Type": "application/json"})
            r1 = conn.getresponse()
            r1.read()
            conn.close()

            conn = http.client.HTTPConnection("127.0.0.1", proxy.port, timeout=5)
            conn.request("POST", "/_apw/w2_a1/v1/anthropic", body=b"{}", headers={"Content-Type": "application/json"})
            r2 = conn.getresponse()
            r2.read()
            conn.close()

            self.assertEqual(seen_paths, ["/v1/openai", "/v1/anthropic"])
            self.assertEqual(proxy.pop_worker_usage("w1_a1"), {"input_tokens": 1200, "output_tokens": 340, "cache_read_tokens": 600})
            self.assertEqual(proxy.pop_worker_usage("w2_a1"), {"input_tokens": 500, "output_tokens": 180, "cache_read_tokens": 200})
            snap = proxy.stats_snapshot()
            self.assertEqual(snap["input_tokens"], 1700)
            self.assertEqual(snap["output_tokens"], 520)
            self.assertEqual(snap["cache_read_tokens"], 800)
        finally:
            proxy.stop()
            upstream.shutdown()
            upstream.server_close()

    def test_multi_report_merge_dedup_and_reconcile_retry(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            o1 = root / "T1.json"
            o2 = root / "T2.json"
            o1.write_text(json.dumps([
                {"id": "F1", "priority": "P2", "category": "race", "title": "Lost update on status cache", "files": ["pkg/cache.go:10-20"]},
                {"id": "F2", "priority": "P1", "category": "leak", "title": "Unclosed file handle", "files": ["pkg/io.go:42"]},
            ]), encoding="utf-8")
            o2.write_text(json.dumps([
                {"id": "F3", "priority": "P0", "category": "race", "title": "Lost update on status cache", "files": ["pkg/cache.go:88"]},
            ]), encoding="utf-8")

            base_report = {
                "total": 2,
                "results": [
                    {"id": "T1", "backend": "kimi", "model": "anthropic/claude-sonnet-4", "ok": True, "skipped": False, "sec": 10.0, "out": str(o1), "input_tokens": 100, "output_tokens": 50},
                    {"id": "T2", "backend": "kimi", "model": "anthropic/claude-sonnet-4", "ok": False, "skipped": False, "sec": 5.0, "out": str(o2), "error_kind": "TIMEOUT"},
                ],
            }
            retry_report = {
                "total": 1,
                "ok": 1,
                "fail": 0,
                "wall_s": 8.0,
                "status": "done",
                "results": [
                    {"id": "T2", "backend": "kimi", "model": "anthropic/claude-sonnet-4", "ok": True, "skipped": False, "sec": 8.0, "out": str(o2), "input_tokens": 200, "output_tokens": 80},
                ],
            }

            merged, stats = agent_pool.merge_report_outputs([base_report, retry_report], inject_meta=True, dedup=True)
            self.assertEqual(stats["reports_merged"], 2)
            self.assertEqual(stats["tasks_merged"], 2)
            self.assertEqual(stats["raw_items"], 3)
            self.assertEqual(stats["total_items"], 2)
            self.assertEqual(stats["duplicates_removed"], 1)
            race_item = [m for m in merged if m["category"] == "race"][0]
            self.assertEqual(race_item["priority"], "P0")
            self.assertEqual(race_item["_duplicate_count"], 2)
            self.assertEqual(sorted(race_item["_sources"]), ["T1", "T2"])

            reconciled = agent_pool.reconcile_retry_report(base_report, retry_report)
            self.assertEqual(reconciled["ok"], 2)
            self.assertEqual(reconciled["fail"], 0)
            self.assertEqual(reconciled["error_breakdown"], {})
            self.assertEqual(reconciled["telemetry"]["total_input_tokens"], 300)
            self.assertEqual(reconciled["telemetry"]["total_output_tokens"], 130)
            self.assertEqual(len(reconciled["retry_runs"]), 1)

    def test_feedback_aware_retry_and_structured_verify_verdict(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            seen_prompts: list[str] = []
            verify_script = root / "check.py"
            verify_script.write_text(
                "import json, os, sys\n"
                "data = json.loads(open(os.environ['AGENT_POOL_OUT']).read())\n"
                "if data[0].get('fixed'):\n"
                "    print(json.dumps({'passed': True, 'score': 1.0}))\n"
                "    sys.exit(0)\n"
                "print(json.dumps({'passed': False, 'actionable_feedback': 'missing edge case X handling'}))\n"
                "sys.exit(1)\n",
                encoding="utf-8",
            )

            def fake_worker(**kwargs):
                seen_prompts.append(kwargs["prompt"])
                if len(seen_prompts) == 1:
                    body = json.dumps([{"id": "V1", "fixed": False}])
                else:
                    body = json.dumps([{"id": "V1", "fixed": True}])
                return agent_pool.RunResult(rc=0, stdout=body, stderr="", assistant_text=body, duration_s=0.1)

            task = agent_pool.normalize_task(
                {
                    "id": "T_FB_LOOP",
                    "prompt": "Fix the bug",
                    "verify_cmd": f"{sys.executable} {verify_script}",
                    "verify_timeout": 30,
                    "retries": 2,
                },
                {
                    "backend": "kimi",
                    "model": "anthropic/claude-sonnet-4",
                    "mode": "yolo",
                    "cwd": str(root),
                    "out_dir": str(root / "out"),
                    "output_mode": "json-array",
                    "min_items": 1,
                    "max_items": None,
                    "min_chars": 1,
                    "required_keys": ["id"],
                    "retries": 2,
                    "timeout": 30,
                    "idle_timeout": 0,
                    "reasoning_effort": None,
                    "add_dirs": [],
                },
                0,
            )
            gate = agent_pool.AdaptiveConcurrencyGate(max_limit=2, adaptive=False)
            res = agent_pool.execute_task(
                task,
                binaries={"kimi": "/bin/true"},
                cfg_base=root,
                log_dir=root / "logs",
                gate=gate,
                stagger_idx=0,
                stagger_s=0.0,
                backoff_base_s=0.01,
                backoff_max_s=0.02,
                inner_retries=1,
                force=True,
                worker_fn=fake_worker,
            )
            self.assertTrue(res["ok"])
            self.assertEqual(res["attempts"], 2)
            self.assertEqual(res["verify_verdict"], {"passed": True, "score": 1.0})
            self.assertEqual(seen_prompts[0], "Fix the bug")
            self.assertIn("<previous_attempt_feedback", seen_prompts[1])
            self.assertIn("missing edge case X handling", seen_prompts[1])

    def test_worktree_isolation_allowed_paths_anti_cheat_and_patch_export(self) -> None:
        import subprocess
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            repo = root / "repo"
            repo.mkdir()
            subprocess.run(["git", "-C", str(repo), "init", "-q"], check=True)
            subprocess.run(["git", "-C", str(repo), "config", "user.email", "test@example.com"], check=True)
            subprocess.run(["git", "-C", str(repo), "config", "user.name", "Test"], check=True)
            (repo / "pkg").mkdir()
            (repo / "pkg" / "good.go").write_text("package pkg\nfunc A() int { return 1 }\n", encoding="utf-8")
            (repo / "outside.txt").write_text("do not touch\n", encoding="utf-8")
            (repo / "testdata").mkdir()
            (repo / "testdata" / "golden.json").write_text("{}\n", encoding="utf-8")
            subprocess.run(["git", "-C", str(repo), "add", "."], check=True)
            subprocess.run(["git", "-C", str(repo), "commit", "-q", "-m", "init"], check=True)

            seen_cwds: list[str] = []
            seen_prompts: list[str] = []
            patch_dir = root / "patches"

            def fake_worker(**kwargs):
                wt_cwd = Path(kwargs["cwd"])
                seen_cwds.append(str(wt_cwd))
                seen_prompts.append(kwargs["prompt"])
                call_n = len(seen_cwds)
                if call_n == 1:
                    # Attempt 1: violates allowed_paths by touching outside.txt
                    (wt_cwd / "pkg" / "good.go").write_text("package pkg\nfunc A() int { return 2 }\n", encoding="utf-8")
                    (wt_cwd / "outside.txt").write_text("oops\n", encoding="utf-8")
                elif call_n == 2:
                    # Attempt 2: violates anti_cheat by adding t.Skip(
                    (wt_cwd / "pkg" / "good.go").write_text("package pkg\nfunc A() int { t.Skip(\"x\"); return 2 }\n", encoding="utf-8")
                else:
                    # Attempt 3: clean fix strictly inside pkg/**
                    (wt_cwd / "pkg" / "good.go").write_text("package pkg\nfunc A() int { return 3 }\n", encoding="utf-8")
                return agent_pool.RunResult(rc=0, stdout="done", stderr="", assistant_text="done", duration_s=0.1)

            task = agent_pool.normalize_task(
                {
                    "id": "T_WT",
                    "prompt": "Update pkg/good.go",
                    "worktree": "auto",
                    "patch_dir": str(patch_dir),
                    "allowed_paths": ["pkg/**"],
                    "forbidden_paths": ["testdata/**"],
                    "anti_cheat": True,
                    "retries": 3,
                },
                {
                    "backend": "kimi",
                    "model": "anthropic/claude-sonnet-4",
                    "mode": "yolo",
                    "cwd": str(repo),
                    "out_dir": str(root / "out"),
                    "output_mode": "text",
                    "min_items": 1,
                    "max_items": None,
                    "min_chars": 1,
                    "required_keys": [],
                    "retries": 3,
                    "timeout": 30,
                    "idle_timeout": 0,
                    "reasoning_effort": None,
                    "add_dirs": [],
                },
                0,
            )
            gate = agent_pool.AdaptiveConcurrencyGate(max_limit=2, adaptive=False)
            res = agent_pool.execute_task(
                task,
                binaries={"kimi": "/bin/true"},
                cfg_base=root / "cfg",
                log_dir=root / "logs",
                gate=gate,
                stagger_idx=0,
                stagger_s=0.0,
                backoff_base_s=0.01,
                backoff_max_s=0.02,
                inner_retries=1,
                force=True,
                worker_fn=fake_worker,
            )
            self.assertTrue(res["ok"], res)
            self.assertEqual(res["attempts"], 3)
            self.assertEqual(res["changed_files"], ["pkg/good.go"])
            self.assertIn("patch", res)
            patch_text = Path(res["patch"]).read_text(encoding="utf-8")
            self.assertIn("return 3", patch_text)
            self.assertNotIn("outside.txt", patch_text)
            # Base repo must remain untouched
            self.assertIn("return 1", (repo / "pkg" / "good.go").read_text(encoding="utf-8"))
            self.assertEqual((repo / "outside.txt").read_text(encoding="utf-8"), "do not touch\n")
            # Auto worktree must be cleaned up after completion
            self.assertFalse(Path(seen_cwds[0]).exists())
            # Feedback injected on both retries
            self.assertIn("SCOPE_VIOLATION", seen_prompts[1])
            self.assertIn("ANTI_CHEAT_VIOLATION", seen_prompts[2])

    def test_circuit_breaker_and_v23_cli_flags(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            mgr = agent_pool.BucketGateManager(default_limit=2, adaptive=False)
            tracker = agent_pool.LivePoolTracker(
                total=5,
                report_path=root / "r.json",
                log_dir=root / "logs",
                tasks=[],
                concurrency_requested=2,
                kimi_infinite_retry=True,
                gate_mgr=mgr,
            )
            tracker.record_result({"id": "1", "backend": "qoder", "model": "auto", "ok": False, "credits": 6.0, "sec": 1.0, "error_kind": "TIMEOUT"}, flush_report=False)
            tracker.record_result({"id": "2", "backend": "qoder", "model": "auto", "ok": False, "credits": 5.0, "sec": 1.0, "error_kind": "TIMEOUT"}, flush_report=False)
            self.assertIsNotNone(tracker.check_circuit_breaker(max_credits=10.0))
            self.assertIsNotNone(tracker.check_circuit_breaker(max_fail_rate=0.5, min_samples=2))
            self.assertIsNone(tracker.check_circuit_breaker(max_fail_rate=0.5, min_samples=5))
            summary = tracker.build_summary(status="running")
            self.assertEqual(summary["pid"], os.getpid())
            self.assertTrue(agent_pool._is_pid_alive(os.getpid()))

            cb_ev = threading.Event()
            cb_ev.set()
            task = {
                "id": "T_SKIP_CB",
                "backend": "qoder",
                "model": "auto",
                "mode": "readonly",
                "cwd": str(root),
                "prompt": "hi",
                "out": str(root / "o.txt"),
                "output_mode": "text",
                "min_items": 1,
                "max_items": None,
                "min_chars": 1,
                "required_keys": [],
                "retries": 1,
                "timeout": 30,
                "idle_timeout": 10,
                "reasoning_effort": None,
                "add_dirs": [],
            }
            aborted = agent_pool.execute_task(
                task,
                binaries={"qoder": "/bin/true"},
                cfg_base=root,
                log_dir=root / "logs",
                gate=mgr,
                stagger_idx=0,
                stagger_s=0.0,
                backoff_base_s=0.01,
                backoff_max_s=0.02,
                inner_retries=1,
                force=True,
                circuit_breaker_event=cb_ev,
                circuit_breaker_reason=lambda: "max_credits exceeded",
            )
            self.assertFalse(aborted["ok"])
            self.assertEqual(aborted["error_kind"], "BUDGET_ABORTED")

            p = agent_pool.build_parser()
            ra = p.parse_args([
                "run", "--backend", "kimi", "--tasks", "t.json",
                "--worktree", "auto", "--patch-dir", "/tmp/p",
                "--allowed-paths", "pkg/**,cmd/**", "--forbidden-paths", "testdata/**",
                "--anti-cheat", "--verify-timeout", "300", "--max-credits", "50",
                "--max-fail-rate", "0.4", "--min-samples-for-abort", "8",
            ])
            self.assertEqual(ra.worktree, "auto")
            self.assertEqual(ra.verify_timeout, 300)
            self.assertTrue(ra.anti_cheat)
            self.assertAlmostEqual(ra.max_credits, 50.0)
            rta = p.parse_args(["retry", "--report", "r.json", "--in-place"])
            self.assertTrue(rta.in_place)
            ma = p.parse_args(["merge", "--report", "r1.json", "--report", "r2.json", "--dedup", "--dedup-keys", "files,category"])
            self.assertEqual(ma.report, ["r1.json", "r2.json"])
            self.assertTrue(ma.dedup)
            self.assertEqual(ma.dedup_keys, "files,category")


class V24OrganizationalMemoryTests(unittest.TestCase):
    def test_memory_ingest_both_wave2_schemas_and_pitfalls_upsert(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            store = Path(td) / "memory.jsonl"
            wave2_items = [
                # Schema A (verified_all.json)
                {
                    "id": "t1_rev_010-1",
                    "repo": "demo-service",
                    "verdict": "CONFIRMED",
                    "verified_priority": "P0",
                    "category": "unguarded_collective",
                    "files": ["configs/model.py:483-487"],
                    "problem": "Unconditional dist.broadcast on single GPU",
                    "verification_note": "Verified verbatim",
                    "fix_plan": "Guard with if world_size > 1",
                },
                {
                    "id": "t1_rev_099-1",
                    "repo": "demo-service",
                    "verdict": "FALSE_POSITIVE",
                    "original_priority": "P1",
                    "category": "race",
                    "files": ["svc/cache.py:12-20"],
                    "problem": "Unsynchronized cache write",
                    "verification_note": "Protected by outer _CACHE_LOCK acquired in caller",
                },
                # Schema B (wave2_merged.json)
                {
                    "finding_id": "t1_ds_05::1",
                    "track": "T1",
                    "verdict": "FALSE_POSITIVE",
                    "adjusted_priority": "NONE",
                    "verified_files": ["packages/kernels/triton.py:508-531"],
                    "refutation_or_proof": "Grid bounds guarantee row_id < n on all paths",
                    "actionable_fix": "",
                },
            ]
            recs, st1 = agent_pool.ingest_verdicts_to_memory(wave2_items, [], repo="DefaultRepo", commit_sha="abc123")
            self.assertEqual(st1["added"], 3)
            self.assertEqual(st1["false_positive"], 2)
            self.assertEqual(st1["confirmed_pattern"], 1)

            # Re-ingesting same items updates seen_count instead of duplicating
            recs2, st2 = agent_pool.ingest_verdicts_to_memory(wave2_items, recs, repo="DefaultRepo", commit_sha="def456")
            self.assertEqual(st2["added"], 0)
            self.assertEqual(st2["updated"], 3)
            self.assertEqual(len(recs2), 3)
            self.assertTrue(all(r["seen_count"] == 2 for r in recs2))

            # Pitfall ingestion from a pool report
            rep = {
                "tasks_snapshot": [{"id": "fix_1", "cwd": str(td), "allowed_paths": ["pkg/a.go"]}],
                "results": [
                    {"id": "fix_1", "ok": False, "error_kind": "ANTI_CHEAT_VIOLATION", "error": "t.Skip added in pkg/a_test.go", "changed_files": ["pkg/a_test.go"]},
                    {"id": "fix_2", "ok": True},
                ],
            }
            recs3, pst = agent_pool.ingest_report_pitfalls_to_memory(rep, recs2, repo="api-server")
            self.assertEqual(pst["pitfall"], 1)
            self.assertEqual(len(recs3), 4)

            agent_pool.save_memory_store(store, recs3)
            reloaded = agent_pool.load_memory_store(store)
            self.assertEqual(len(reloaded), 4)

    def test_memory_query_repo_isolation_and_prompt_injection(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            mem_records = [
                {
                    "kind": "false_positive",
                    "fingerprint": "fp_demo",
                    "repo": "demo-service",
                    "files": ["svc/cache.py"],
                    "category": "race",
                    "summary": "Unsynchronized cache write",
                    "reason": "Outer caller always holds _CACHE_LOCK",
                    "seen_count": 2,
                },
                {
                    "kind": "confirmed_pattern",
                    "fingerprint": "bug_other_repo",
                    "repo": "metrics-app",
                    "files": ["src/views/Home.vue"],
                    "category": "xss",
                    "priority": "P0",
                    "summary": "Unescaped v-html",
                    "fix_pattern": "Sanitize HTML",
                    "seen_count": 3,
                },
            ]
            # Repo isolation: demo-service query must NOT pull metrics-app record
            matched = agent_pool.query_memory(mem_records, repo="demo-service", paths=["svc/cache.py"], limit=5)
            self.assertEqual(len(matched), 1)
            self.assertEqual(matched[0]["fingerprint"], "fp_demo")

            seen_prompts: list[str] = []
            def fake_worker(**kwargs):
                seen_prompts.append(kwargs["prompt"])
                return agent_pool.RunResult(rc=0, stdout="[]", stderr="", assistant_text="[]", duration_s=0.05)

            task = agent_pool.normalize_task(
                {
                    "id": "T_MEM",
                    "repo": "demo-service",
                    "prompt": "Audit svc/cache.py for concurrency bugs.",
                    "target_paths": ["svc/cache.py"],
                },
                {
                    "backend": "kimi",
                    "model": "anthropic/claude-sonnet-4",
                    "mode": "readonly",
                    "cwd": str(root),
                    "out_dir": str(root / "out"),
                    "output_mode": "json-array",
                    "min_items": 0,
                    "max_items": 5,
                    "min_chars": 1,
                    "required_keys": [],
                    "retries": 0,
                    "timeout": 30,
                    "idle_timeout": 0,
                    "reasoning_effort": None,
                    "add_dirs": [],
                },
                0,
            )
            gate = agent_pool.AdaptiveConcurrencyGate(max_limit=2, adaptive=False)
            res = agent_pool.execute_task(
                task,
                binaries={"kimi": "/bin/true"},
                cfg_base=root,
                log_dir=root / "logs",
                gate=gate,
                stagger_idx=0,
                stagger_s=0.0,
                backoff_base_s=0.01,
                backoff_max_s=0.02,
                inner_retries=1,
                force=True,
                memory_records=mem_records,
                worker_fn=fake_worker,
            )
            self.assertTrue(res["ok"])
            self.assertEqual(res.get("memory_injected"), 1)
            self.assertIn("<organizational_memory>", seen_prompts[0])
            self.assertIn("_CACHE_LOCK", seen_prompts[0])
            self.assertNotIn("metrics-app", seen_prompts[0])
            # Original task prompt stays clean
            self.assertNotIn("<organizational_memory>", task["prompt"])

    def test_merge_memory_fp_suppression_with_git_freshness_staleness(self) -> None:
        import subprocess
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            repo = root / "repo"
            repo.mkdir()
            subprocess.run(["git", "-C", str(repo), "init", "-q"], check=True)
            subprocess.run(["git", "-C", str(repo), "config", "user.email", "t@example.com"], check=True)
            subprocess.run(["git", "-C", str(repo), "config", "user.name", "T"], check=True)
            (repo / "a.py").write_text("x = 1\n", encoding="utf-8")
            (repo / "b.py").write_text("y = 2\n", encoding="utf-8")
            subprocess.run(["git", "-C", str(repo), "add", "."], check=True)
            subprocess.run(["git", "-C", str(repo), "commit", "-q", "-m", "v1"], check=True)
            sha1 = agent_pool._git_head_sha(str(repo))
            assert sha1

            finding_fp = {
                "id": "F_FP",
                "priority": "P1",
                "category": "race",
                "problem": "Unsynchronized write to global x",
                "files": ["a.py:1"],
            }
            finding_real = {
                "id": "F_REAL",
                "priority": "P0",
                "category": "crash",
                "problem": "Division by zero in b.py",
                "files": ["b.py:1"],
            }
            mem_recs, _ = agent_pool.ingest_verdicts_to_memory(
                [{**finding_fp, "verdict": "FALSE_POSITIVE", "verification_note": "Single-threaded init"}],
                [],
                repo="repo",
                commit_sha=sha1,
            )

            out_file = root / "T1.json"
            out_file.write_text(json.dumps([finding_fp, finding_real]), encoding="utf-8")
            report = {"results": [{"id": "T1", "backend": "kimi", "model": "anthropic/claude-sonnet-4", "ok": True, "out": str(out_file)}]}

            # 1) File a.py unchanged since sha1 -> suppressed cleanly
            sup1: list = []
            merged1, st1 = agent_pool.merge_report_outputs(
                report,
                memory_records=mem_recs,
                suppress_known_fp=True,
                repo_dir=str(repo),
                suppressed_collector=sup1,
            )
            self.assertEqual(len(merged1), 1)
            self.assertEqual(merged1[0]["id"], "F_REAL")
            self.assertEqual(st1["known_fp_suppressed"], 1)
            self.assertEqual(st1["known_fp_stale"], 0)
            self.assertEqual(len(sup1), 1)
            self.assertEqual(sup1[0]["_known_fp_freshness"], "fresh")

            # 2) File a.py modified in new commit -> FP becomes stale and is NOT suppressed!
            (repo / "a.py").write_text("x = 2\n", encoding="utf-8")
            subprocess.run(["git", "-C", str(repo), "add", "a.py"], check=True)
            subprocess.run(["git", "-C", str(repo), "commit", "-q", "-m", "v2"], check=True)

            sup2: list = []
            merged2, st2 = agent_pool.merge_report_outputs(
                report,
                memory_records=mem_recs,
                suppress_known_fp=True,
                repo_dir=str(repo),
                suppressed_collector=sup2,
            )
            self.assertEqual(len(merged2), 2)
            self.assertEqual(st2["known_fp_suppressed"], 0)
            self.assertEqual(st2["known_fp_stale"], 1)
            self.assertEqual(len(sup2), 0)
            stale_item = [m for m in merged2 if m["id"] == "F_FP"][0]
            self.assertEqual(stale_item["_memory_match"], "stale_fp_file_changed")

    def test_memory_digest_and_cli_parsing(self) -> None:
        recs = [
            {"kind": "confirmed_pattern", "fingerprint": "c1", "repo": "demo-service", "category": "contract_drift", "priority": "P0", "files": ["a.py"], "summary": "drift 1", "fix_pattern": "sync schema", "seen_count": 1},
            {"kind": "confirmed_pattern", "fingerprint": "c2", "repo": "demo-service", "category": "contract_drift", "priority": "P1", "files": ["b.py"], "summary": "drift 2", "fix_pattern": "sync schema", "seen_count": 1},
            {"kind": "false_positive", "fingerprint": "f1", "repo": "demo-service", "category": "race", "files": ["c.py"], "summary": "fake race", "reason": "single-threaded", "seen_count": 3},
        ]
        md = agent_pool.generate_memory_digest(recs, repo="demo-service", min_pattern_count=2, agents_md_snippet=True)
        self.assertIn("Deterministic Evaluator / Lint Rule Candidates", md)
        self.assertIn("`demo-service` / `contract_drift`", md)
        self.assertIn("Known Non-Issues", md)
        self.assertIn("Pasteable `AGENTS.md` / Skill Rules Snippet", md)

        p = agent_pool.build_parser()
        a1 = p.parse_args(["run", "--backend", "kimi", "--tasks", "t.json", "--memory", "/tmp/m.jsonl", "--memory-max-items", "4"])
        self.assertEqual(a1.memory, "/tmp/m.jsonl")
        self.assertEqual(a1.memory_max_items, 4)
        a2 = p.parse_args(["merge", "--report", "r.json", "--memory", "/tmp/m.jsonl", "--suppress-known-fp", "--suppressed-out", "/tmp/s.json", "--repo-dir", "/tmp/repo"])
        self.assertTrue(a2.suppress_known_fp)
        self.assertEqual(a2.suppressed_out, "/tmp/s.json")
        a3 = p.parse_args(["memory", "ingest", "--store", "/tmp/m.jsonl", "--verdicts", "v.json", "--report", "r.json", "--repo", "demo-service"])
        self.assertEqual(a3.memory_cmd, "ingest")
        a4 = p.parse_args(["memory", "digest", "--store", "/tmp/m.jsonl", "--agents-md-snippet", "--min-pattern-count", "3"])
        self.assertEqual(a4.memory_cmd, "digest")
        self.assertTrue(a4.agents_md_snippet)


class V25WorkStealingAndFastResumeTests(unittest.TestCase):
    def test_parse_model_pool_and_work_stealing_fast_bucket_drains_queue(self) -> None:
        parsed = agent_pool.parse_model_pool("openai/gpt-4.1,kimi/qwen-max,qoder/auto", "kimi")
        self.assertEqual(
            parsed,
            [("kimi", "openai/gpt-4.1"), ("kimi", "qwen/qwen-max"), ("qoder", "auto")],
        )

        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            out_dir = root / "out"
            out_dir.mkdir()
            # Pre-populate 3 valid outputs to test fast checkpoint pre-scan
            for i in range(3):
                (out_dir / f"ws_{i:02d}.md").write_text("cached ok\n", encoding="utf-8")

            defaults = {
                "backend": "kimi",
                "model": "openai/gpt-4.1",
                "model_pool": "kimi/openai/gpt-4.1,kimi/qwen/qwen-max",
                "mode": "readonly",
                "cwd": str(root),
                "out_dir": str(out_dir),
                "output_mode": "text",
                "min_items": 1,
                "max_items": None,
                "min_chars": 1,
                "required_keys": [],
                "retries": 0,
                "timeout": 30,
                "idle_timeout": 0,
                "reasoning_effort": None,
                "add_dirs": [],
            }
            tasks = [agent_pool.normalize_task({"id": f"ws_{i:02d}", "prompt": f"task {i}"}, defaults, i) for i in range(20)]

            for task in tasks[:3]:
                agent_pool.checkpoints.save(task, agent_pool.checkpoints.identity(task), {}, agent_pool.atomic_write_text)
            counts_by_model = {"openai/gpt-4.1": 0, "qwen/qwen-max": 0}
            cnt_lock = threading.Lock()

            def fake_worker(**kwargs):
                m = kwargs["model"]
                time.sleep(0.01 if m == "openai/gpt-4.1" else 0.25)
                with cnt_lock:
                    counts_by_model[m] += 1
                return agent_pool.RunResult(rc=0, stdout="ok", stderr="", assistant_text="ok", duration_s=0.01)

            summary = agent_pool._execute_pool(
                tasks,
                concurrency=4,
                stagger=0.0,
                backoff_base=0.01,
                backoff_max=0.02,
                inner_retries=1,
                adaptive=False,
                min_concurrency=1,
                log_dir=root / "logs",
                report_path=root / "report.json",
                force=False,
                explicit_binaries={},
                retry_proxy=False,
                kimi_retry_proxy_providers=(),
                bucket_limits_spec="kimi/openai/gpt-4.1=4,kimi/qwen/qwen-max=2",
                worker_fn=fake_worker,
            )
            self.assertEqual(summary["ok"], 20)
            self.assertEqual(summary["skipped"], 3)
            self.assertEqual(summary["fail"], 0)
            # 17 remaining tasks executed; fast bucket (4 slots, 25x faster) must steal the vast majority
            self.assertEqual(sum(counts_by_model.values()), 17)
            self.assertGreaterEqual(counts_by_model["openai/gpt-4.1"], 13)
            self.assertLessEqual(counts_by_model["qwen/qwen-max"], 4)

            pa = agent_pool.build_parser().parse_args([
                "run", "--backend", "kimi", "--tasks", "x.json",
                "--model-pool", "openai/gpt-4.1,qwen/qwen-max",
            ])
            self.assertEqual(pa.model_pool, "openai/gpt-4.1,qwen/qwen-max")


class V26FailoverCascadeAndQuotaCapTests(unittest.TestCase):
    def test_quota_exhausted_vs_transient_rate_limit(self) -> None:
        self.assertEqual(
            agent_pool.classify_error(1, "", "Error 429: insufficient_quota - exceeded your current quota"),
            "QUOTA_EXHAUSTED",
        )
        self.assertEqual(
            agent_pool.classify_error(1, "", "HTTP 402 Payment Required: 账户已欠费或余额不足"),
            "QUOTA_EXHAUSTED",
        )
        self.assertEqual(
            agent_pool.classify_error(1, "", "quota exceeded for today"),
            "QUOTA_EXHAUSTED",
        )
        # Transient RPM/TPM 429 must remain RATE_LIMIT, NOT QUOTA_EXHAUSTED
        self.assertEqual(
            agent_pool.classify_error(1, "", "HTTP 429: RPM quota exceeded, please slow down"),
            "RATE_LIMIT",
        )
        self.assertEqual(
            agent_pool.classify_error(1, "", "HTTP 429 Throttling.RateQuota: Too Many Requests"),
            "RATE_LIMIT",
        )

    def test_proxy_fails_fast_on_quota_429_and_bounds_persistent_5xx(self) -> None:
        calls = {"quota": 0, "err503": 0}

        class QuotaAnd503Upstream(http.server.BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, _fmt, *_args):
                return

            def do_POST(self):
                length = int(self.headers.get("Content-Length") or "0")
                if length:
                    self.rfile.read(length)
                if self.path.endswith("/quota"):
                    calls["quota"] += 1
                    payload = b'{"error":{"code":"insufficient_quota","message":"\xe8\xb4\xa6\xe6\x88\xb7\xe6\xac\xa0\xe8\xb4\xb9"}}'
                    self.send_response(429, "Too Many Requests")
                    self.send_header("Content-Type", "application/json")
                    self.send_header("Content-Length", str(len(payload)))
                    self.end_headers()
                    self.wfile.write(payload)
                    return
                calls["err503"] += 1
                payload = b'{"error":"service unavailable"}'
                self.send_response(503, "Service Unavailable")
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(payload)))
                self.end_headers()
                self.wfile.write(payload)

        upstream = http.server.ThreadingHTTPServer(("127.0.0.1", 0), QuotaAnd503Upstream)
        uport = upstream.server_address[1]
        uth = threading.Thread(target=upstream.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True)
        uth.start()
        proxy = agent_pool.LocalRetryProxy(
            f"http://127.0.0.1:{uport}/v1",
            retry_delay_ms=0,
            max_non_429_retries=2,
            provider_name="anthropic",
        )
        proxy.start()
        try:
            # 1) Quota-exhausted 429 must fail fast on attempt 1 (0 proxy retries)
            conn = http.client.HTTPConnection("127.0.0.1", proxy.port, timeout=5)
            conn.request("POST", "/v1/quota", body=b"{}", headers={"Content-Type": "application/json"})
            r1 = conn.getresponse()
            b1 = r1.read()
            conn.close()
            self.assertEqual(r1.status, 429)
            self.assertIn(b"insufficient_quota", b1)
            self.assertEqual(calls["quota"], 1)

            # 2) Persistent 503 must stop after max_non_429_retries=2 and forward 503 to client
            conn2 = http.client.HTTPConnection("127.0.0.1", proxy.port, timeout=5)
            conn2.request("POST", "/v1/down", body=b"{}", headers={"Content-Type": "application/json"})
            r2 = conn2.getresponse()
            b2 = r2.read()
            conn2.close()
            self.assertEqual(r2.status, 503)
            self.assertIn(b"service unavailable", b2)
            self.assertEqual(calls["err503"], 2)

            st = proxy.stats_snapshot()
            self.assertEqual(st["responses_quota_exhausted"], 1)
            self.assertEqual(st["retries_429"], 0)
            self.assertEqual(st["retries_5xx"], 1)
        finally:
            proxy.stop()
            upstream.shutdown()
            upstream.server_close()

    def test_default_pool_cascade_failover_and_bucket_caps(self) -> None:
        self.assertEqual(
            agent_pool.parse_model_pool("default", "kimi"),
            [
                ("kimi", "openai/gpt-4.1"),
                ("kimi", "anthropic/claude-sonnet-4"),
                ("qoder", "auto"),
                ("kimi", "qwen/qwen-max"),
            ],
        )
        strat, caps = agent_pool._resolve_pool_defaults("default", None, None)
        self.assertEqual(strat, "cascade")
        self.assertEqual(caps, {"qoder/auto": 120})
        strat2, caps2 = agent_pool._resolve_pool_defaults("default", "parallel", "qoder/auto=50")
        self.assertEqual(strat2, "parallel")
        self.assertEqual(caps2, {"qoder/auto": 50})

        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            out_dir = root / "out"
            out_dir.mkdir()
            custom_pool = "kimi/openai/gpt-4.1,kimi/anthropic/claude-sonnet-4,qoder/auto,kimi/qwen/qwen-max"
            defaults = {
                "backend": "kimi",
                "model": "openai/gpt-4.1",
                "model_pool": custom_pool,
                "mode": "readonly",
                "cwd": str(root),
                "out_dir": str(out_dir),
                "output_mode": "text",
                "min_items": 1,
                "max_items": None,
                "min_chars": 1,
                "required_keys": [],
                "retries": 1,
                "timeout": 30,
                "idle_timeout": 0,
                "reasoning_effort": None,
                "add_dirs": [],
            }
            # 10 tasks in 4-stage cascade order:
            # 1) kimi/openai/gpt-4.1 fails with 402 QUOTA_EXHAUSTED -> trips & fails over
            # 2) kimi/anthropic/claude-sonnet-4 fails 3x with 503 NETWORK_TRANSIENT -> trips (fail_threshold=3) & fails over
            # 3) qoder/auto succeeds on 3 tasks (capped at 3) -> spills remaining 7 tasks
            # 4) kimi/qwen/qwen-max succeeds on 4 tasks (capped at 4) -> remaining 3 tasks drain as POOL_EXHAUSTED
            tasks = [agent_pool.normalize_task({"id": f"c_{i:02d}", "prompt": f"p{i}"}, defaults, i) for i in range(10)]
            seen_by_bucket: dict[str, int] = {}
            lock = threading.Lock()

            def fake_worker(**kwargs):
                bk = f"{kwargs['backend']}/{kwargs['model']}"
                with lock:
                    seen_by_bucket[bk] = seen_by_bucket.get(bk, 0) + 1
                if bk == "kimi/openai/gpt-4.1":
                    return agent_pool.RunResult(rc=1, stdout="", stderr="HTTP 402 insufficient_quota", assistant_text="", duration_s=0.01)
                if bk == "kimi/anthropic/claude-sonnet-4":
                    return agent_pool.RunResult(rc=1, stdout="", stderr="HTTP 503 Service Unavailable", assistant_text="", duration_s=0.01)
                return agent_pool.RunResult(rc=0, stdout="done", stderr="", assistant_text="done", duration_s=0.01)

            summary = agent_pool._execute_pool(
                tasks,
                concurrency=2,
                stagger=0.0,
                backoff_base=0.01,
                backoff_max=0.02,
                inner_retries=1,
                adaptive=False,
                min_concurrency=1,
                log_dir=root / "logs",
                report_path=root / "report.json",
                force=True,
                explicit_binaries={},
                retry_proxy=False,
                kimi_retry_proxy_providers=(),
                bucket_limits_spec=(
                    "kimi/openai/gpt-4.1=1,kimi/anthropic/claude-sonnet-4=1,"
                    "qoder/auto=2,kimi/qwen/qwen-max=2"
                ),
                bucket_max_tasks_spec="qoder/auto=3,kimi/qwen/qwen-max=4",
                bucket_fail_threshold=3,
                pool_strategy="cascade",
                quota_switch_pct=0.0,
                worker_fn=fake_worker,
            )
            self.assertEqual(summary["ok"], 7)
            self.assertEqual(summary["fail"], 3)
            self.assertEqual(summary["error_breakdown"].get("POOL_EXHAUSTED"), 3)
            self.assertEqual(seen_by_bucket.get("kimi/openai/gpt-4.1"), 1)
            self.assertEqual(seen_by_bucket.get("kimi/anthropic/claude-sonnet-4"), 3)
            self.assertEqual(seen_by_bucket.get("qoder/auto"), 3)
            self.assertEqual(seen_by_bucket.get("kimi/qwen/qwen-max"), 4)

            bstates = summary["bucket_states"]
            self.assertTrue(bstates["kimi/openai/gpt-4.1"]["disabled"])
            self.assertIn("QUOTA_EXHAUSTED", bstates["kimi/openai/gpt-4.1"]["disabled_reason"])
            self.assertTrue(bstates["kimi/anthropic/claude-sonnet-4"]["disabled"])
            self.assertIn("3 consecutive", bstates["kimi/anthropic/claude-sonnet-4"]["disabled_reason"])
            self.assertTrue(bstates["qoder/auto"]["capped"])
            self.assertTrue(bstates["kimi/qwen/qwen-max"]["capped"])

            # Verify CLI accepts --model-pool default without --backend
            pa = agent_pool.build_parser().parse_args([
                "run", "--model-pool", "default", "--tasks", "x.json",
                "--pool-strategy", "cascade", "--bucket-max-tasks", "qoder/auto=80",
                "--bucket-fail-threshold", "4",
            ])
            self.assertEqual(pa.backend, "kimi")
            self.assertEqual(pa.model_pool, "default")
            self.assertEqual(pa.pool_strategy, "cascade")
            self.assertEqual(pa.bucket_max_tasks, "qoder/auto=80")
            self.assertEqual(pa.bucket_fail_threshold, 4)

    def test_streaming_subprocess_aborts_immediately_on_kimi_402_retry_loop(self) -> None:
        py_code = (
            "import sys, time, json; "
            "print(json.dumps({'role':'meta','type':'turn.step.retrying','failed_attempt':1,'status_code':402}), flush=True); "
            "time.sleep(30)"
        )
        t0 = time.monotonic()
        rc, out, err, timed_out, idle_timed_out = agent_pool._run_streaming_subprocess(
            [sys.executable, "-c", py_code],
            cwd="/tmp",
            env=dict(os.environ),
            timeout_s=30,
            idle_timeout_s=0,
        )
        dt = time.monotonic() - t0
        self.assertLess(dt, 4.0)
        self.assertFalse(timed_out)
        self.assertFalse(idle_timed_out)
        self.assertNotEqual(rc, 0)
        self.assertIn("status 402", err)
        self.assertEqual(agent_pool.classify_error(rc, out, err), "QUOTA_EXHAUSTED")

    def test_qoder_usage_parser_and_quota_sync(self) -> None:
        import quota_ledger
        from unittest import mock

        # Simulated PTY output using CSI 1C cursor-forward sequences for spaces
        sample = (
            "\x1b[32mQoder\x1b[1CPlan:\x1b[1CTeams\x1b[0m\r\n"
            "Plan\x1b[1CExpires\x1b[1CAt:\x1b[1CDec\x1b[1C23,\x1b[1C2026,\x1b[1C00:00:00\x1b[1CGMT+8\r\n"
            "Plan\x1b[1CCredits\x1b[1CUsed:\x1b[1C0\x1b[1C/\x1b[1C0\r\n"
            "Add-on\x1b[1CCredits\x1b[1CUsed:\x1b[1CN/A\r\n"
            "Org\x1b[1CResource\x1b[1CPackage:\x1b[1C22,903\x1b[1C/\x1b[1C50,000\r\n"
        )
        parsed = quota_ledger.parse_qoder_usage_output(sample)
        self.assertEqual(parsed["plan_name"], "Teams")
        self.assertEqual(parsed["plan_expires_at"], "2026-12-23")
        self.assertEqual(parsed["used"], 22903.0)
        self.assertEqual(parsed["limit"], 50000.0)

        with tempfile.TemporaryDirectory() as td:
            ledger_file = Path(td) / "quota_ledger.json"
            with mock.patch.object(quota_ledger, "fetch_qoder_usage_via_cli", return_value=parsed):
                view = quota_ledger.sync_qoder(path=ledger_file)
            self.assertEqual(view["effective_used"], 22903.0)
            self.assertEqual(view["effective_limit"], 50000.0)
            self.assertEqual(view["remaining"], 27097.0)
            self.assertAlmostEqual(view["used_pct"], 45.81, places=2)
            self.assertEqual(view["plan_name"], "Teams")
            self.assertEqual(view["plan_expires_at"], "2026-12-23")
            self.assertEqual(view["sync_source"], "qodercli:/usage")
            self.assertIsNotNone(view["synced_at"])

            # Subsequent local credit consumption adds cleanly on top of synced baseline
            view2 = quota_ledger.record_usage("qoder", credits=100.0, tasks=1, path=ledger_file)
            self.assertEqual(view2["effective_used"], 23003.0)
            self.assertEqual(view2["remaining"], 26997.0)

        pa = agent_pool.build_parser().parse_args(["quota", "sync", "qoder", "--json"])
        self.assertEqual(pa.quota_cmd, "sync")
        self.assertEqual(pa.provider, "qoder")
        self.assertTrue(pa.json)

    def test_quota_ledger_normalization_and_threshold_auto_switch(self) -> None:
        import quota_ledger

        self.assertEqual(quota_ledger.normalize_provider("kimi", "anthropic/claude-sonnet-4"), "anthropic")
        self.assertEqual(quota_ledger.normalize_provider("kimi", "openai/gpt-4.1"), "openai")
        self.assertEqual(quota_ledger.normalize_provider("qoder", "auto"), "qoder")

        with tempfile.TemporaryDirectory() as td:
            ledger_file = Path(td) / "quota_ledger.json"
            quota_ledger.calibrate("anthropic", used=920.0, limit=1000.0, switch_pct=90.0, path=ledger_file)
            exceeded, pct, _reason = quota_ledger.check_threshold("anthropic", path=ledger_file)
            self.assertTrue(exceeded)
            self.assertAlmostEqual(pct or 0.0, 92.0, places=1)

            quota_ledger.calibrate("openai", used=250.0, limit=1000.0, switch_pct=90.0, path=ledger_file)
            exceeded_ok, pct_ok, _ = quota_ledger.check_threshold("openai", path=ledger_file)
            self.assertFalse(exceeded_ok)
            self.assertAlmostEqual(pct_ok or 0.0, 25.0, places=1)

    def test_wall_timeout_does_not_failover_across_buckets(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            out_dir = root / "out"
            out_dir.mkdir()
            defaults = {
                "backend": "kimi",
                "model": "anthropic/claude-sonnet-4",
                "model_pool": "kimi/anthropic/claude-sonnet-4,kimi/openai/gpt-4.1",
                "mode": "readonly",
                "cwd": str(root),
                "out_dir": str(out_dir),
                "output_mode": "text",
                "min_items": 1,
                "max_items": None,
                "min_chars": 1,
                "required_keys": [],
                "retries": 1,
                "timeout": 30,
                "idle_timeout": 0,
                "reasoning_effort": None,
                "add_dirs": [],
            }
            tasks = [agent_pool.normalize_task({"id": "t_wall_to", "prompt": "heavy"}, defaults, 0)]
            seen: list[str] = []

            def fake_worker(**kwargs):
                seen.append(f"{kwargs['backend']}/{kwargs['model']}")
                return agent_pool.RunResult(rc=124, stdout="", stderr="", assistant_text="", duration_s=30.0, timed_out=True)

            summary = agent_pool._execute_pool(
                tasks,
                concurrency=1,
                stagger=0.0,
                backoff_base=0.01,
                backoff_max=0.02,
                inner_retries=1,
                adaptive=False,
                min_concurrency=1,
                log_dir=root / "logs",
                report_path=root / "report.json",
                force=True,
                explicit_binaries={},
                retry_proxy=False,
                kimi_retry_proxy_providers=(),
                pool_strategy="cascade",
                quota_switch_pct=0.0,
                worker_fn=fake_worker,
            )
            self.assertEqual(summary["fail"], 1)
            self.assertEqual(summary["error_breakdown"].get("TIMEOUT"), 1)
            self.assertEqual(seen, ["kimi/anthropic/claude-sonnet-4"])



class TestWorkerThreadCaps(unittest.TestCase):
    def test_defaults_applied_and_caller_overrides_preserved(self) -> None:
        env: dict[str, str] = {"OMP_NUM_THREADS": "8", "PATH": "/usr/bin"}
        agent_pool._apply_worker_thread_caps(env)
        self.assertEqual(env["OMP_NUM_THREADS"], "8")
        self.assertEqual(env["MKL_NUM_THREADS"], "2")
        self.assertEqual(env["OPENBLAS_NUM_THREADS"], "2")
        self.assertEqual(env["TORCH_NUM_THREADS"], "2")
        self.assertEqual(env["RAYON_NUM_THREADS"], "4")
        self.assertEqual(env["CARGO_BUILD_JOBS"], "4")
        self.assertEqual(env["GOMAXPROCS"], "4")

    def test_opt_out_flag_disables_caps(self) -> None:
        env: dict[str, str] = {"AGENT_POOL_NO_THREAD_CAPS": "1"}
        agent_pool._apply_worker_thread_caps(env)
        self.assertNotIn("OMP_NUM_THREADS", env)
        self.assertNotIn("GOMAXPROCS", env)


if __name__ == "__main__":
    unittest.main()
