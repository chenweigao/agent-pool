import importlib.util
import json
import os
import subprocess
import sys
from pathlib import Path
from unittest import mock

import pool_watch as watch
import pytest

spec = importlib.util.spec_from_file_location(
    "monitor_under_test", Path(__file__).resolve().parents[1] / "monitor/monitor.py"
)
monitor = importlib.util.module_from_spec(spec)
spec.loader.exec_module(monitor)


@pytest.fixture(autouse=True)
def isolated_state(monkeypatch, tmp_path):
    monkeypatch.setenv("AGENT_POOL_STATE", str(tmp_path))
    monkeypatch.setattr(monitor, "REGISTRY", tmp_path / "registry.json")
    monkeypatch.setattr(monitor, "_registry", {})
    monkeypatch.setattr(monitor, "_quota_ledger", None)
    monkeypatch.setattr(monitor, "_last_live", None)


@pytest.mark.parametrize(
    "args,index",
    [
        (["agent-pool", "run"], 1),
        (["/opt/app/agent-pool-v3", "retry"], 1),
        (["/bin/python3.12", "-B", "/opt/app/agent_pool.py", "run"], 3),
        (["python", "/opt/app/agent-pool-local", "run"], 2),
        (["python3", "-m", "agent_pool_pkg.agent_pool", "run"], 3),
        (["python3", "-c", "agent-pool", "run"], None),
        (["kimi", "-p", "agent-pool", "run"], None),
        (["python3", "/x/agent_pool.py", "pipeline", "run"], None),
        (["python3", "-B"], None),
        ([], None),
    ],
)
def test_command(args, index):
    assert monitor._pool_command(args) == index


@pytest.mark.parametrize(
    "args,name",
    [
        (["run", "--report=pool_report.json"], "pool_report.json"),
        (["retry", "--report", "old.json"], "old.retry.json"),
        (
            ["retry", "--report", "old.json", "--out-report", "custom.json"],
            "custom.json",
        ),
        (["retry", "--report", "/"], None),
    ],
)
def test_proc_scanner(tmp_path, args, name):
    raw = "\0".join(["python3", "/opt/app/agent_pool.py", *args]).encode()
    with (
        mock.patch.object(monitor.os, "listdir", return_value=["47"]),
        mock.patch.object(monitor.os, "readlink", return_value=str(tmp_path)),
        mock.patch.object(Path, "stat", return_value=mock.Mock(st_uid=os.getuid())),
        mock.patch.object(Path, "read_bytes", return_value=raw),
        mock.patch.object(Path, "resolve", lambda p: p),
    ):
        pools, _ = monitor.scan_processes()
    assert set(pools) == ({str(tmp_path / name)} if name else set())


def report(tmp_path, **overrides):
    p = tmp_path / "pool_report.json"
    data = {
        "status": "done",
        "total": 3,
        "done": 3,
        "ok": 2,
        "fail": 1,
        "skipped": 1,
        "in_flight_count": 0,
        "pending": 0,
        "tasks_snapshot": [{"prompt": "private prompt"}],
    }
    p.write_text(json.dumps(dict(data, **overrides)))
    return p


def test_history(tmp_path, monkeypatch):
    p = report(tmp_path)
    assert watch.register(p) and watch.register(p)
    assert watch.summary(p)["new_ok"] == 1
    assert "private prompt" not in str(watch.summary(p))
    monkeypatch.setattr(monitor, "scan_processes", lambda: ({}, {}))
    assert len(list((tmp_path / "monitor-inbox").glob("*.json"))) == 1
    view = monitor._collect_fresh()
    assert view["totals"]["pools_live"] == 0
    assert view["pools"][0]["report"] == str(p)
    assert str(p) in json.loads(monitor.REGISTRY.read_text())
    assert not list((tmp_path / "monitor-inbox").glob("*.json"))
    assert "private prompt" not in str(view)


def test_history_does_not_import_replaced_reports(tmp_path):
    p = report(tmp_path)
    watch.register(p)
    os.utime(p, (1000, 1000))
    assert monitor._import_receipts(2000) == []
    assert not monitor._registry


def test_partial_not_reported_as_done(tmp_path):
    with pytest.raises(ValueError):
        watch.register(report(tmp_path, pending=1))
    assert not watch.register(report(tmp_path, status="running"))


def test_notify_one_shot(tmp_path):
    send = mock.Mock(
        return_value=subprocess.CompletedProcess([], 0, stdout='{"runId":"ok"}')
    )
    assert watch.notify("thread-a", "run-a", "receipt-ready", send) == "submitted"
    assert watch.notify("thread-a", "run-a", "receipt-ready", send) == "already-claimed"
    send.assert_called_once()
    assert send.call_args.args[0] == ["t3", "thread", "send", "thread-a", "-", "--json"]
    assert "receipt-ready" in send.call_args.kwargs["input"]
    assert (
        watch.notify("thread-a", "run-b", "failed", mock.Mock(side_effect=OSError))
        == "unconfirmed"
    )
    with pytest.raises(ValueError):
        watch.notify("thread-a", "untrusted\nmessage", "failed", send)


def test_watch_binds_receipt_only_once(tmp_path, monkeypatch):
    receipt = tmp_path / "final.json"
    notify = mock.Mock(return_value="submitted")
    monkeypatch.setattr(watch, "notify", notify)
    monkeypatch.setattr(watch, "wait_for_exit", lambda *_: receipt.write_text("{}"))
    args = [
        "watch",
        "--cwd",
        str(tmp_path),
        "--receipt",
        str(receipt),
        "--thread",
        "a",
        "--run-id",
        "b",
        "--pid",
        "42",
    ]
    assert watch.main(args) == 0
    notify.assert_called_once_with("a", "b", "receipt-ready")
    with pytest.raises(SystemExit):
        watch.main(args)
    args[4] = str(tmp_path / "other.json")
    with pytest.raises(SystemExit):
        watch.main(args)
    assert notify.call_count == 1
    assert json.loads((tmp_path / "watch/b.json").read_text())["receipt"] == str(
        receipt
    )


@pytest.mark.skipif(not hasattr(os, "pidfd_open"), reason="requires Linux pidfd")
def test_exit_event(tmp_path):
    with subprocess.Popen(
        [sys.executable, "-c", "import sys; sys.stdin.read()"],
        cwd=tmp_path,
        stdin=subprocess.PIPE,
    ) as child:
        try:
            with pytest.raises(ValueError):
                watch.wait_for_exit(child.pid, tmp_path.parent)
            select = watch.select.select

            def unblock(*args):
                child.stdin.close()
                return select(*args, 5)

            with mock.patch.object(
                watch.select, "select", side_effect=unblock
            ) as ready:
                watch.wait_for_exit(child.pid, tmp_path)
            ready.assert_called_once()
        finally:
            child.stdin.close()
            child.wait(timeout=5)
