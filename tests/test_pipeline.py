import os
import subprocess
import sys
from pathlib import Path

import delivery as d
import pipeline as p
import pytest
import scheduler as sched
from test_delivery import REJECT, config, fake_pool


@pytest.fixture
def spec(tmp_path, monkeypatch, repo):
    monkeypatch.setenv("AGENT_POOL_STATE", str(tmp_path / "shared"))
    monkeypatch.setenv("AGENT_POOL_QUOTA_LEDGER", str(tmp_path / "quota.json"))
    monkeypatch.setattr(sched.quota_ledger, "LEDGER_PATH", tmp_path / "quota.json")
    sched.quota_ledger.calibrate("example", used_pct=20)
    cfg = config(repo)
    return dict(
        objective="lower cost",
        repos={"test": dict(cfg, groups=[{"id": "a", "paths": ["cost"], "kind": "fix"}])},
        budget=dict(routes=[dict(model="kimi/example/model")], cost_pct=dict(edit=1, review=1, repair=1)),
    )


def add_task(spec, repo):
    spec["repos"]["test"].pop("benchmark_cmd")
    (repo / "other").write_text("20\n")
    d.git(repo, "add", "other")
    d.git(repo, "commit", "-qm", "two")
    spec["repos"]["test"]["groups"].append(dict(id="b", paths=["other"], priority=5))


def test_interrupted_resume_and_late_arrival(spec, tmp_path, repo):
    add_task(spec, repo)
    groups = spec["repos"]["test"]["groups"]
    late = groups.pop()
    state = tmp_path / "run"
    calls = []

    def run(path, tasks, policy):
        calls.extend(t["id"] for t in tasks)
        if len(calls) == 3:
            raise RuntimeError("interrupted")
        return fake_pool(path, tasks, policy)

    with pytest.raises(RuntimeError, match="interrupted"):
        p.execute(spec, state, run)
    assert p.execute(spec, state, run)["gated"] == 1
    assert calls.count("a") == 1
    groups.append(late)
    assert p.execute(spec, state, run)["gated"] == 2
    assert calls.count("a") == calls.count("b") == 1
    assert "other" in d.read(state / "gates/test/combined.patch")
    assert p.execute(spec, state, None)["gated"] == 2
    with d.lock(state / "coordinator.lock"), pytest.raises(BlockingIOError):
        p.execute(spec, state, None)
    d.git(repo, "commit", "-qm", "moved", "--allow-empty")
    with pytest.raises(ValueError, match="Pinned"):
        p.execute(spec, state, None)


def test_priority_dedup_ownership_and_combination_failure(spec, tmp_path, repo):
    add_task(spec, repo)
    cfg = spec["repos"]["test"]
    cfg["groups"].append(cfg["groups"][0])
    cfg["final_gate_cmd"] = 'test "$(cat cost)" = 20 || test "$(cat other)" = 20'
    calls = []

    def run(folder, tasks, c):
        calls.extend(t["id"] for t in tasks)
        return fake_pool(folder, tasks, c)

    state = tmp_path / "run"
    report = p.execute(spec, state, run)
    assert calls[0:2] == ["b", "a"]
    assert report["status"] == "partial" and report["gated"] == report["held"] == 1
    assert d.load(state / "state.json")["gates"]["test"]["included"] == ["b"]
    cfg["paths"] = ["cost"]
    with pytest.raises(ValueError, match="Overlapping"):
        p.plan(spec)


def test_counterexample_repair_new_benchmark_and_durable_rule(spec, tmp_path):
    cfg = spec["repos"]["test"]
    cfg["counterexample_cmd"] = 'test "$(cat cost)" != "10"'
    calls = []

    def run(folder, tasks, c):
        rows = fake_pool(folder, tasks, c)
        for t in tasks:
            if t["mode"] == "readonly" and len(calls) == 1:
                d.save(rows[t["id"]]["out"], REJECT)
            if t["mode"] == "yolo" and len(calls) > 1:
                assert "cost 0" in t["prompt"]
                patch = Path(rows[t["id"]]["patch"])
                patch.write_text(d.read(patch).replace("+10", "+11"))
        calls.append(folder)
        return rows

    cfg["final_gate_cmd"] = 'test "$(cat cost)" = 11'
    report = p.execute(spec, tmp_path / "run", run)
    assert report["status"] == "done" and len(calls) == 4
    assert report["recovered"] == report["cases"] == 1 and report["gains_pct"] == [45]
    assert report["recovery_pct"] == 100 and report["fixes_per_100"] is None
    assert p.execute(spec, tmp_path / "next", fake_pool)["outcomes"] == {"verification_failed": 1}


def test_budget_reserves_across_runs_and_defers_until_fresh(spec, tmp_path):
    sched.quota_ledger.calibrate("example", used_pct=79)
    assert sched.capacity(spec, "edit", 20, reserve=True)["batch"] == 1
    assert sched.capacity(spec, "review", 20)["capacity"] == 10
    assert p.execute(spec, tmp_path / "run", None)["status"] == "deferred"
    sched.quota_ledger.calibrate("example", used_pct=5)
    assert p.execute(spec, tmp_path / "run", fake_pool)["status"] == "done"
    spec["budget"]["max_age_s"] = 0
    with pytest.raises(sched.Deferred):
        sched.capacity(spec, "edit", 2)


def test_bounded_repairs_and_missing_review(spec, tmp_path):
    def run(folder, tasks, c):
        rows = fake_pool(folder, tasks, c)
        for t in tasks:
            if t["mode"] == "readonly":
                d.save(rows[t["id"]]["out"], REJECT)
            else:
                patch = Path(rows[t["id"]]["patch"])
                patch.write_text(d.read(patch).replace("+10", "+1" + folder.parents[1].name))
        return rows

    report = p.execute(spec, tmp_path / "run", run)
    assert report["review_attempts"] == 3 and report["outcomes"] == {"rejected": 1}
    assert report["gated"] == 0 and report["status"] == "partial"

    def errors(folder, tasks, c):
        return {
            k: (dict(ok=False, error_kind="TIMEOUT") if k.startswith("rt_") else v)
            for k, v in fake_pool(folder, tasks, c).items()
        }

    report = p.execute(spec, tmp_path / "unreviewed", errors)
    assert report["infra_errors"] == 6 and report["outcomes"] == {"unreviewed": 1}


def test_publication_cross_gate_receipt_and_outcomes(repo, tmp_path, spec):
    spec["cross_gate_cmd"] = 'test "$(cat "$POOL_REPO_test/cost")" = 10'
    spec["repos"]["test"]["publish"] = [
        sys.executable,
        "-c",
        """import json,sys
r=json.load(sys.stdin)
print(json.dumps(dict(head=r["head"],url="https://example.org/requests/1")))""",
    ]
    root = tmp_path / "run"
    report = p.execute(spec, root, fake_pool)
    assert report["published"] == 1 and report["merged"] == 0
    assert p.execute(spec, root, None)["published"] == 1
    mr = dict(head=d.resolve(repo, "feat/result"), status="merged", url="https://example.org/requests/1")
    report = p.reconcile(root, dict(mrs={"test": mr}, quota_points=10))
    assert report["fixes_per_100"] == 10 and report["merge_pct"] == 100 and report["regression_pct"] is None
    assert p.reconcile(root, dict(mrs={"test": dict(mr, regressed=False)}))["regression_pct"] == 0
    with pytest.raises(ValueError):
        p.reconcile(root, dict(mrs={"test": dict(mr, head="stale")}))


def test_cli_offline_real_pool(spec, tmp_path, monkeypatch):
    # No provider configuration, network, real model or remote.
    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.setenv("PATH", str(tmp_path) + os.pathsep + os.environ["PATH"])
    binary = tmp_path / "kimi"
    binary.write_text("""#!/usr/bin/env python3
from pathlib import Path
import json,sys
if '--agent-file' in sys.argv:
    out=json.dumps(dict(verdict='PASS',critical=[],major=[],summary='verified'))
else:
    Path('cost').write_text('10\\n')
    out='edited'
print(json.dumps(dict(role='assistant',content=out)))
""")
    binary.chmod(0o700)
    base = Path(__file__).resolve().parents[1]
    cmd = [
        sys.executable,
        str(base / "scripts/agent_pool.py"),
        "pipeline",
        "run",
        "--spec",
        str(tmp_path / "plan.json"),
        "--state",
        str(tmp_path / "run"),
    ]
    d.save(tmp_path / "plan.json", spec)
    subprocess.run(cmd, check=True, timeout=30)
    assert d.load(tmp_path / "run/report.json")["gated"] == 1


def test_cross_repo_gate_blocks_publish_until_combination_passes(spec, repo, tmp_path):
    other = tmp_path / "peer"
    d.git(tmp_path, "clone", "--quiet", str(repo), str(other))
    cfg = spec["repos"]["test"]
    spec["repos"]["peer"] = dict(cfg, repo_dir=str(other), groups=[], include=["co*"])
    spec["cross_gate_cmd"] = (
        'test "$(cat "$POOL_REPO_test/cost")" = "$(cat "$POOL_REPO_peer/cost")" && test -f ready'
    )
    root = tmp_path / "run"
    with pytest.raises(subprocess.CalledProcessError):
        p.execute(spec, root, fake_pool)
    assert d.load(root / "state.json")["status"] == "blocked"
    assert d.load(root / "state.json")["delivery"] == {}
    (root / "ready").touch()
    assert p.execute(spec, root, None)["status"] == "done"
    assert (other / "cost").read_text() == "20\n"


def test_uncertain_publish_never_repeats(spec, tmp_path):
    root = tmp_path / "run"
    marker = tmp_path / "calls"
    spec["repos"]["test"]["publish"] = [
        sys.executable,
        "-c",
        f"from pathlib import Path; Path({str(marker)!r}).open('a').write('called'); raise SystemExit(2)",
    ]
    with pytest.raises(subprocess.CalledProcessError):
        p.execute(spec, root, fake_pool)
    with pytest.raises(RuntimeError, match="Unconfirmed"):
        p.execute(spec, root, None)
    assert marker.read_text() == "called"


def test_review_quota_pause_reuses_prior_vote(spec, tmp_path):
    spec["budget"]["reserve_pct"] = 1
    sched.quota_ledger.calibrate("example", used_pct=88)
    requests = []

    def run(folder, tasks, policy):
        requests.extend(t["id"] for t in tasks)
        return fake_pool(folder, tasks, policy)

    root = tmp_path / "run"
    assert p.execute(spec, root, run)["status"] == "deferred"
    assert requests == ["a", "rt_a_r0"]
    sched.quota_ledger.calibrate("example", used_pct=10)
    assert p.execute(spec, root, run)["status"] == "done"
    assert requests == ["a", "rt_a_r0", "rt_a_r1"]


def test_switch_and_deadline(spec):
    sched.quota_ledger.calibrate("example", used_pct=90)
    sched.quota_ledger.calibrate("second", used_pct=10)
    spec["budget"]["routes"].append(dict(model="kimi/second/mock"))
    assert sched.capacity(spec, "review", 3)["provider"] == "second"
    spec["budget"]["deadline"] = "2001-01-01T00:00:00+00:00"
    with pytest.raises(sched.Deferred):
        sched.capacity(spec, "edit", 1)


def test_resubmitted_rejected_bytes_never_get_a_fresh_vote(tmp_path, spec):
    votes = []

    def runner(folder, tasks, cfg):
        rows = fake_pool(folder, tasks, cfg)
        for t in tasks:
            if t["mode"] == "readonly":
                votes.append(t["id"])
                d.save(rows[t["id"]]["out"], REJECT)
        return rows

    result = p.execute(spec, tmp_path / "run", runner)
    assert len(votes) == 2 and result["gated"] == 0 and result["outcomes"] == {"rejected": 1}


def local_tool(value):
    return {
        "fix": [sys.executable, "-c", f"from pathlib import Path; Path('cost').write_text('{value}\\n')"],
        "check": [sys.executable, "-c", "from pathlib import Path; exit(int(Path('cost').read_text()) != 10)"],
    }


def measure(command, mode="strict"):
    return {"name": "tests", "argv": [sys.executable, "-c", "import json; " + command], "mode": mode}


def with_remote(repo, spec, tmp_path):
    remote = tmp_path / "upstream.git"
    d.git(repo, "init", "-q", "--bare", str(remote))
    d.git(repo, "remote", "add", "origin", str(remote))
    d.git(repo, "push", "-q", "origin", "HEAD:refs/heads/main")
    cfg = spec["repos"]["test"]
    cfg["base"] = "origin/main"
    cfg["push"] = {"remote": "origin", "target": "main"}
    return remote


def test_tool_only_with_review_and_delivery(spec, tmp_path, repo):
    remote = with_remote(repo, spec, tmp_path)
    cfg = spec["repos"]["test"]
    cfg["autofix"] = local_tool(10)
    cfg["checks"] = [
        measure('print(json.dumps(dict(tests={"example":"passed"}, diagnostics=["old"])))', "no_regression")
    ]
    spec["budget"]["routes"][0]["stages"] = ["review"]
    root = tmp_path / "run"
    report = p.execute(spec, root, fake_pool)
    assert report["tools"] == {"ready": 1}
    assert report["workers"]["stages"] == {"review": 2}
    assert report["workers"]["reported_tokens"] is None
    assert report["pushed"] == 1 and report["published"] == 0
    assert report["status"] == "done" and report["checks"]["test"]["results"]["tests"]["ok"]
    receipt = report["delivery"]["test"]
    assert d.resolve(remote, "main") == receipt["head"] != d.resolve(repo, "HEAD")
    assert d.git(remote, "show", "main:cost") == "10"
    assert report == p.execute(spec, root, None)
    assert (repo / "cost").read_text() == "20\n"


def test_same_count_new_failure_blocks_before_push(spec, tmp_path, repo):
    remote = with_remote(repo, spec, tmp_path)
    cfg = spec["repos"]["test"]
    cfg["checks"] = [
        measure('print(json.dumps(dict(tests={}, diagnostics=[open("cost").read().strip()])))', "no_regression")
    ]
    root = tmp_path / "run"
    with pytest.raises(d.AcceptanceError):
        p.execute(spec, root, fake_pool)
    report = d.load(root / "report.json")
    assert report["status"] == "blocked" and report["reason"] and report["gated"] == 0
    assert d.resolve(remote, "main") == d.resolve(repo, "HEAD") and not report["delivery"]
    assert not d.git(repo, "branch", "--list", cfg["branch"])


def test_uncertain_push_reconciles_read_only(spec, tmp_path, repo, monkeypatch):
    remote = with_remote(repo, spec, tmp_path)
    root = tmp_path / "run"
    original = p.push_delivery.send

    def lost_ack(*args):
        original(*args)
        raise TimeoutError("lost response")

    monkeypatch.setattr(p.push_delivery, "send", lost_ack)
    with pytest.raises(TimeoutError):
        p.execute(spec, root, fake_pool)
    assert d.load(root / "report.json")["pushed"] == 0
    monkeypatch.setattr(p.push_delivery, "send", None)
    report = p.execute(spec, root, None)
    assert report["pushed"] == 1 and report["delivery"]["test"]["head"] == d.resolve(remote, "main")


def test_worker_retry_only_for_transient_failures(spec, tmp_path):
    spec["worker_retries"] = 1
    calls = []

    def runner(folder, tasks, cfg):
        calls.extend(t["id"] for t in tasks)
        if len(calls) == 1:
            return {"a": {"ok": False, "error_kind": "TIMEOUT"}}
        return fake_pool(folder, tasks, cfg)

    root = tmp_path / "run"
    report = p.execute(spec, root, runner)
    assert calls == ["a", "a", "rt_a_r0", "rt_a_r1"]
    assert report["gated"] == 1 and report["workers"]["failed"] == 1
    assert report["workers"]["stages"] == {"edit": 2, "review": 2}
    assert p.execute(spec, root, None) == report

    def scope_violation(folder, tasks, cfg):
        return {"a": {"ok": False, "error_kind": "SCOPE_VIOLATION"}}

    report = p.execute(spec, tmp_path / "denied", scope_violation)
    assert report["workers"]["failed"] == 1 and report["exceptions"]["a"] == "SCOPE_VIOLATION"


def test_residual_patch_reaches_worker_and_is_reviewed_as_one_diff(spec, tmp_path, repo, monkeypatch):
    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.setenv("PATH", str(tmp_path) + os.pathsep + os.environ["PATH"])
    binary = tmp_path / "kimi"
    binary.write_text("""#!/usr/bin/env python3
from pathlib import Path
import json,sys
if '--agent-file' in sys.argv:
    out=json.dumps(dict(verdict='PASS',critical=[],major=[],summary='verified'))
else:
    assert Path('cost').read_text().strip() == '15'
    Path('cost').write_text('10\\n')
    out='edited'
print(json.dumps(dict(role='assistant',content=out)))
""")
    binary.chmod(0o700)
    spec["repos"]["test"]["autofix"] = local_tool(15)
    root = tmp_path / "run"
    report = p.execute(spec, root)
    assert report["status"] == "done" and report["tools"] == {"residual": 1}
    assert report["workers"]["stages"] == {"edit": 1, "review": 2}
    patch = d.read(root / "gates/test/combined.patch")
    assert "-20\n+10" in patch and "+15" not in patch
    assert (repo / "cost").read_text() == "20\n"


def test_strict_measurement_repeats_at_land(spec, tmp_path, repo):
    cfg = spec["repos"]["test"]
    marker = tmp_path / "ready"
    marker.touch()
    cfg["checks"] = [measure(
        f'from pathlib import Path; ok=Path({str(marker)!r}).exists(); '
        'print(json.dumps(dict(tests={"t":"passed" if ok else "skipped"}, diagnostics=[])))'
    )]
    root = tmp_path / "run"
    p.execute(spec, root, fake_pool)
    args = type("Args", (), {
        "manifest": root / "gates/test/manifest.json", "branch": cfg["branch"], "spec": None,
        "final_gate_cmd": cfg["final_gate_cmd"], "report_out": root / "land/report.json",
    })
    with pytest.raises(ValueError, match="--spec"):
        d.cmd_land(args)
    marker.unlink()
    args.spec = tmp_path / "spec.json"
    d.save(args.spec, spec)
    with pytest.raises(d.AcceptanceError):
        d.cmd_land(args)
    assert not d.git(repo, "branch", "--list", cfg["branch"])


def test_no_partial_delivery_on_stale_target_or_missing_ack(spec, tmp_path, repo, monkeypatch):
    remote = with_remote(repo, spec, tmp_path)
    root = tmp_path / "run"
    original = d.resolve(remote, "main")
    sent = []

    def uncertain(*args):
        sent.append(1)
        raise TimeoutError("timeout")

    monkeypatch.setattr(p.push_delivery, "send", uncertain)
    with pytest.raises(TimeoutError):
        p.execute(spec, root, fake_pool)
    with pytest.raises(ValueError, match="pinned base"):
        p.execute(spec, root, None)
    assert sent == [1] and d.resolve(remote, "main") == original


def test_push_policy_must_be_explicit(spec, tmp_path, repo):
    with_remote(repo, spec, tmp_path)
    cfg = spec["repos"]["test"]
    cfg["branch"] = "main"
    with pytest.raises(ValueError, match="distinct"):
        p.plan(spec)
    cfg.update(branch="feat/test", publish=["unused"])
    with pytest.raises(ValueError, match="delivery method"):
        p.plan(spec)


def test_unchanged_is_not_an_edit_or_a_pass(spec, tmp_path, repo):
    cfg = spec["repos"]["test"]
    cfg["autofix"] = local_tool(20)
    cfg["autofix"]["check"] = [sys.executable, "-c", "pass"]
    report = p.execute(spec, tmp_path / "run", None)
    assert report["status"] == "partial" and report["tools"] == {"unchanged": 1}
    assert not report["gated"] and not report["workers"]["stages"]
