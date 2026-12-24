import subprocess
from pathlib import Path

import pytest

import agent_pool as ap
import delivery as d
import evolution as ev


def test_only_owned_checkout_can_rollback_and_remove(tmp_path, repo):
    parent, wt, cwd = ap._create_task_worktree(
        str(repo), base_ref=None, worktree_root=tmp_path, worker_slug="safe"
    )
    (wt / "alias").symlink_to(repo)
    (wt / "cost").write_text("10")
    (wt / "new").write_text("keep")
    for name in [".git", "alias/cost", str(repo / "cost"), "../repo/cost", "*.txt"]:
        ap._revert_git_files(cwd, [name], expected_root=wt)
    ap._revert_git_files(cwd, ["new"], expected_root=repo)
    assert (wt / "new").is_file() and (wt / ".git").is_file()
    ap._remove_task_worktree(parent, repo)
    assert (repo / "cost").read_text() == "20\n"
    ap._revert_git_files(cwd, ["new", "cost"], expected_root=wt)
    assert not (wt / "new").exists() and (wt / "cost").read_text() == "20\n"
    d.git(repo, "config", "extensions.worktreeConfig", "true")
    d.git(repo, "config", "--local", "core.worktree", str(repo))
    with pytest.raises(ValueError, match="shared"):
        ap._create_task_worktree(str(repo), base_ref=None, worktree_root=tmp_path, worker_slug="unsafe")
    (repo / "cost").write_text("local edit")
    ap._revert_git_files(cwd, ["cost"], expected_root=wt)
    assert (repo / "cost").read_text() == "local edit"
    d.git(repo, "config", "--unset", "core.worktree")
    ap._remove_task_worktree(parent, wt)
    assert not wt.exists()


def test_verified_checkpoint_binds_task_sha_output_and_patch(repo, tmp_path):
    out, patch = tmp_path / "a.md", tmp_path / "a.patch"
    out.write_text("ok")
    patch.write_text("diff")
    task = dict(
        id="a",
        backend="kimi",
        model="m",
        cwd=str(repo),
        prompt="x",
        out=str(out),
        output_mode="text",
        min_items=0,
        min_chars=1,
        required_keys=[],
        patch_dir=str(tmp_path),
    )

    def lookup(t):
        return ap.checkpoints.lookup(t, ap.checkpoints.identity(t), ap.validate_output_file)

    assert not lookup(task)
    ap.checkpoints.save(task, ap.checkpoints.identity(task), {"patch": patch}, ap.atomic_write_text)
    assert lookup(task)["patch"] == str(patch)
    for field in ["prompt", "allowed_paths", "verify_cmd", "worktree_base"]:
        assert not lookup(dict(task, **{field: "changed"}))
    out.write_text("also valid")
    assert not lookup(task)
    out.write_text("ok")
    patch.write_text("changed")
    assert not lookup(task)
    patch.write_text("diff")
    d.git(repo, "commit", "--allow-empty", "-qm", "new base")
    assert not lookup(task)


PASS = dict(verdict="PASS", critical=[], major=[], summary="checked")
REJECT = dict(PASS, verdict="REJECT", counterexample="cost 0")
CONCERN = dict(PASS, major=["ambiguous"])


def fake_pool(folder, tasks, cfg):
    results = {}
    for t in tasks:
        tid = t["id"]
        if t["mode"] == "readonly":
            out = folder / (tid + ".json")
            d.save(out, PASS)
            results[tid] = dict(id=tid, out=str(out), ok=True)
        else:
            path = t["allowed_paths"][0]
            patch = Path(t["patch_dir"]) / (tid + ".patch")
            patch.parent.mkdir(parents=True, exist_ok=True)
            patch.write_text(
                f"diff --git a/{path} b/{path}\n--- a/{path}\n+++ b/{path}\n@@ -1 +1 @@\n-20\n+10\n"
            )
            results[tid] = dict(id=tid, ok=True, patch=str(patch))
    return results


def config(repo):
    return dict(
        name="test",
        repo_dir=str(repo),
        target_paths=["cost"],
        objective="lower cost",
        base="HEAD",
        candidates=2,
        benchmark_repeats=2,
        correctness_cmd="test -f cost",
        benchmark_cmd="""printf '{"metric":%s}\\n' "$(cat cost)" """,
        final_gate_cmd='test "$(cat cost)" = 10',
        branch="feat/result",
    )


@pytest.mark.parametrize("vote", [REJECT, CONCERN, dict(PASS, verdict="CONCERNS"), {}, None])
def test_no_winner_without_all_votes(tmp_path, repo, vote):
    out = tmp_path / "arena"

    def runner(folder, tasks, cfg):
        rows = fake_pool(folder, tasks, cfg)
        for tid, row in rows.items():
            if tid.startswith("rt_") and tid.endswith("_r1"):
                d.save(row["out"], vote)
        return rows

    report = ev.tournament(config(repo), out, runner)
    assert len(report["survivors"]) == 2 and report["champion"] is None
    assert not (out / "winner.patch").exists() and not (out / "manifest.json").exists()


def test_full_diff_retry_only_timeout(tmp_path):
    patch = tmp_path / "large"
    patch.write_text("+" * 64000 + "tail-marker")
    entry = dict(
        id="x", base="abc", goal="x", repo_dir="r", patch=str(patch), sha256=d.sha(patch), verified=True
    )
    calls = []

    def runner(folder, tasks, cfg):
        assert all("tail-marker" in t["prompt"] for t in tasks)
        rows = fake_pool(folder, tasks, cfg)
        calls.append(list(rows))
        if len(calls) == 1:
            d.save(rows["rt_x_r0"]["out"], REJECT)
            rows["rt_x_r1"] = dict(ok=False, error_kind="TIMEOUT")
        return rows

    d.review(tmp_path, [entry], {}, runner)
    assert calls == [["rt_x_r0", "rt_x_r1"], ["rt_x_r1"]]
    assert entry["status"] == "rejected"


def test_land_refuses_existing_branch_and_changed_bytes(repo, tmp_path):
    cfg = config(repo)
    report = ev.tournament(cfg, tmp_path / "arena", fake_pool)
    entry = report["champion"]
    assert entry["gain_pct"] == 50
    args = repo, report["base"], [entry]
    with pytest.raises(subprocess.CalledProcessError):
        d.land(*args, dict(cfg, final_gate_cmd="exit 1"), tmp_path)
    with pytest.raises(ValueError):
        d.land(*args, dict(cfg, final_gate_cmd="echo 30 > cost"), tmp_path)
    r = d.land(*args, cfg, tmp_path)
    assert d.git(repo, "show", "feat/result:cost") == "10"
    assert d.git(repo, "show", "HEAD:cost") == "20"
    with pytest.raises(ValueError, match="replace branch"):
        d.land(*args, cfg, tmp_path)
    assert d.resolve(repo, cfg["branch"]) == r["head"]
    Path(entry["patch"]).write_text("modified")
    with pytest.raises(ValueError):
        d.land(*args, dict(cfg, branch="feat/other"), tmp_path)


def test_tournament_repairs_objections_then_rebenchmarks(repo, tmp_path):
    def runner(folder, tasks, cfg):
        rows = fake_pool(folder, tasks, cfg)
        for tid, row in rows.items():
            if tid.startswith("rt_") and "_fix" not in tid:
                d.save(row["out"], CONCERN)
            if tid.endswith("_fix"):
                path = Path(row["patch"])
                path.write_text(d.read(path).replace("+10", "+9"))
        return rows

    report = ev.tournament(config(repo), tmp_path / "arena", runner)
    assert report["champion"]["id"].endswith("_fix")
    assert report["champion"]["gain_pct"] == 55
    assert d.approved(report["champion"], 2)
    report["champion"]["base"] = "different"
    assert not d.approved(report["champion"], 2)


def test_checkpoint_miss_does_not_accept_stale_text(tmp_path, repo):
    task = dict(
        id="old",
        backend="kimi",
        model="test",
        mode="readonly",
        cwd=str(repo),
        prompt="new",
        out=str(tmp_path / "previous.md"),
        output_mode="text",
        min_items=1,
        min_chars=1,
        required_keys=[],
        retries=0,
        timeout=20,
        reasoning_effort=None,
        add_dirs=[],
    )
    Path(task["out"]).write_text("previous output")

    def worker(**kwargs):
        return ap.RunResult(rc=0, stdout="", stderr="", assistant_text="", duration_s=0)

    r = ap.execute_task(
        task,
        binaries={"kimi": "mock"},
        cfg_base=tmp_path,
        log_dir=tmp_path,
        gate=ap.AdaptiveConcurrencyGate(max_limit=1, adaptive=False),
        stagger_idx=0,
        stagger_s=0,
        backoff_base_s=0,
        backoff_max_s=0,
        inner_retries=0,
        force=False,
        worker_fn=worker,
    )
    assert not r["ok"] and r["error_kind"] == "INVALID_OUTPUT"
