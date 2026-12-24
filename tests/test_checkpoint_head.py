from pathlib import Path

import pytest

import checkpoints
import delivery as d


def _task(cwd, tmp_path, **overrides):
    task = dict(
        id="head",
        backend="kimi",
        model="m",
        cwd=str(cwd),
        out=str(tmp_path / "out.md"),
        output_mode="text",
        min_items=0,
        min_chars=1,
        required_keys=[],
    )
    task.update(overrides)
    return task


def _pin(repo):
    d.git(repo, "tag", "pinned")


def _advance(repo):
    (repo / "next").write_text("next\n")
    d.git(repo, "add", "next")
    d.git(repo, "commit", "-qm", "next")


@pytest.mark.parametrize("mode", [{"worktree": "none"}, {}], ids=["none", "omitted"])
def test_pinned_in_place_key_binds_cwd_head(repo, tmp_path, mode):
    _pin(repo)
    task = _task(repo, tmp_path, worktree_base="pinned", **mode)
    before = checkpoints.identity(task)
    assert before
    _advance(repo)
    assert d.resolve(repo, "pinned") != d.resolve(repo, "HEAD")
    after = checkpoints.identity(task)
    assert after and after != before


def test_verified_receipt_not_reused_after_head_move(repo, tmp_path):
    _pin(repo)
    task = _task(repo, tmp_path, worktree="none", worktree_base="pinned")
    Path(task["out"]).write_text("ok")
    validate = lambda *args, **kwargs: (True, 1)
    write = lambda path, text: path.write_text(text)
    key = checkpoints.identity(task)
    checkpoints.save(task, key, {}, write)
    assert checkpoints.lookup(task, key, validate)
    _advance(repo)
    moved = checkpoints.identity(task)
    assert moved and moved != key
    assert checkpoints.lookup(task, moved, validate) is None


@pytest.mark.parametrize("mode", ["auto", "keep"])
def test_pinned_worktree_key_ignores_cwd_head(repo, tmp_path, mode):
    _pin(repo)
    task = _task(repo, tmp_path, worktree=mode, worktree_base="pinned")
    before = checkpoints.identity(task)
    assert before
    _advance(repo)
    assert checkpoints.identity(task) == before


def test_unpinned_in_place_key_tracks_head(repo, tmp_path):
    task = _task(repo, tmp_path, worktree="none")
    before = checkpoints.identity(task)
    assert before and checkpoints.identity(task) == before
    _advance(repo)
    after = checkpoints.identity(task)
    assert after and after != before


@pytest.mark.parametrize("mode", [{"worktree": "none"}, {"worktree": "auto"}, {}], ids=["none", "auto", "omitted"])
def test_unresolved_pinned_ref_fails_closed(repo, tmp_path, mode):
    task = _task(repo, tmp_path, worktree_base="no-such-ref", **mode)
    assert checkpoints.identity(task) is None


@pytest.mark.parametrize("error", [OSError("git missing"), checkpoints.subprocess.TimeoutExpired("git", 10)])
def test_git_errors_fail_closed(repo, tmp_path, monkeypatch, error):
    task = _task(repo, tmp_path, worktree="none")

    def boom(*args, **kwargs):
        raise error

    monkeypatch.setattr(checkpoints.subprocess, "run", boom)
    assert checkpoints.identity(task) is None
    assert checkpoints.identity(_task(tmp_path, tmp_path)) is None


def test_head_probe_error_fails_closed(repo, tmp_path, monkeypatch):
    _pin(repo)
    task = _task(repo, tmp_path, worktree="none", worktree_base="pinned")
    real_run = checkpoints.subprocess.run

    def flaky(cmd, *args, **kwargs):
        if "HEAD^{commit}" in cmd:
            raise OSError("git missing")
        return real_run(cmd, *args, **kwargs)

    monkeypatch.setattr(checkpoints.subprocess, "run", flaky)
    assert checkpoints.identity(task) is None


def test_unborn_head_with_valid_pinned_ref_fails_closed(repo, tmp_path):
    _pin(repo)
    d.git(repo, "checkout", "-q", "--orphan", "unborn")
    task = _task(repo, tmp_path, worktree="none", worktree_base="pinned")
    assert checkpoints.identity(task) is None


def test_non_git_dir_without_ref_stays_cacheable(tmp_path):
    plain = tmp_path / "plain"
    plain.mkdir()
    task = _task(plain, tmp_path)
    key = checkpoints.identity(task)
    assert key and checkpoints.identity(task) == key
    assert checkpoints.identity(dict(task, worktree="auto")) is None
    assert checkpoints.identity(dict(task, worktree_base="pinned")) is None
