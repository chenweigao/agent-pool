import subprocess

import delivery as d
import push_delivery as pd
import pytest

CFG = {"remote": "origin", "target": "main"}


@pytest.fixture
def remote(repo, tmp_path):
    bare = tmp_path / "remote.git"
    d.git(repo, "init", "-q", "--bare", str(bare))
    d.git(repo, "remote", "add", "origin", str(bare))
    d.git(repo, "push", "-q", "origin", "HEAD:refs/heads/main")
    return bare


def _release(repo, base, tmp_path, branch="task/result"):
    with d.checkout(repo, base) as root:
        (root / "cost").write_text("10\n")
        d.git(root, "add", "cost")
        tree = d.git(root, "write-tree")
        head = d.git(root, "commit-tree", tree, "-p", base, "-m", "release")
        d.git(repo, "fetch", "--quiet", "--no-write-fetch-head", "--no-tags", str(root), head)
        d.git(repo, "update-ref", "refs/heads/" + branch, head, "")
    return {"branch": branch, "head": head, "base": base, "tree": tree}


def _ref_exists(repo, ref):
    return (
        subprocess.run(["git", "-C", str(repo), "show-ref", "--verify", "--quiet", ref], check=False).returncode == 0
    )


def test_validate_accepts_plain_names():
    pd.validate(CFG)
    pd.validate({"remote": "up-stream.2", "target": "release/v1"})


@pytest.mark.parametrize(
    "cfg", [{}, {"remote": "origin"}, dict(CFG, force=True), dict(CFG, url="x"), [], None]
)
def test_validate_requires_exact_keys(cfg):
    with pytest.raises(ValueError):
        pd.validate(cfg)


@pytest.mark.parametrize(
    "remote", ["", "-o", "--upload-pack=x", "https://h/x", "git@h:x", "a/b", "a b", "a:b", ".o", None, 7]
)
def test_validate_rejects_bad_remote(remote):
    with pytest.raises(ValueError):
        pd.validate(dict(CFG, remote=remote))


@pytest.mark.parametrize(
    "target",
    [
        "",
        "-m",
        "refs/heads/main",
        "refs/pull/1/head",
        "HEAD",
        "@",
        "@{-1}",
        "@{upstream}",
        "@{u}",
        "@{push}",
        "a@{b}",
        "a..b",
        "a//b",
        "a.lock",
        ".x",
        "a b",
        "a\\b",
        "/m",
        "m/",
        None,
        7,
    ],
)
def test_validate_rejects_bad_target(target):
    with pytest.raises(ValueError):
        pd.validate(dict(CFG, target=target))


def test_validate_rejects_shorthand_even_with_branch_reflog(repo, monkeypatch):
    d.git(repo, "checkout", "-q", "-b", "other")
    d.git(repo, "checkout", "-q", "-")
    monkeypatch.chdir(repo)
    assert (
        subprocess.run(
            ["git", "check-ref-format", "--branch", "@{-1}"], capture_output=True, check=False
        ).returncode
        == 0
    )
    for target in ("HEAD", "@", "@{-1}", "@{upstream}", "@{u}", "@{push}"):
        with pytest.raises(ValueError):
            pd.validate(dict(CFG, target=target))


def test_preflight_checks_remote_and_pinned_base(repo, remote, tmp_path):
    base = d.resolve(repo, "HEAD")
    pd.preflight(repo, base, CFG)
    with pytest.raises(ValueError):
        pd.preflight(repo, base, dict(CFG, remote="nosuch"))
    with pytest.raises(ValueError):
        pd.preflight(repo, "0" * 40, CFG)
    with pytest.raises(ValueError):
        pd.preflight(repo, base[:12], CFG)
    d.git(repo, "remote", "set-url", "--push", "--add", "origin", str(tmp_path / "other.git"))
    with pytest.raises(ValueError):
        pd.preflight(repo, base, CFG)


def test_preflight_refuses_advanced_or_deleted_target(repo, remote):
    base = d.resolve(repo, "HEAD")
    other = d.git(
        repo, "commit-tree", d.git(repo, "rev-parse", base + "^{tree}"), "-p", base, "-m", "other"
    )
    d.git(repo, "push", "-q", str(remote), other + ":refs/heads/main")
    with pytest.raises(ValueError):
        pd.preflight(repo, base, CFG)
    d.git(repo, "push", "-q", str(remote), ":refs/heads/main")
    with pytest.raises(ValueError):
        pd.preflight(repo, base, CFG)


def test_send_pushes_exact_release_and_confirms(repo, remote, tmp_path, monkeypatch):
    base = d.resolve(repo, "HEAD")
    receipt = _release(repo, base, tmp_path)
    d.git(repo, "tag", "v1")
    real = pd.subprocess.run
    calls = []

    def spy(args, *a, **k):
        calls.append(args)
        return real(args, *a, **k)

    monkeypatch.setattr(pd.subprocess, "run", spy)
    result = pd.send(repo, receipt, CFG)
    assert result == {
        "remote": "origin",
        "ref": "refs/heads/main",
        "head": receipt["head"],
        "confirmed": True,
    }
    pushes = [c for c in calls if "push" in c]
    assert len(pushes) == 1
    argv = pushes[0]
    assert "--force-with-lease=refs/heads/main:" + base in argv
    assert "--no-follow-tags" in argv and "--no-recurse-submodules" in argv
    assert not {"--all", "--tags", "--mirror", "--force", "--recurse-submodules"} & set(argv)
    assert argv[-1] == receipt["head"] + ":refs/heads/main"
    assert str(remote) in argv
    assert d.resolve(remote, "refs/heads/main") == receipt["head"]
    assert d.resolve(repo, "HEAD") == base
    assert d.resolve(repo, "refs/heads/" + receipt["branch"]) == receipt["head"]
    assert d.git(remote, "for-each-ref", "--format=%(refname)") == "refs/heads/main"
    calls.clear()
    assert pd.send(repo, receipt, CFG) == result
    assert not any("push" in c for c in calls)


def test_send_refuses_local_head_parent_tree_or_branch_mismatch(repo, remote, tmp_path):
    base = d.resolve(repo, "HEAD")
    receipt = _release(repo, base, tmp_path)
    for bad in (
        dict(receipt, head=base),
        dict(receipt, head="0" * 40),
        dict(receipt, tree=d.git(repo, "rev-parse", base + "^{tree}")),
        dict(receipt, branch="no-such-branch"),
    ):
        with pytest.raises(ValueError):
            pd.send(repo, bad, CFG)
    head2 = d.git(repo, "commit-tree", receipt["tree"], "-p", receipt["head"], "-m", "extra")
    d.git(repo, "update-ref", "refs/heads/" + receipt["branch"], head2)
    with pytest.raises(ValueError):
        pd.send(repo, dict(receipt, head=head2), CFG)
    merge = d.git(repo, "commit-tree", receipt["tree"], "-p", base, "-p", receipt["head"], "-m", "merge")
    d.git(repo, "update-ref", "refs/heads/" + receipt["branch"], merge)
    with pytest.raises(ValueError):
        pd.send(repo, dict(receipt, head=merge), CFG)
    assert d.resolve(remote, "refs/heads/main") == base


@pytest.mark.parametrize(
    "receipt",
    [
        None,
        {},
        {"head": "0" * 40},
        {"head": "A" * 40, "tree": "0" * 40, "base": "0" * 40, "branch": "b"},
        {"head": "0" * 40, "tree": "0" * 40, "base": "0" * 40, "branch": "refs/heads/x"},
        {"head": "0" * 40, "tree": "0" * 40, "base": "0" * 40, "branch": "HEAD"},
        {"head": "0" * 40, "tree": "0" * 40, "base": "0" * 40, "branch": "@{-1}"},
    ],
)
def test_send_rejects_malformed_receipts(repo, remote, receipt):
    with pytest.raises(ValueError):
        pd.send(repo, receipt, CFG)


def test_send_never_publishes_on_advanced_or_deleted_target(repo, remote, tmp_path):
    base = d.resolve(repo, "HEAD")
    receipt = _release(repo, base, tmp_path)
    other = d.git(repo, "commit-tree", receipt["tree"], "-p", base, "-m", "other")
    d.git(repo, "push", "-q", str(remote), other + ":refs/heads/main")
    with pytest.raises(ValueError):
        pd.send(repo, receipt, CFG)
    assert d.resolve(remote, "refs/heads/main") == other
    d.git(repo, "push", "-q", str(remote), ":refs/heads/main")
    with pytest.raises(ValueError):
        pd.send(repo, receipt, CFG)
    assert not _ref_exists(remote, "refs/heads/main")


def test_send_requires_single_push_destination(repo, remote, tmp_path):
    base = d.resolve(repo, "HEAD")
    receipt = _release(repo, base, tmp_path)
    d.git(repo, "remote", "set-url", "--push", "--add", "origin", str(tmp_path / "other.git"))
    with pytest.raises(ValueError):
        pd.send(repo, receipt, CFG)
    assert d.resolve(remote, "refs/heads/main") == base


def test_resume_still_requires_local_release_match(repo, remote, tmp_path):
    base = d.resolve(repo, "HEAD")
    receipt = _release(repo, base, tmp_path)
    pd.send(repo, receipt, CFG)
    with pytest.raises(ValueError):
        pd.send(repo, dict(receipt, tree=d.git(repo, "rev-parse", base + "^{tree}")), CFG)
    d.git(repo, "update-ref", "refs/heads/" + receipt["branch"], base)
    with pytest.raises(ValueError):
        pd.send(repo, receipt, CFG)


def test_deletion_race_rejected_without_retry_or_recreate(repo, remote, tmp_path, monkeypatch):
    base = d.resolve(repo, "HEAD")
    receipt = _release(repo, base, tmp_path)
    real_head = pd._remote_head
    real_run = pd.subprocess.run
    pushes = []

    def spy(args, *a, **k):
        if any(isinstance(a, str) and a.startswith("--force-with-lease") for a in args):
            pushes.append(args)
        return real_run(args, *a, **k)

    def racing(repo_, url, ref):
        sha = real_head(repo_, url, ref)
        if sha == base:
            d.git(repo, "push", "-q", url, ":" + ref)
        return sha

    monkeypatch.setattr(pd, "_remote_head", racing)
    monkeypatch.setattr(pd.subprocess, "run", spy)
    with pytest.raises(ValueError):
        pd.send(repo, receipt, CFG)
    assert len(pushes) == 1
    assert not _ref_exists(remote, "refs/heads/main")


@pytest.mark.parametrize("error", [OSError("git missing"), subprocess.TimeoutExpired("git", 120)])
def test_remote_query_errors_fail_closed_without_disclosure(repo, remote, tmp_path, monkeypatch, error):
    base = d.resolve(repo, "HEAD")
    receipt = _release(repo, base, tmp_path)
    real = pd.subprocess.run

    def flaky(args, *a, **k):
        if "ls-remote" in args:
            raise error
        return real(args, *a, **k)

    monkeypatch.setattr(pd.subprocess, "run", flaky)
    with pytest.raises(ValueError) as exc:
        pd.send(repo, receipt, CFG)
    assert str(remote) not in str(exc.value)
    assert d.resolve(remote, "refs/heads/main") == base


def test_push_failure_fails_closed_without_disclosure(repo, remote, tmp_path, monkeypatch):
    base = d.resolve(repo, "HEAD")
    receipt = _release(repo, base, tmp_path)
    broken = tmp_path / "missing.git"
    d.git(repo, "remote", "set-url", "--push", "origin", str(broken))
    heads = iter([base, receipt["head"]])
    monkeypatch.setattr(pd, "_remote_head", lambda *a: next(heads))
    with pytest.raises(ValueError) as exc:
        pd.send(repo, receipt, CFG)
    assert str(broken) not in str(exc.value)
    assert d.resolve(remote, "refs/heads/main") == base


def test_unconfirmed_push_fails_closed(repo, remote, tmp_path, monkeypatch):
    base = d.resolve(repo, "HEAD")
    receipt = _release(repo, base, tmp_path)
    heads = iter([base, "0" * 40])
    monkeypatch.setattr(pd, "_remote_head", lambda *a: next(heads))
    with pytest.raises(ValueError):
        pd.send(repo, receipt, CFG)


@pytest.mark.parametrize(
    "out", ["garbage\n", "0" * 40 + "\trefs/heads/other\n", "x\trefs/heads/main\ny\trefs/heads/main\n"]
)
def test_ambiguous_remote_query_fails_closed(repo, remote, tmp_path, monkeypatch, out):
    base = d.resolve(repo, "HEAD")
    receipt = _release(repo, base, tmp_path)
    real = pd._run

    def fake(args, what):
        if "ls-remote" in args:
            return out
        return real(args, what)

    monkeypatch.setattr(pd, "_run", fake)
    with pytest.raises(ValueError):
        pd.send(repo, receipt, CFG)
    assert d.resolve(remote, "refs/heads/main") == base


def test_push_and_query_use_push_destination(repo, tmp_path):
    base = d.resolve(repo, "HEAD")
    fetch, push = tmp_path / "fetch.git", tmp_path / "push.git"
    for bare in (fetch, push):
        d.git(repo, "init", "-q", "--bare", str(bare))
        d.git(repo, "push", "-q", str(bare), base + ":refs/heads/main")
    d.git(repo, "remote", "add", "origin", str(fetch))
    d.git(repo, "remote", "set-url", "--push", "origin", str(push))
    receipt = _release(repo, base, tmp_path)
    other = d.git(repo, "commit-tree", receipt["tree"], "-p", base, "-m", "other")
    d.git(repo, "push", "-q", str(fetch), other + ":refs/heads/main")
    pd.preflight(repo, base, CFG)
    assert pd.send(repo, receipt, CFG)["head"] == receipt["head"]
    assert d.resolve(push, "refs/heads/main") == receipt["head"]
    assert d.resolve(fetch, "refs/heads/main") == other
    d.git(repo, "push", "-q", str(push), ":refs/heads/main")
    d.git(repo, "push", "-q", str(push), other + ":refs/heads/main")
    with pytest.raises(ValueError):
        pd.preflight(repo, base, CFG)
