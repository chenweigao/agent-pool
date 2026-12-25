"""Direct fast-forward push of a reviewed local release to one explicit remote branch."""

from __future__ import annotations

import re
import subprocess

if __package__:
    from .delivery import git, resolve
else:
    from delivery import git, resolve

_SHA = re.compile(r"[0-9a-f]{40}|[0-9a-f]{64}")
_REMOTE = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]*")


def _run(args, what):
    try:
        proc = subprocess.run(args, capture_output=True, text=True, timeout=120, check=False)
    except (OSError, subprocess.TimeoutExpired):
        raise ValueError(what + " unavailable") from None
    if proc.returncode:
        raise ValueError(what + " failed") from None
    return proc.stdout


def _local(repo, *args):
    try:
        return git(repo, "--no-replace-objects", *args)
    except (subprocess.SubprocessError, OSError):
        raise ValueError("Local release check failed") from None


def _sha(value):
    if not isinstance(value, str) or not _SHA.fullmatch(value):
        raise ValueError("Expected a full commit or tree id")


def _branch(name):
    if (
        not isinstance(name, str)
        or not name
        or name in ("@", "HEAD")
        or "@{" in name
        or name.startswith(("-", "refs/"))
    ):
        raise ValueError("Expected an exact branch name")
    try:
        proc = subprocess.run(
            ["git", "check-ref-format", "--branch", name], capture_output=True, timeout=120, check=False
        )
    except (OSError, subprocess.TimeoutExpired):
        raise ValueError("Branch name check unavailable") from None
    if proc.returncode:
        raise ValueError("Expected an exact branch name")


def validate(config):
    if not isinstance(config, dict) or set(config) != {"remote", "target"}:
        raise ValueError("Config must hold exactly remote and target")
    if not isinstance(config["remote"], str) or not _REMOTE.fullmatch(config["remote"]):
        raise ValueError("Expected a plain remote name")
    _branch(config["target"])


def _push_url(repo, remote):
    out = _run(["git", "-C", repo, "remote", "get-url", "--all", "--push", remote], "Push destination")
    lines = out.splitlines()
    if len(lines) != 1 or not lines[0]:
        raise ValueError("Remote must have exactly one push destination")
    if re.match(r"^https?://[^/]*@", lines[0], re.IGNORECASE):
        raise ValueError("Use a Git credential helper for HTTP remotes")
    return lines[0]


def _remote_head(repo, url, ref):
    out = _run(["git", "-C", repo, "ls-remote", "--end-of-options", url, ref], "Remote target query")
    lines = out.splitlines()
    if not lines:
        return None
    if len(lines) != 1:
        raise ValueError("Remote target query returned ambiguous refs")
    sha, _, name = lines[0].partition("\t")
    if name != ref or not _SHA.fullmatch(sha):
        raise ValueError("Remote target query returned an unexpected ref")
    return sha


def preflight(repo, base, config):
    validate(config)
    _sha(base)
    url = _push_url(repo, config["remote"])
    if _remote_head(repo, url, "refs/heads/" + config["target"]) != base:
        raise ValueError("Remote target is missing or does not match the pinned base")


def send(repo, receipt, config):
    validate(config)
    if not isinstance(receipt, dict) or not receipt:
        raise ValueError("Expected a delivery receipt")
    head, tree, base, branch = (receipt.get(k) for k in ("head", "tree", "base", "branch"))
    for value in (head, tree, base):
        _sha(value)
    _branch(branch)
    ref = "refs/heads/" + config["target"]
    try:
        local = resolve(repo, "refs/heads/" + branch)
    except (subprocess.SubprocessError, OSError):
        raise ValueError("Local task branch is missing") from None
    if local != head:
        raise ValueError("Local task branch does not match the receipt head")
    if _local(repo, "rev-list", "--parents", "-n", "1", head).split() != [head, base]:
        raise ValueError("Release parent is not exactly the pinned base")
    if _local(repo, "rev-parse", "--verify", "--end-of-options", head + "^{tree}") != tree:
        raise ValueError("Release tree does not match the receipt")
    url = _push_url(repo, config["remote"])
    seen = _remote_head(repo, url, ref)
    if seen != head:
        if seen != base:
            raise ValueError("Remote target is missing or does not match the pinned base")
        _run(
            [
                "git",
                "-C",
                repo,
                "push",
                "--no-follow-tags",
                "--no-recurse-submodules",
                "--force-with-lease=" + ref + ":" + base,
                "--end-of-options",
                url,
                head + ":" + ref,
            ],
            "Push",
        )
        if _remote_head(repo, url, ref) != head:
            raise ValueError("Pushed head was not confirmed at the remote target")
    return {"remote": config["remote"], "ref": ref, "head": head, "confirmed": True}
