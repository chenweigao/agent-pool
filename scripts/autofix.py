"""Deterministic pre-pass: run a trusted fixer, guard the pinned tree, report residual check state."""

from __future__ import annotations

import ast
import contextlib
import hashlib
import re
import subprocess
from collections import Counter
from pathlib import Path

if __package__:
    from . import agent_pool as ap
    from . import delivery as d
else:
    import agent_pool as ap
    import delivery as d

PLACEHOLDER = "{paths}"
PINNED = re.compile(r"[0-9a-f]{40}")
GIT_TIMEOUT = 60


def validate(config):
    """Exactly two trusted argv arrays. Only fix may carry one literal {paths} element."""
    if not isinstance(config, dict) or set(config) != {"fix", "check"}:
        raise ValueError("Config needs exactly fix and check")
    for key, argv in config.items():
        if (
            not isinstance(argv, list)
            or not argv
            or not all(isinstance(a, str) and a.strip() for a in argv)
        ):
            raise ValueError(f"{key} must be a nonempty argv array of nonempty strings")
        if argv.count(PLACEHOLDER) > (1 if key == "fix" else 0):
            raise ValueError(f"Only fix accepts a single {PLACEHOLDER} element")


def _paths(repo, base, paths):
    """Exact repository-relative regular files present in the pinned base tree."""
    if (
        not isinstance(paths, list)
        or not paths
        or any(not isinstance(p, str) for p in paths)
        or len(set(paths)) != len(paths)
    ):
        raise ValueError("Expected a nonempty list of distinct file paths")
    modes = {}
    for entry in d.git(repo, "ls-tree", "-r", "-z", base).split("\0"):
        if entry:
            meta, name = entry.split("\t", 1)
            modes[name] = meta.split()[0]
    for path in paths:
        if (
            not path
            or path != Path(path).as_posix()
            or Path(path).is_absolute()
            or set(Path(path).parts) & {"..", ".git"}
            or re.search(r"[*?\[\]\\]", path)
            or modes.get(path) not in ("100644", "100755")
        ):
            raise ValueError(f"Use exact tracked regular file paths: {path!r}")
    return sorted(paths)


def _run(argv, root, timeout, log=None):
    """Trusted argv without a shell. Output stays in the private folder."""
    with log.open("w") if log else contextlib.nullcontext(subprocess.DEVNULL) as out:
        proc = subprocess.run(
            argv, cwd=root, stdout=out, stderr=subprocess.STDOUT, timeout=timeout, check=False
        )
    return proc.returncode


def _state(root):
    return d.resolve(root, "HEAD"), d.git(root, "write-tree")


def _diff(root):
    return subprocess.check_output(["git", "-C", root, "diff", "--binary"], timeout=GIT_TIMEOUT)


def _rules(data):
    counts = Counter()
    lines = data.decode("utf-8", "replace").splitlines()
    imports = None
    for n, line in enumerate(lines, 1):
        for name, rx in ap._ANTI_CHEAT_PATTERNS:
            match = rx.search(line)
            if not match:
                continue
            identity = line.strip()
            if name == "noqa_or_type_ignore" and identity.startswith("from "):
                # Wrapping a long import may move the original comment to its first line.
                if imports is None:
                    imports = {}
                    with contextlib.suppress(SyntaxError, ValueError):
                        imports = {
                            i.lineno: ast.dump(i)
                            for i in ast.walk(ast.parse(data))
                            if isinstance(i, ast.ImportFrom)
                        }
                if n in imports and ";" not in line:
                    identity = (imports[n], line[match.start() :].strip())
            counts[name, identity] += 1
    return counts


def _guard(root, base, paths):
    """Only content edits to assigned files survive; a suppressed line may move but not change or multiply."""
    if d.git(root, "diff", "--summary"):
        raise ValueError("Fix changed file mode, type or existence")
    changed = []
    for status, path in ap.git_changed_files(str(root)):
        target = root / path
        if (
            status != "M"
            or path not in paths
            or target.is_symlink()
            or not target.resolve().is_relative_to(root)
        ):
            raise ValueError(f"Fix touched an unexpected path: {path}")
        old = subprocess.check_output(["git", "-C", root, "show", f"{base}:{path}"], timeout=GIT_TIMEOUT)
        if _rules(target.read_bytes()) - _rules(old):
            raise ValueError(f"Fix added a test skip or lint suppression in {path}")
        changed.append(path)
    return sorted(changed)


def apply_seed(root, seed, paths):
    """Revalidate pre-pass bytes and pin the comparison tree for subsequent worker edits."""
    data = Path(seed["patch"]).read_bytes()
    if hashlib.sha256(data).hexdigest() != seed["sha256"]:
        raise ValueError("Seed patch changed")
    subprocess.run(
        ["git", "apply", "--whitespace=error-all", "-"], input=data, cwd=root, check=True, timeout=60
    )
    _guard(root, "HEAD", paths)
    d.git(root, "add", "-u")
    tree = d.git(root, "write-tree")
    d.git(root, "read-tree", "HEAD")
    return tree


def _applies(repo, base, data, changed, timeout):
    """The exported patch must rebuild exactly those files on the untouched base."""
    with d.checkout(repo, base) as root:
        subprocess.run(
            ["git", "-C", root, "apply", "--index", "--whitespace=error-all", "-"],
            input=data,
            check=True,
            timeout=timeout,
        )
        files = d.git(root, "diff", "--cached", "--name-only", "--no-renames").splitlines()
        if sorted(files) != changed:
            raise ValueError("Patch does not reproduce the fixed files")


def prepare(repo, base, paths, config, folder, timeout):
    """Run the fixer in a fresh checkout, then report what the trusted check still rejects."""
    validate(config)
    if not isinstance(repo, str) or not isinstance(base, str) or not PINNED.fullmatch(base):
        raise ValueError("Repository path and pinned base commit required")
    if d.resolve(repo, base) != base:
        raise ValueError("Base is not a pinned commit")
    paths = _paths(repo, base, paths)
    if not isinstance(timeout, (int, float)) or isinstance(timeout, bool) or timeout <= 0:
        raise ValueError("Positive timeout required")
    folder = Path(folder)
    if folder.is_symlink() or folder.resolve().is_relative_to(Path(repo).resolve()):
        raise ValueError("Use a private folder outside the repository")
    folder = folder.resolve()
    folder.mkdir(parents=True, exist_ok=True)
    folder.chmod(0o700)
    argv = [a for item in config["fix"] for a in (paths if item == PLACEHOLDER else [item])]
    with d.checkout(repo, base) as root:
        pinned = _state(root)
        if _run(argv, root, timeout, folder / "fix.log"):
            raise ValueError("Fix command failed")
        if _state(root) != pinned:
            raise ValueError("Fix changed HEAD or the index")
        changed = _guard(root, base, paths)
        data = _diff(root)
        patch = folder / "autofix.patch" if data else None
        digest = None
        if patch:
            patch.write_bytes(data)
            _applies(repo, base, data, changed, timeout)
            digest = d.sha(patch)
        before = _state(root), data
        code = _run(config["check"], root, timeout, folder / "check.log")
        if code not in (0, 1):
            raise ValueError(f"Check command failed with exit {code}")
        if (_state(root), _diff(root)) != before:
            raise ValueError("Check changed the tracked tree or the index")
        status = "residual" if code else "ready" if data else "unchanged"
    return {
        "status": status,
        "patch": str(patch) if patch else None,
        "sha256": digest,
        "changed": changed,
    }


def verify(root, config, timeout):
    """Re-run the trusted check in an existing checkout. Any nonzero exit is a failure."""
    validate(config)
    code = _run(config["check"], root, timeout)
    if code:
        raise ValueError(f"Check failed with exit {code}")
