"""The autofix pre-pass reports honest status and refuses any edit outside its guarded scope."""

import subprocess
import sys
from pathlib import Path

import autofix as af
import delivery as d
import pytest


def tool(code):
    return [sys.executable, "-c", code]


def rewrite(name, text):
    return tool(f"from pathlib import Path; Path({name!r}).write_text({text!r})")


def write_and_git(*args):
    return tool(
        "import subprocess\nfrom pathlib import Path\nPath('cost').write_text('10\\n')\n"
        f"subprocess.run({list(args)!r}, check=True)"
    )


WRITE = rewrite("cost", "10\n")
WRITE_ALL = tool(
    "import sys\nfrom pathlib import Path\nfor name in sys.argv[1:]:\n    Path(name).write_text('10\\n')"
)
CHECK = tool(
    "from pathlib import Path; raise SystemExit(0 if Path('cost').read_text() == '10\\n' else 1)"
)
OK = tool("pass")
# Generate source data for negative tests in the disposable checkout.
IMPORT = "import os  # " + "noqa"


@pytest.fixture
def base(repo):
    (repo / "other").write_text("30\n")
    (repo / "mod.py").write_text(f"{IMPORT}\nVALUE = 20\n")
    (repo / "blob.bin").write_bytes(b"\x00\xff\xfe20")
    (repo / "link").symlink_to("cost")
    d.git(repo, "add", "other", "mod.py", "blob.bin", "link")
    d.git(repo, "commit", "-qm", "more files")
    return d.resolve(repo, "HEAD")


@pytest.fixture
def prepare(repo, base, tmp_path):
    def call(fix, check=CHECK, paths=("cost",), name="out", timeout=30):
        folder = tmp_path / name
        return af.prepare(str(repo), base, list(paths), {"fix": fix, "check": check}, folder, timeout)

    return call


BAD_CONFIG = [
    None,
    {},
    {"fix": WRITE},
    {"fix": WRITE, "check": CHECK, "extra": 1},
    {"fix": " ".join(WRITE), "check": CHECK},
    {"fix": [], "check": CHECK},
    {"fix": WRITE, "check": []},
    {"fix": [""], "check": CHECK},
    {"fix": WRITE, "check": [sys.executable, " "]},
    {"fix": WRITE, "check": [sys.executable, 3]},
    {"fix": [*WRITE, "{paths}", "{paths}"], "check": CHECK},
    {"fix": WRITE, "check": [*CHECK, "{paths}"]},
]


@pytest.mark.parametrize("config", BAD_CONFIG)
def test_validate_rejects_anything_but_two_trusted_argv_arrays(config):
    with pytest.raises(ValueError):
        af.validate(config)


def test_ready_expands_paths_and_exports_a_patch_that_applies(prepare, repo, base, tmp_path):
    result = prepare([*WRITE_ALL, "{paths}"], paths=["other", "cost"])
    folder = tmp_path / "out"
    assert result["status"] == "ready" and result["changed"] == ["cost", "other"]
    assert result["patch"] == str(folder / "autofix.patch")
    assert result["sha256"] == d.sha(result["patch"])
    assert (folder / "fix.log").is_file() and (folder / "check.log").is_file()
    with d.checkout(str(repo), base) as root:
        d.git(root, "apply", "--index", "--whitespace=error-all", result["patch"])
        assert (root / "cost").read_text() == (root / "other").read_text() == "10\n"


def test_unchanged_when_the_fixer_edits_nothing(prepare, tmp_path):
    result = prepare(OK, check=OK)
    assert result == {"status": "unchanged", "patch": None, "sha256": None, "changed": []}
    assert not (tmp_path / "out" / "autofix.patch").exists()


def test_residual_keeps_a_failing_check_observable(prepare):
    failing = tool("raise SystemExit(1)")
    result = prepare(WRITE, check=failing)
    assert result["status"] == "residual" and result["changed"] == ["cost"]
    assert result["sha256"] == d.sha(result["patch"])
    empty = prepare(OK, check=failing, name="empty")
    assert empty["status"] == "residual" and empty["patch"] is None and empty["changed"] == []


@pytest.mark.parametrize("code", [2, 3, 127])
def test_checker_error_is_not_a_residual_result(prepare, code):
    with pytest.raises(ValueError, match="Check command failed"):
        prepare(WRITE, check=tool(f"raise SystemExit({code})"))


def test_fixer_must_exit_zero(prepare, repo):
    with pytest.raises(ValueError, match="Fix command failed"):
        prepare(tool("raise SystemExit(3)"))
    assert (repo / "cost").read_text() == "20\n"


def test_fixer_timeout_propagates(prepare):
    with pytest.raises(subprocess.TimeoutExpired):
        prepare(tool("import time; time.sleep(5)"), timeout=0.2)


OUT_OF_SCOPE = [
    "from pathlib import Path; Path('other').write_text('x')",
    "from pathlib import Path; Path('new').write_text('x')",
    "from pathlib import Path; Path('cost').unlink()",
    "import os; os.chmod('cost', 0o755)",
    "from pathlib import Path; p = Path('cost'); p.unlink(); p.symlink_to('other')",
]


@pytest.mark.parametrize("code", OUT_OF_SCOPE)
def test_scope_mode_and_type_changes_are_rejected(prepare, repo, code):
    with pytest.raises(ValueError):
        prepare(tool(code))
    assert d.git(repo, "status", "--porcelain") == ""


@pytest.mark.parametrize("args", [("add", "cost"), ("commit", "-aqm", "tamper")])
def test_head_and_index_tampering_are_rejected(prepare, args):
    with pytest.raises(ValueError, match="HEAD or the index"):
        prepare(write_and_git("git", *args))


def test_check_may_not_mutate_the_tree_or_index(prepare):
    with pytest.raises(ValueError, match="Check changed"):
        prepare(WRITE, check=rewrite("cost", "9\n"))
    with pytest.raises(ValueError, match="Check changed"):
        prepare(WRITE, check=write_and_git("git", "add", "cost"), name="staged")


@pytest.mark.parametrize(
    "text",
    [
        f"{IMPORT}\n{IMPORT}\n",
        "import os\nVALUE = 20  # " + "type: ignore\n",
        "import os\nVALUE = 20  # " + "noqa\n",
        "import os\nVALUE = 20\nimport pytest\n" + "pytest." + "skip('later')\n",
    ],
)
def test_newly_added_suppressions_are_rejected(prepare, text):
    with pytest.raises(ValueError, match="suppression"):
        prepare(rewrite("mod.py", text), check=OK, paths=["mod.py"])


def test_moved_existing_suppression_is_not_a_new_one(prepare):
    result = prepare(rewrite("mod.py", f"VALUE = 20\n{IMPORT}\n"), check=OK, paths=["mod.py"])
    assert result["status"] == "ready" and result["changed"] == ["mod.py"]


def test_binary_edits_export_a_patch_that_applies_to_the_base(prepare, repo, base):
    fix = tool("from pathlib import Path; Path('blob.bin').write_bytes(b'\\x00\\xff\\xfe10')")
    result = prepare(fix, check=OK, paths=["blob.bin"])
    assert result["status"] == "ready" and b"GIT binary patch" in Path(result["patch"]).read_bytes()
    with d.checkout(str(repo), base) as root:
        d.git(root, "apply", "--index", "--whitespace=error-all", result["patch"])
        assert (root / "blob.bin").read_bytes() == b"\x00\xff\xfe10"


def test_verify_reruns_the_check_on_a_prepared_tree(prepare, repo, base):
    result = prepare(WRITE)
    config = {"fix": WRITE, "check": CHECK}
    with d.checkout(str(repo), base) as root:
        with pytest.raises(ValueError, match="Check failed"):
            af.verify(root, config, 30)
        d.git(root, "apply", "--index", result["patch"])
        af.verify(root, config, 30)


BAD_PATHS = [
    [],
    "cost",
    [None],
    ["missing"],
    ["../cost"],
    ["/etc/passwd"],
    ["."],
    ["cost/"],
    ["*.py"],
    ["cost", "cost"],
    [".git/config"],
    ["link"],
]


@pytest.mark.parametrize("paths", BAD_PATHS)
def test_paths_must_be_exact_tracked_regular_files(repo, base, tmp_path, paths):
    with pytest.raises(ValueError):
        af.prepare(str(repo), base, paths, {"fix": WRITE, "check": CHECK}, tmp_path / "out", 30)


def test_base_timeout_and_folder_must_be_pinned_positive_and_private(repo, base, tmp_path):
    args = {
        "repo": str(repo),
        "base": base,
        "paths": ["cost"],
        "config": {"fix": WRITE, "check": CHECK},
        "folder": tmp_path / "out",
        "timeout": 30,
    }
    for override in [{"base": "HEAD"}, {"timeout": 0}, {"folder": repo / "out"}]:
        with pytest.raises(ValueError):
            af.prepare(**dict(args, **override))


def test_caller_tree_is_never_modified(prepare, repo, base):
    result = prepare(WRITE)
    assert result["status"] == "ready"
    assert d.resolve(repo, "HEAD") == base and (repo / "cost").read_text() == "20\n"
    assert d.git(repo, "status", "--porcelain") == ""
    assert not (repo / "autofix.patch").exists()


def test_seed_preserves_wrapped_import_and_blocks_new_suppressions(prepare, repo, base, tmp_path):
    suffix = "# " + "noqa: E402"
    original = f"from pkg import first, second  {suffix}\n"
    wrapped = f"from pkg import (  {suffix}\n    first,\n    second,\n)\n"
    assert af._rules(original.encode()) == af._rules(wrapped.encode())
    for change in (wrapped.replace("second", "third"), wrapped.replace(": E402", "")):
        assert af._rules(change.encode()) - af._rules(original.encode())
    tool_patch = prepare(WRITE)
    with d.checkout(str(repo), base) as root:
        with pytest.raises(ValueError, match="changed"):
            af.apply_seed(root, dict(tool_patch, sha256="bad"), ["cost"])
        tree = af.apply_seed(root, tool_patch, ["cost"])
        assert not af.ap.scan_added_diff_for_anti_cheat(str(root), tree)
        (root / "cost").write_text(f"10  {suffix}\n")
        assert af.ap.scan_added_diff_for_anti_cheat(str(root), tree)
