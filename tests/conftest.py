import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
import delivery as d


@pytest.fixture
def repo(tmp_path, monkeypatch):
    for key in ("GIT_AUTHOR", "GIT_COMMITTER"):
        monkeypatch.setenv(key + "_NAME", "Pool Test")
        monkeypatch.setenv(key + "_EMAIL", "test@example.org")
    root = tmp_path / "repo"
    root.mkdir()
    d.git(root, "init", "-q")
    (root / "cost").write_text("20\n")
    d.git(root, "add", "cost")
    d.git(root, "commit", "-qm", "base")
    return root
