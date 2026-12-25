import json
import sys
from pathlib import Path

import acceptance as ac
import delivery as d
import pytest

CAT = [
    sys.executable,
    "-c",
    "import pathlib,sys;sys.stdout.write(pathlib.Path('report.json').read_text())",
]


def payload(tests, diagnostics=()):
    return {"tests": tests, "diagnostics": list(diagnostics)}


def commit_base(repo, tests, diagnostics=()):
    (repo / "report.json").write_text(json.dumps(payload(tests, diagnostics)))
    d.git(repo, "add", "report.json")
    d.git(repo, "commit", "-qm", "base report")
    return d.resolve(repo, "HEAD")


def make_candidate(repo, base, tmp_path, report=None):
    cand = tmp_path / "candidate"
    d.git(tmp_path, "clone", "--quiet", str(repo), str(cand))
    d.git(cand, "checkout", "--quiet", "--detach", base)
    if report is not None:
        (cand / "report.json").write_text(report if isinstance(report, str) else json.dumps(report))
        d.git(cand, "add", "report.json")
    return cand


def retry_argv(state, tests, first):
    fail = "time.sleep(10)" if first == "timeout" else "sys.exit(75)"
    code = (
        "import pathlib, sys, time\n"
        f"p = pathlib.Path({str(state)!r})\n"
        "n = int(p.read_text()) if p.exists() else 0\n"
        "p.write_text(str(n + 1))\n"
        "if n == 0:\n"
        f"    {fail}\n"
        f"sys.stdout.write({json.dumps(payload(tests))!r})\n"
    )
    return [sys.executable, "-c", code]


def mutating_argv(mutation):
    code = (
        "import json, pathlib, subprocess, sys\n"
        f"{mutation}\n"
        "sys.stdout.write(json.dumps({'tests': {'t1': 'passed'}, 'diagnostics': []}))\n"
    )
    return [sys.executable, "-c", code]


def test_validate_normalizes_defaults():
    checks = [{"name": "gate", "argv": ["measure", "--json"]}]
    assert ac.validate(checks) == [
        {"name": "gate", "argv": ["measure", "--json"], "mode": "strict", "retries": 0}
    ]
    rows = ac.validate([{"name": "g", "argv": ["m"], "mode": "no_regression", "retries": 2}])
    assert rows[0]["mode"] == "no_regression" and rows[0]["retries"] == 2


@pytest.mark.parametrize(
    "checks",
    [
        None,
        {},
        [],
        [None],
        [{}],
        [{"argv": ["m"]}],
        [{"name": "gate"}],
        [{"name": "gate", "argv": []}],
        [{"name": "gate", "argv": "m"}],
        [{"name": "gate", "argv": ["m", 1]}],
        [{"name": "gate", "argv": [""]}],
        [{"name": "../x", "argv": ["m"]}],
        [{"name": "a b", "argv": ["m"]}],
        [{"name": "", "argv": ["m"]}],
        [{"name": "gate", "argv": ["m"], "mode": "loose"}],
        [{"name": "gate", "argv": ["m"], "retries": 3}],
        [{"name": "gate", "argv": ["m"], "retries": -1}],
        [{"name": "gate", "argv": ["m"], "retries": True}],
        [{"name": "gate", "argv": ["m"], "retries": "1"}],
        [{"name": "gate", "argv": ["m"]}, {"name": "gate", "argv": ["m"]}],
    ],
)
def test_validate_rejects_malformed(checks):
    with pytest.raises(ValueError):
        ac.validate(checks)


def test_compare_rejects_bad_inputs_before_running(repo, tmp_path):
    base = commit_base(repo, {"t1": "passed"})
    cand = make_candidate(repo, base, tmp_path)
    folder = tmp_path / "evidence"
    good = [{"name": "gate", "argv": CAT}]
    with pytest.raises(ValueError):
        ac.compare(str(repo), base, cand, [{"name": "bad name", "argv": CAT}], folder, 30)
    with pytest.raises(ValueError):
        ac.compare("relative/repo", base, cand, good, folder, 30)
    with pytest.raises(ValueError):
        ac.compare(str(repo), base, cand, good, folder, 0)
    assert not folder.exists()


def test_strict_pass_and_evidence(repo, tmp_path):
    base = commit_base(repo, {"t1": "passed", "t2": "passed"})
    cand = make_candidate(repo, base, tmp_path)
    folder = tmp_path / "evidence"
    result = ac.compare(str(repo), base, cand, [{"name": "gate", "argv": CAT}], folder, 30)
    assert result == {
        "gate": {"ok": True, "mode": "strict", "passed": 2, "failed": 0, "skipped": 0, "diagnostics": 0}
    }
    assert json.loads(json.dumps(result)) == result
    assert d.load(folder / "report.json") == result
    assert folder.stat().st_mode & 0o777 == 0o700
    attempt = d.load(folder / "gate" / "candidate" / "attempt_0.json")
    assert attempt["rc"] == 0 and json.loads(attempt["stdout"]) == payload(
        {"t1": "passed", "t2": "passed"}
    )
    assert not (folder / "gate" / "baseline").exists()
    assert d.load(folder / "gate" / "delta.json") == {
        "failed": [],
        "skipped": [],
        "diagnostics": [],
        "no_tests": False,
    }


@pytest.mark.parametrize(
    "tests,diags,identities",
    [
        ({"t1": "skipped"}, [], {"skipped": ["t1"]}),
        ({"t1": "failed"}, [], {"failed": ["t1"]}),
        ({"t1": "passed"}, ["dup", "dup"], {"diagnostics": ["dup", "dup"]}),
        ({}, [], {"no_tests": True}),
    ],
)
def test_strict_rejects_and_records_identities(repo, tmp_path, tests, diags, identities):
    base = commit_base(repo, {"t1": "passed"})
    cand = make_candidate(repo, base, tmp_path, payload(tests, diags))
    folder = tmp_path / "evidence"
    with pytest.raises(ValueError, match="gate"):
        ac.compare(str(repo), base, cand, [{"name": "gate", "argv": CAT}], folder, 30)
    delta = d.load(folder / "gate" / "delta.json")
    for key, value in identities.items():
        assert delta[key] == value


def test_no_regression_tolerates_preexisting_and_improvement(repo, tmp_path):
    base = commit_base(repo, {"keep": "passed", "old_fail": "failed", "old_skip": "skipped"}, ["known"])
    cand = make_candidate(
        repo,
        base,
        tmp_path,
        payload(
            {"keep": "passed", "old_fail": "passed", "old_skip": "skipped", "added": "passed"}, ["known"]
        ),
    )
    folder = tmp_path / "evidence"
    checks = [{"name": "gate", "argv": CAT, "mode": "no_regression"}]
    row = ac.compare(str(repo), base, cand, checks, folder, 30)["gate"]
    assert row["ok"] and row["passed"] == 3 and row["skipped"] == 1 and row["failed"] == 0
    assert row["baseline"] == {"passed": 1, "failed": 1, "skipped": 1, "diagnostics": 1}
    assert row["delta"] == {
        "lost": 0,
        "regressed": 0,
        "worsened": 0,
        "new_failed": 0,
        "new_skipped": 0,
        "extra_diagnostics": 0,
    }
    assert (folder / "gate" / "baseline" / "attempt_0.json").is_file()


@pytest.mark.parametrize(
    "baseline_tests,candidate_tests,identities",
    [
        ({"a": "failed", "b": "passed"}, {"a": "passed"}, {"lost": ["b"]}),
        ({"a": "passed", "b": "passed"}, {"a": "failed", "b": "passed"}, {"regressed": ["a"]}),
        ({"a": "failed", "b": "passed"}, {"a": "skipped", "b": "passed"}, {"worsened": ["a"]}),
        (
            {"a": "failed", "b": "passed"},
            {"a": "failed", "b": "passed", "c": "skipped"},
            {"new_skipped": ["c"]},
        ),
        (
            {"a": "failed", "b": "passed"},
            {"a": "failed", "b": "passed", "c": "failed"},
            {"new_failed": ["c"]},
        ),
    ],
)
def test_no_regression_rejects_regressions(repo, tmp_path, baseline_tests, candidate_tests, identities):
    base = commit_base(repo, baseline_tests)
    cand = make_candidate(repo, base, tmp_path, payload(candidate_tests))
    folder = tmp_path / "evidence"
    checks = [{"name": "gate", "argv": CAT, "mode": "no_regression"}]
    with pytest.raises(ValueError, match="gate"):
        ac.compare(str(repo), base, cand, checks, folder, 30)
    delta = d.load(folder / "gate" / "delta.json")
    for key, value in identities.items():
        assert delta[key] == value


def test_equal_count_substitution_rejected(repo, tmp_path):
    base = commit_base(repo, {"a": "failed", "b": "passed"}, ["x"])
    cand = make_candidate(repo, base, tmp_path, payload({"a": "passed", "c": "failed"}, ["y"]))
    folder = tmp_path / "evidence"
    checks = [{"name": "gate", "argv": CAT, "mode": "no_regression"}]
    with pytest.raises(ValueError, match="gate"):
        ac.compare(str(repo), base, cand, checks, folder, 30)
    delta = d.load(folder / "gate" / "delta.json")
    assert delta["lost"] == ["b"] and delta["new_failed"] == ["c"]
    assert delta["extra_diagnostics"] == ["y"]


def test_diagnostic_only_comparison_with_empty_tests(repo, tmp_path):
    base = commit_base(repo, {}, ["x", "x"])
    cand = make_candidate(repo, base, tmp_path, payload({}, ["x"]))
    folder = tmp_path / "evidence"
    checks = [{"name": "gate", "argv": CAT, "mode": "no_regression"}]
    row = ac.compare(str(repo), base, cand, checks, folder, 30)["gate"]
    assert row["ok"] and row["passed"] == 0 and row["diagnostics"] == 1
    assert row["baseline"]["diagnostics"] == 2


def test_extra_diagnostic_occurrence_rejected(repo, tmp_path):
    base = commit_base(repo, {}, ["x", "x"])
    cand = make_candidate(repo, base, tmp_path, payload({}, ["x", "x", "x"]))
    folder = tmp_path / "evidence"
    checks = [{"name": "gate", "argv": CAT, "mode": "no_regression"}]
    with pytest.raises(ValueError, match="gate"):
        ac.compare(str(repo), base, cand, checks, folder, 30)
    assert d.load(folder / "gate" / "delta.json")["extra_diagnostics"] == ["x"]


@pytest.mark.parametrize(
    "raw",
    [
        "",
        "not json",
        "[]",
        "null",
        "{}",
        '{"tests": {}}',
        '{"tests": {}, "diagnostics": [], "extra": 1}',
        '{"tests": [], "diagnostics": []}',
        '{"tests": {"t1": "ok"}, "diagnostics": []}',
        '{"tests": {"t1": null}, "diagnostics": []}',
        '{"tests": {"  ": "passed"}, "diagnostics": []}',
        '{"tests": {}, "diagnostics": "x"}',
        '{"tests": {}, "diagnostics": [""]}',
        '{"tests": {}, "diagnostics": ["  "]}',
        '{"tests": {}, "diagnostics": [5]}',
        '{"tests": {}, "tests": {}, "diagnostics": []}',
        '{"tests": {"a": "passed", "a": "failed"}, "diagnostics": []}',
        '{"tests": {}, "diagnostics": []} trailing',
    ],
)
def test_malformed_output_rejected_without_retry(repo, tmp_path, raw):
    base = commit_base(repo, {"t1": "passed"})
    cand = make_candidate(repo, base, tmp_path, raw)
    folder = tmp_path / "evidence"
    checks = [{"name": "gate", "argv": CAT, "retries": 2}]
    with pytest.raises(ValueError) as exc:
        ac.compare(str(repo), base, cand, checks, folder, 30)
    assert str(exc.value) == "gate: malformed measurement output"
    assert (folder / "gate" / "candidate" / "attempt_0.json").is_file()
    assert not (folder / "gate" / "candidate" / "attempt_1.json").exists()


@pytest.mark.parametrize("first", ["rc75", "timeout"])
def test_retry_recovers_from_transient_failure(repo, tmp_path, first):
    base = commit_base(repo, {"t1": "passed"})
    cand = make_candidate(repo, base, tmp_path)
    state = tmp_path / "state"
    folder = tmp_path / "evidence"
    checks = [{"name": "gate", "argv": retry_argv(state, {"t1": "passed"}, first), "retries": 1}]
    result = ac.compare(str(repo), base, cand, checks, folder, 0.5 if first == "timeout" else 30)
    assert result["gate"]["ok"]
    a0 = d.load(folder / "gate" / "candidate" / "attempt_0.json")
    a1 = d.load(folder / "gate" / "candidate" / "attempt_1.json")
    assert a0["rc"] == (None if first == "timeout" else 75)
    assert a1["rc"] == 0
    assert state.read_text() == "2"


@pytest.mark.parametrize(
    "code,retries,timeout,reason,attempts",
    [
        ("import sys; sys.exit(75)", 1, 30, "exit code 75", 2),
        ("import time; time.sleep(10)", 1, 0.5, "timed out", 2),
        ("import sys; sys.exit(1)", 2, 30, "exit code 1", 1),
    ],
)
def test_failure_exhausts_or_skips_retry(repo, tmp_path, code, retries, timeout, reason, attempts):
    base = commit_base(repo, {"t1": "passed"})
    cand = make_candidate(repo, base, tmp_path)
    folder = tmp_path / "evidence"
    checks = [{"name": "gate", "argv": [sys.executable, "-c", code], "retries": retries}]
    with pytest.raises(ValueError, match=f"gate: measurement {reason}"):
        ac.compare(str(repo), base, cand, checks, folder, timeout)
    assert len(list((folder / "gate" / "candidate").glob("attempt_*.json"))) == attempts


@pytest.mark.parametrize(
    "mutation",
    [
        "pathlib.Path('cost').write_text('999')",
        "pathlib.Path('cost').write_text('999')\nsubprocess.run(['git', 'add', 'cost'], check=True)",
        "subprocess.run(['git', 'commit', '--allow-empty', '-qm', 'mutate'], check=True)",
    ],
)
def test_measurement_must_not_change_candidate(repo, tmp_path, mutation):
    base = commit_base(repo, {"t1": "passed"})
    cand = make_candidate(repo, base, tmp_path)
    folder = tmp_path / "evidence"
    checks = [{"name": "gate", "argv": mutating_argv(mutation), "retries": 2}]
    with pytest.raises(ValueError, match="gate: measurement changed the checked-out tree"):
        ac.compare(str(repo), base, cand, checks, folder, 30)
    assert (folder / "gate" / "candidate" / "attempt_0.json").is_file()
    assert not (folder / "gate" / "candidate" / "attempt_1.json").exists()
    assert (repo / "cost").read_text() == "20\n"


def test_baseline_mutation_is_guarded(repo, tmp_path):
    base = commit_base(repo, {"t1": "passed"})
    cand = make_candidate(repo, base, tmp_path)
    folder = tmp_path / "evidence"
    mutation = "pathlib.Path('cost').write_text('999')"
    checks = [{"name": "gate", "argv": mutating_argv(mutation), "mode": "no_regression"}]
    with pytest.raises(ValueError, match="gate: measurement changed the checked-out tree"):
        ac.compare(str(repo), base, cand, checks, folder, 30)
    assert (folder / "gate" / "baseline" / "attempt_0.json").is_file()


def test_baseline_is_fresh_and_independent_per_call(repo, tmp_path):
    base = commit_base(repo, {"t1": "passed"})
    cand = make_candidate(repo, base, tmp_path)
    log = tmp_path / "runs.log"
    code = (
        "import os, pathlib, sys\n"
        f"with pathlib.Path({str(log)!r}).open('a') as f:\n"
        "    f.write(os.getcwd() + '\\n')\n"
        "sys.stdout.write(pathlib.Path('report.json').read_text())\n"
    )
    checks = [{"name": "gate", "argv": [sys.executable, "-c", code], "mode": "no_regression"}]
    first = ac.compare(str(repo), base, cand, checks, tmp_path / "e1", 30)
    second = ac.compare(str(repo), base, cand, checks, tmp_path / "e2", 30)
    assert first == second and first["gate"]["ok"]
    runs = log.read_text().splitlines()
    assert len(runs) == 4
    assert runs[0] != runs[2] and runs[0] != str(cand.resolve())
    assert Path(runs[1]).resolve() == cand.resolve()
    assert Path(runs[3]).resolve() == cand.resolve()


def test_multiple_checks_keyed_by_name(repo, tmp_path):
    base = commit_base(repo, {"t1": "passed"})
    cand = make_candidate(repo, base, tmp_path)
    checks = [{"name": "unit", "argv": CAT}, {"name": "regress", "argv": CAT, "mode": "no_regression"}]
    result = ac.compare(str(repo), base, cand, checks, tmp_path / "evidence", 30)
    assert set(result) == {"unit", "regress"}
    assert result["unit"]["ok"] and result["regress"]["ok"]
    assert "baseline" not in result["unit"] and "baseline" in result["regress"]
