"""run_pool must reject terminal reports whose counters contradict the task rows."""

import subprocess
from pathlib import Path

import pytest

import delivery as d


def receipt(results, **overrides):
    ok = sum(r.get("ok") is True for r in results)
    report = dict(
        status="done",
        aborted_reason=None,
        total=len(results),
        done=len(results),
        ok=ok,
        fail=len(results) - ok,
        skipped=sum(r.get("skipped") is True for r in results),
        in_flight_count=0,
        pending=0,
        results=results,
    )
    report.update(overrides)
    return report


def run(tmp_path, monkeypatch, report, rc, tasks=None):
    def fake_run(args, **kwargs):
        d.save(Path(args[args.index("--report") + 1]), report)
        return subprocess.CompletedProcess(args, rc)

    monkeypatch.setattr(d.subprocess, "run", fake_run)
    if tasks is None:
        tasks = [dict(id=r["id"]) for r in report["results"]]
    return d.run_pool(tmp_path / "pool", tasks, {"model_pool": "kimi/m"})


def test_mixed_success_skip_and_failure_accepted(tmp_path, monkeypatch):
    results = [
        dict(id="a", ok=True, out="a.json"),
        dict(id="b", ok=True, skipped=True, out="b.json"),
        dict(id="c", ok=False, error_kind="TIMEOUT"),
    ]
    rows = run(tmp_path, monkeypatch, receipt(results), rc=1)
    assert rows == {r["id"]: r for r in results}


def test_rows_without_skipped_key_accepted(tmp_path, monkeypatch):
    results = [dict(id="a", ok=True), dict(id="b", ok=False, error_kind="TIMEOUT")]
    rows = run(tmp_path, monkeypatch, receipt(results), rc=1)
    assert set(rows) == {"a", "b"}


def test_all_skipped_run_accepted(tmp_path, monkeypatch):
    results = [dict(id="a", ok=True, skipped=True), dict(id="b", ok=True, skipped=True)]
    rows = run(tmp_path, monkeypatch, receipt(results), rc=0)
    assert len(rows) == 2


INCONSISTENT = [
    pytest.param(
        [dict(id="a", ok=True), dict(id="b", ok=False, error_kind="TIMEOUT")],
        dict(ok=2, fail=0),
        0,
        id="totals-hide-failure",
    ),
    pytest.param(
        [dict(id="a", ok=True, skipped=True), dict(id="b", ok=True)],
        dict(ok=1),
        0,
        id="ok-excludes-skips",
    ),
    pytest.param(
        [dict(id="a", ok=True)],
        dict(ok=0, fail=1),
        1,
        id="totals-invent-failure",
    ),
    pytest.param(
        [dict(id="a", ok=True, skipped=True), dict(id="b", ok=True)],
        dict(skipped=0),
        0,
        id="skips-undercounted",
    ),
    pytest.param(
        [dict(id="a", ok=True), dict(id="b", ok=True)],
        dict(skipped=1),
        0,
        id="skips-overcounted",
    ),
    pytest.param([dict(id="a", ok=True)], dict(ok=1.0), 0, id="float-counter"),
    pytest.param([dict(id="a", ok=True)], dict(ok=True), 0, id="bool-counter"),
    pytest.param(
        [dict(id="a", ok=True), dict(id="b", ok=False, error_kind="TIMEOUT")],
        dict(ok="1", fail="1"),
        1,
        id="string-counters",
    ),
    pytest.param([dict(id="a", ok=1)], dict(ok=1, fail=0), 0, id="int-row-ok"),
    pytest.param(
        [dict(id="a", ok=True, skipped=1)], dict(skipped=1), 0, id="int-row-skipped"
    ),
    pytest.param(
        [dict(id="a", ok=True, skipped="yes")], dict(skipped=1), 0, id="string-row-skipped"
    ),
    pytest.param(
        [dict(id="a", ok=False, skipped=True, error_kind="TIMEOUT")],
        {},
        1,
        id="skip-on-failure",
    ),
    pytest.param([dict(id="a")], dict(ok=1, fail=0), 0, id="missing-row-ok"),
]


@pytest.mark.parametrize("results,overrides,rc", INCONSISTENT)
def test_inconsistent_receipt_rejected(tmp_path, monkeypatch, results, overrides, rc):
    with pytest.raises(RuntimeError, match="Incomplete pool"):
        run(tmp_path, monkeypatch, receipt(results, **overrides), rc=rc)


def test_rc_mismatch_rejected(tmp_path, monkeypatch):
    results = [dict(id="a", ok=False, error_kind="TIMEOUT")]
    with pytest.raises(RuntimeError, match="Incomplete pool"):
        run(tmp_path, monkeypatch, receipt(results), rc=0)


def test_row_id_mismatch_rejected(tmp_path, monkeypatch):
    results = [dict(id="a", ok=True)]
    with pytest.raises(RuntimeError, match="Incomplete pool"):
        run(tmp_path, monkeypatch, receipt(results), rc=0, tasks=[dict(id="b")])


def test_duplicate_task_ids_rejected(tmp_path, monkeypatch):
    results = [dict(id="a", ok=True), dict(id="a", ok=True)]
    with pytest.raises(RuntimeError, match="Incomplete pool"):
        run(tmp_path, monkeypatch, receipt(results), rc=0)


@pytest.mark.parametrize("field", ["done", "total", "ok", "fail", "skipped", "pending", "in_flight_count"])
@pytest.mark.parametrize("invalid", ["boolean", "missing"])
def test_invalid_integer_counter_rejected(tmp_path, monkeypatch, field, invalid):
    report = receipt([dict(id="a", ok=True)])
    if invalid == "boolean":
        report[field] = bool(report[field])
    else:
        del report[field]
    with pytest.raises(RuntimeError, match="Incomplete pool"):
        run(tmp_path, monkeypatch, report, rc=0)
