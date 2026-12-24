import json
import shlex
import subprocess

import pytest

import evolution as ev


def measure_payload(root, payload, **spec):
    text = payload if isinstance(payload, str) else json.dumps(payload)
    spec.setdefault("benchmark_repeats", 1)
    spec["benchmark_cmd"] = "printf '%s\\n' " + shlex.quote(text)
    return ev.measure(root, spec)


def test_valid_output_with_metadata_and_repeats(tmp_path):
    details = {"sha256": "abc", "runs": 3}
    payload = {"metric": 10, "unit": "ms", "anchors": {"p50": 4, "p99": 9}, "details": details}
    assert measure_payload(tmp_path, payload, benchmark_repeats=3) == dict(
        metric=10, samples=[10.0, 10.0, 10.0], unit="ms", anchors={"p50": 4, "p99": 9}, details=details
    )
    assert measure_payload(tmp_path, {"metric": 3}) == dict(
        metric=3, samples=[3.0], unit=None, anchors={}, details={}
    )


def test_regex_and_numeric_string_metric(tmp_path):
    assert measure_payload(tmp_path, {"metric": "12.5"})["metric"] == 12.5
    assert measure_payload(tmp_path, "latency 7.5 ms", metric_regex=r"latency ([0-9.]+)")["metric"] == 7.5
    assert measure_payload(tmp_path, "7.5", metric_regex=r"[0-9.]+")["metric"] == 7.5


def test_median_over_varying_samples(monkeypatch, tmp_path):
    texts = iter(json.dumps({"metric": m, "anchors": {"a": m * 10}}) for m in (1, 3, 2))
    monkeypatch.setattr(ev.subprocess, "check_output", lambda *a, **k: next(texts))
    result = ev.measure(tmp_path, dict(benchmark_cmd="bench", benchmark_repeats=3))
    assert result["metric"] == 2 and result["samples"] == [1, 3, 2]
    assert result["anchors"] == {"a": 20}


@pytest.mark.parametrize(
    "second",
    [
        {"metric": 2, "anchors": {"b": 1}},
        {"metric": 2, "unit": "s"},
        {"metric": 2, "details": {"sha256": "other"}},
    ],
)
def test_inconsistent_samples_rejected(monkeypatch, tmp_path, second):
    first = {"metric": 1, "anchors": {"a": 1}, "unit": "ms", "details": {"sha256": "abc"}}
    texts = iter([json.dumps(first), json.dumps(dict(first, **second))])
    monkeypatch.setattr(ev.subprocess, "check_output", lambda *a, **k: next(texts))
    with pytest.raises(ValueError, match="Inconsistent"):
        ev.measure(tmp_path, dict(benchmark_cmd="bench", benchmark_repeats=2))


@pytest.mark.parametrize("payload", ["", "   ", "not json", "[1]", '{"x": 1}'])
def test_missing_or_malformed_output_rejected(tmp_path, payload):
    with pytest.raises(ValueError):
        measure_payload(tmp_path, payload)
    with pytest.raises(ValueError, match="Missing benchmark metric"):
        measure_payload(tmp_path, "no numbers", metric_regex=r"([0-9]+)")


@pytest.mark.parametrize("payload", [{"metric": True}, {"metric": False}, {"metric": 1, "anchors": {"a": True}}])
def test_boolean_values_rejected(tmp_path, payload):
    with pytest.raises(ValueError):
        measure_payload(tmp_path, payload)


@pytest.mark.parametrize(
    "metric",
    [None, [1], {"x": 1}, "abc", 10**400, float("nan"), float("inf"), "1e999"],
    ids=["null", "list", "dict", "text", "huge-int", "nan", "inf", "huge-str"],
)
def test_malformed_metric_rejected(tmp_path, metric):
    with pytest.raises(ValueError):
        measure_payload(tmp_path, {"metric": metric})


@pytest.mark.parametrize(
    "anchors",
    [None, [1], "x", 5, {"a": None}, {"a": "1.5"}, {"a": [1]}, {"a": {"b": 2}}, {"a": float("nan")}, {"a": 10**400}],
    ids=["null", "list", "text", "int", "null-value", "str-value", "list-value", "dict-value", "nan", "huge-int"],
)
def test_malformed_anchors_rejected(tmp_path, anchors):
    with pytest.raises(ValueError):
        measure_payload(tmp_path, {"metric": 1, "anchors": anchors})


@pytest.mark.parametrize("details", [None, [1], "x", 5])
def test_malformed_details_rejected(tmp_path, details):
    with pytest.raises(ValueError):
        measure_payload(tmp_path, {"metric": 1, "details": details})


def test_malformed_candidate_fails_alone(tmp_path):
    # Mirrors the per-candidate except clause in tournament/repair_finalists.
    outcomes = []
    for payload in ({"metric": None}, {"metric": 5, "anchors": {"a": 2}}):
        try:
            outcomes.append(measure_payload(tmp_path, payload))
        except (ValueError, OSError, subprocess.SubprocessError) as exc:
            outcomes.append(str(exc))
    assert isinstance(outcomes[0], str)
    assert outcomes[1]["metric"] == 5 and outcomes[1]["anchors"] == {"a": 2}


def test_score_comparison_semantics(repo, tmp_path):
    cfg = dict(
        correctness_cmd="test -f cost",
        benchmark_cmd="""printf '{"metric":%s,"anchors":{"a":%s}}\\n' "$(cat cost)" "$(cat cost)" """,
    )
    baseline = ev.score(repo, cfg)
    assert baseline["metric"] == 20 and baseline["anchors"] == {"a": 20}
    cand = tmp_path / "cand"
    cand.mkdir()
    (cand / "cost").write_text("10\n")
    result = ev.score(cand, cfg, baseline)
    assert result["gain_pct"] == 50 and result["pareto_ok"]
    (cand / "cost").write_text("19.5\n")
    with pytest.raises(ValueError, match="Gain too small"):
        ev.score(cand, cfg, baseline)
    (cand / "cost").write_text("30\n")
    with pytest.raises(ValueError, match="Regression"):
        ev.score(cand, cfg, baseline)
