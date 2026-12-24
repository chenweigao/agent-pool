"""Post-merge regression evidence accepted by pipeline.reconcile stays observable and truthful."""

import delivery as d
import pipeline as p
import pytest

HEAD = "b" * 40
URL = "https://example.org/requests/7"


def seed(root, **receipt):
    """Write a synthetic run state holding one published receipt, without any repository."""
    mr = dict(head=HEAD, url=URL, status="open")
    mr.update(receipt)
    d.save(
        root / "state.json",
        dict(
            status="done",
            plan=dict(policy={}, repos={}, tasks={}),
            results={},
            active=None,
            gates={},
            baselines={},
            delivery={"service": mr},
            wave=1,
        ),
    )


def evidence(**item):
    mr = dict(head=HEAD, url=URL, status="merged")
    mr.update(item)
    return dict(mrs={"service": mr})


def stored(root):
    return d.load(root / "state.json")["delivery"]["service"]


def assert_rejected(root, observed):
    before = (root / "state.json").read_bytes()
    with pytest.raises(ValueError):
        p.reconcile(root, observed)
    assert (root / "state.json").read_bytes() == before
    assert not (root / "report.json").exists()


@pytest.fixture
def run(tmp_path, monkeypatch):
    monkeypatch.setenv("AGENT_POOL_STATE", str(tmp_path / "shared"))
    root = tmp_path / "run"
    root.mkdir()
    seed(root)
    return root


def test_merged_boolean_observation_is_recorded(run):
    report = p.reconcile(run, evidence(status="open"))
    assert report["merged"] == 0 and report["regression_observed"] == 0
    assert report["regression_pct"] is None and report["merge_pct"] == 0
    report = p.reconcile(run, evidence(regressed=False))
    assert report["merged"] == 1 and report["regression_observed"] == 1
    assert report["regression_pct"] == 0 and stored(run)["regressed"] is False
    assert p.reconcile(run, evidence(regressed=True))["regression_pct"] == 100


def test_repeated_merged_updates_preserve_a_legitimate_observation(run):
    assert p.reconcile(run, evidence(regressed=True))["regression_pct"] == 100
    report = p.reconcile(run, evidence())
    assert report["regression_observed"] == 1 and report["regression_pct"] == 100
    assert stored(run)["regressed"] is True


@pytest.mark.parametrize("status", ["open", "closed"])
def test_premature_regression_evidence_is_rejected(run, status):
    assert_rejected(run, evidence(status=status, regressed=False))


@pytest.mark.parametrize("value", ["false", "no", 0, 1, None, [], {}])
def test_non_boolean_regression_evidence_is_rejected(run, value):
    assert_rejected(run, evidence(regressed=value))


def test_regression_evidence_must_match_the_published_head(run):
    assert_rejected(run, dict(mrs={"service": dict(head="stale", url=URL, status="merged", regressed=False)}))


def test_merge_without_observation_drops_a_saved_premature_value(run):
    seed(run, regressed=True)
    report = p.reconcile(run, evidence())
    assert report["regression_observed"] == 0 and report["regression_pct"] is None
    assert "regressed" not in stored(run)


@pytest.mark.parametrize("status", ["open", "closed"])
def test_non_merged_update_drops_a_saved_observation(run, status):
    seed(run, status="merged", regressed=True)
    report = p.reconcile(run, evidence(status=status))
    assert report["merged"] == 0 and report["regression_observed"] == 0
    assert "regressed" not in stored(run)
    report = p.reconcile(run, evidence())
    assert report["merged"] == 1 and report["regression_observed"] == 0
    assert report["regression_pct"] is None


def test_one_invalid_receipt_keeps_the_whole_batch_unwritten(run):
    state = d.load(run / "state.json")
    state["delivery"]["peer"] = dict(head=HEAD, url=URL, status="open")
    d.save(run / "state.json", state)
    assert_rejected(
        run,
        dict(
            mrs={
                "service": dict(head=HEAD, url=URL, status="merged", regressed=False),
                "peer": dict(head=HEAD, url=URL, status="open", regressed=False),
            },
            quota_points=5,
        ),
    )
