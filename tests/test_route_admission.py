import re

import delivery as d
import pytest
import scheduler as sched

SINGLE = "kimi/example/model"
DELIVERY_ROUTE = re.compile(r"(?:kimi|qoder)/[^,\s]+")
MALFORMED = [
    SINGLE + ",kimi/second/model",
    SINGLE + ", kimi/second/model",
    "",
    "   ",
    "kimi/",
    "kimi",
    "/model",
    "kimi/exa mple/model",
    SINGLE + "\n",
    "openai/gpt-4.1",
    None,
]


@pytest.fixture
def reserved(tmp_path, monkeypatch):
    monkeypatch.setenv("AGENT_POOL_STATE", str(tmp_path / "state"))
    monkeypatch.setenv("AGENT_POOL_QUOTA_LEDGER", str(tmp_path / "quota.json"))
    monkeypatch.setattr(sched.quota_ledger, "LEDGER_PATH", tmp_path / "quota.json")
    sched.quota_ledger.calibrate("example", used_pct=10)
    return tmp_path / "state/admissions/reserved.json"


def policy(*routes):
    return dict(budget=dict(routes=list(routes), cost_pct=dict(edit=1, repair=1, review=1)))


def held(path):
    return d.load(path) if path.exists() else {}


def test_single_model_route_reserves_one_explicit_backend_model(reserved):
    grant = sched.capacity(policy(dict(model=SINGLE)), "edit", 6, reserve=True)
    assert grant["model_pool"] == SINGLE
    assert grant["provider"] == "example"
    assert grant["batch"] >= 1
    assert held(reserved)["example"]["points"] == grant["planned_pct"]


def test_comma_separated_pool_never_reserves(reserved):
    with pytest.raises(ValueError):
        sched.capacity(policy(dict(model=SINGLE + ",kimi/second/model")), "edit", 6, reserve=True)
    assert held(reserved) == {}


@pytest.mark.parametrize("model", MALFORMED)
def test_malformed_route_rejected_before_an_earlier_route_reserves(reserved, model):
    with pytest.raises(ValueError):
        sched.capacity(policy(dict(model=SINGLE), dict(model=model)), "edit", 6, reserve=True)
    assert held(reserved) == {}


def test_malformed_route_for_another_stage_is_still_rejected(reserved):
    routes = policy(dict(model=SINGLE), dict(model=SINGLE + ",kimi/second/model", stages=["review"]))
    with pytest.raises(ValueError):
        sched.capacity(routes, "edit", 6, reserve=True)
    assert held(reserved) == {}


def test_provider_model_ids_and_explicit_ledger_keys_still_admit(reserved):
    routes = [
        (dict(model="kimi/anthropic/claude-sonnet-4"), "anthropic"),
        (dict(model="qoder/auto"), "qoder"),
        (dict(model="kimi/second/mock", provider="second"), "second"),
    ]
    for _route, provider in routes:
        sched.quota_ledger.calibrate(provider, used_pct=5)
    for route, provider in routes:
        grant = sched.capacity(policy(route), "review", 3, reserve=True)
        assert grant["provider"] == provider
        assert grant["model_pool"] == route["model"]
        assert DELIVERY_ROUTE.fullmatch(grant["model_pool"])


def test_ordered_failover_across_separate_routes(reserved):
    sched.quota_ledger.calibrate("second", used_pct=10)
    spec = policy(dict(model=SINGLE), dict(model="kimi/second/mock"))
    sched.quota_ledger.calibrate("example", used_pct=95)
    assert sched.capacity(spec, "edit", 4)["provider"] == "second"
    sched.quota_ledger.calibrate("example", used_pct=10)
    assert sched.capacity(spec, "edit", 4)["provider"] == "example"
