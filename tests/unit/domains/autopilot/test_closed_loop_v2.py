"""Unit tests for the closed-loop v2 autopilot changes (SPEC-V2-001..012)."""

from __future__ import annotations

from dataclasses import fields, replace

import pytest

from app.domains.autopilot import guardrails
from app.domains.autopilot.decision_engine import evaluate_performance, select_factors
from app.domains.autopilot.policies import DEFAULT_REQUIRED_DATASETS, Policies
from app.domains.autopilot.state import Stage, stage_dependencies


def _base_policies(**overrides) -> Policies:
    values = {f.name: None for f in fields(Policies)}
    values.update(
        enabled=True,
        kill_switch=False,
        approval_required=False,
        ic_threshold=0.03,
        ir_threshold=0.1,
        corr_threshold=0.7,
        turnover_cap=0.5,
        top_n_factor=10,
        max_position_pct=0.1,
        max_drawdown_stop_pct=15.0,
        sharpe_floor=0.0,
        sharpe_floor_days=3,
        min_overlap_days=60,
        universe="csi300",
        user_id=0,
        paper_account_id=0,
        init_backtest_years=3,
        data_gate_deadline_hour=9,
        stage_max_attempts=3,
        required_datasets=DEFAULT_REQUIRED_DATASETS,
        data_gate_max_lag_days=0,
        stale_pending_hours=48,
        promotion_min_sharpe=0.3,
        promotion_max_drawdown_pct=15.0,
        promotion_min_annual_return=0.0,
        max_daily_loss_pct=5.0,
        min_observation_days=5,
        feedback_max_age_days=30,
    )
    return replace(Policies(**values), **overrides)


def _metrics(**overrides):
    base = {
        "sharpe_ratio": 1.2,
        "max_drawdown": 0.12,
        "annual_return": 0.18,
        "ic_mean": 0.05,
    }
    base.update(overrides)
    return base


# ── SPEC-V2-006: stage decoupling ─────────────────────────────────────────


def test_trading_stages_do_not_depend_on_research():
    for stage in (
        Stage.PREMARKET_CHECK,
        Stage.SETTLEMENT,
        Stage.ANALYSIS,
        Stage.STRATEGY_ADJUST,
    ):
        deps = stage_dependencies(stage)
        assert Stage.FACTOR_MINING not in deps
        assert Stage.STRATEGY_DEPLOY not in deps


def test_research_chain_keeps_explicit_dependencies():
    assert stage_dependencies(Stage.FACTOR_MINING) == (Stage.QLIB_INGEST,)
    assert stage_dependencies(Stage.FACTOR_BACKTEST) == (Stage.FACTOR_MINING,)
    assert stage_dependencies(Stage.FACTOR_SELECTION) == (Stage.FACTOR_BACKTEST,)
    assert stage_dependencies(Stage.STRATEGY_DEPLOY) == (Stage.FACTOR_SELECTION,)


# ── SPEC-V2-002: promotion gate ────────────────────────────────────────────


def _plan(**overrides):
    base = {
        "factors": [{"name": "F1", "expression": "close", "weight": 0.5}],
        "backtest_metrics": _metrics(),
        "backtest_expression": "expr",
        "deployment_expression": "expr",
        "min_overlap_days": 365,
    }
    base.update(overrides)
    return base


def test_promotion_gate_rejects_negative_sharpe():
    review = guardrails.pre_deploy_review(_plan(backtest_metrics=_metrics(sharpe_ratio=-0.82)), _base_policies())
    assert review["ok"] is False
    assert "sharpe" in review["reason"]
    checks = {c["check"]: c for c in review["risk_summary"]["checks"]}
    assert checks["sharpe"]["passed"] is False


def test_promotion_gate_rejects_excess_drawdown():
    review = guardrails.pre_deploy_review(_plan(backtest_metrics=_metrics(max_drawdown=0.29)), _base_policies())
    assert review["ok"] is False
    assert "max_drawdown" in review["reason"]


def test_promotion_gate_rejects_missing_metrics():
    review = guardrails.pre_deploy_review(_plan(backtest_metrics={}), _base_policies())
    assert review["ok"] is False
    assert "no backtest metrics" in review["reason"]


def test_promotion_gate_rejects_expression_mismatch():
    review = guardrails.pre_deploy_review(
        _plan(backtest_expression="expr_a", deployment_expression="expr_b"), _base_policies()
    )
    assert review["ok"] is False
    assert "expression" in review["reason"]


def test_promotion_gate_accepts_good_backtest_and_snapshots_thresholds():
    review = guardrails.pre_deploy_review(_plan(), _base_policies())
    assert review["ok"] is True
    assert review["risk_summary"]["thresholds"]["promotion_min_sharpe"] == 0.3


def test_as_pct_normalises_decimal_and_percent():
    assert guardrails.as_pct(0.29) == pytest.approx(29.0)
    assert guardrails.as_pct(29.0) == pytest.approx(29.0)
    assert guardrails.as_pct(None) is None


# ── SPEC-V2-003/004: live evaluation & circuit breaker ────────────────────


def test_evaluate_holds_when_no_deployment():
    result = evaluate_performance({"status": "no_active_deployment"}, _base_policies())
    assert result["action"] == "hold"
    assert result["feedback"] == []


def test_evaluate_holds_during_min_observation_window():
    analytics = {"status": "ok", "days_observed": 2, "max_drawdown_pct": 30.0}
    result = evaluate_performance(analytics, _base_policies())
    assert result["action"] == "hold"
    assert "observation window" in result["reason"]


def test_evaluate_stops_on_deployment_drawdown_and_emits_feedback():
    analytics = {
        "status": "ok",
        "deployment_id": 7,
        "days_observed": 6,
        "max_drawdown_pct": 16.0,
        "sharpe_ratio": -0.5,
        "daily_return_pct": -0.4,
        "factor_attribution": [
            {"name": "LOW0", "contribution": 0.01, "ic_live": 0.04, "ic_backtest": 0.05},
            {"name": "KLOW", "contribution": -0.02, "ic_live": -0.01, "ic_backtest": 0.03},
        ],
    }
    result = evaluate_performance(analytics, _base_policies())
    assert result["action"] == "stop"
    names = [f["factor"] for f in result["feedback"]]
    assert "KLOW" in names
    assert result["thresholds"]["max_drawdown_stop_pct"] == 15.0


def test_circuit_breaker_uses_daily_return_not_cumulative_total():
    policies = _base_policies()
    # -25% cumulative total return with a flat day must NOT trip the daily breaker
    assert guardrails.intraday_circuit_breaker(
        {"max_drawdown_pct": 3.0, "total_return_pct": -25.0, "daily_return_pct": -0.2}, policies
    )["stop"] is False
    # -6% single day loss must trip it
    assert guardrails.intraday_circuit_breaker(
        {"max_drawdown_pct": 3.0, "daily_return_pct": -6.0}, policies
    )["stop"] is True


# ── SPEC-V2-007: live feedback flows back into factor selection ───────────


def _candidates():
    return [
        {"factor_name": "LOW0", "ic_mean": 0.053, "rank_ir": 0.278, "expression": "low/close", "turnover": 0.29},
        {"factor_name": "MIN5", "ic_mean": 0.041, "rank_ir": 0.209, "expression": "ts_min(low, 5)/close", "turnover": 0.16},
    ]


def test_select_factors_excludes_flagged_factors():
    result = select_factors(_candidates(), _base_policies(), excluded_factors={"LOW0": "eliminate: live sharpe below floor"})
    names = [f["name"] for f in result["factors"]]
    assert names == ["MIN5"]
    assert any(r["name"] == "LOW0" and "live feedback" in r["reason"] for r in result["rejected"])


def test_select_factors_without_feedback_keeps_both():
    result = select_factors(_candidates(), _base_policies())
    assert len(result["factors"]) == 2


def test_required_dataset_pairs_parses_config():
    policies = _base_policies(required_datasets="tushare:stock_daily, index_daily,  ")
    assert policies.required_dataset_pairs() == [
        ("tushare", "stock_daily"),
        ("tushare", "index_daily"),
    ]
