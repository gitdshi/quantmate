"""Unit tests for the P2 / closed-loop v3 autopilot components (SPEC-V3-001..005)."""

from __future__ import annotations

from datetime import date, timedelta

import pytest

from app.domains.autopilot import allocation, experiment_ledger, factor_pool, validation
from app.domains.autopilot.policies import Policies


def _policies(**overrides) -> Policies:
    base = {
        "enabled": True,
        "kill_switch": False,
        "approval_required": False,
        "ic_threshold": 0.03,
        "ir_threshold": 0.1,
        "corr_threshold": 0.7,
        "turnover_cap": 0.5,
        "top_n_factor": 10,
        "max_position_pct": 0.1,
        "max_daily_replacements": 1,
        "max_drawdown_stop_pct": 15.0,
        "sharpe_floor": 0.0,
        "sharpe_floor_days": 3,
        "min_overlap_days": 60,
        "universe": "csi300",
        "user_id": 1,
        "paper_account_id": 11,
        "init_backtest_years": 3,
        "data_gate_deadline_hour": 9,
        "stage_max_attempts": 3,
        "required_datasets": "tushare:stock_daily",
        "data_gate_max_lag_days": 0,
        "stale_pending_hours": 48,
        "promotion_min_sharpe": 0.3,
        "promotion_max_drawdown_pct": 15.0,
        "promotion_min_annual_return": 0.0,
        "max_daily_loss_pct": 5.0,
        "min_observation_days": 5,
        "feedback_max_age_days": 30,
        "factor_pool_enabled": True,
        "promotion_require_oos": True,
        "oos_folds": 3,
        "promotion_min_oos_ic": 0.02,
        "promotion_min_oos_consistency": 0.6,
        "shadow_enabled": True,
        "shadow_min_days": 5,
        "rdagent_weekly_enabled": False,
        "rdagent_weekday": 0,
        "rdagent_max_iterations": 3,
    }
    base.update(overrides)
    return Policies(**base)


# ── Factor pool lifecycle (SPEC-V3-001) ───────────────────────────────────


def test_lifecycle_happy_path_candidate_to_production():
    s = "candidate"
    s = factor_pool.next_status(s, "qualify")
    assert s == "probation"
    s = factor_pool.next_status(s, "deploy")
    assert s == "production"


def test_lifecycle_eliminate_retires_from_any_state():
    for state in factor_pool.LIFECYCLE:
        assert factor_pool.next_status(state, "eliminate") == "retired"
        assert factor_pool.next_status(state, "retire") == "retired"


def test_retired_factor_cannot_be_requalified():
    assert factor_pool.next_status("retired", "qualify") == "retired"
    assert factor_pool.next_status("retired", "deploy") == "retired"


def test_failed_screen_returns_probation_to_candidate():
    assert factor_pool.next_status("probation", "fail_screen") == "candidate"
    assert factor_pool.next_status("production", "fail_screen") == "production"


def test_reactivate_brings_retired_back_to_probation():
    assert factor_pool.next_status("retired", "reactivate") == "probation"


def test_unknown_event_keeps_status():
    assert factor_pool.next_status("probation", "whatever") == "probation"
    assert factor_pool.next_status("bogus", "qualify") == "probation"


def test_undeploy_downgrades_production_to_probation():
    assert factor_pool.next_status("production", "undeploy") == "probation"


# ── Walk-forward OOS (SPEC-V3-002) ────────────────────────────────────────


def test_walk_forward_splits_cover_window_without_overlap():
    splits = validation.walk_forward_splits(date(2024, 1, 1), date(2025, 12, 31), folds=3)
    assert len(splits) == 3
    for i, s in enumerate(splits):
        assert s["train_start"] == date(2024, 1, 1)
        assert s["train_end"] < s["test_start"]
        assert s["test_start"] <= s["test_end"]
        if i > 0:
            assert splits[i - 1]["test_end"] + timedelta(days=1) == s["test_start"]
    assert splits[-1]["test_end"] == date(2025, 12, 31)


def test_walk_forward_returns_empty_when_window_too_short():
    assert validation.walk_forward_splits(date(2025, 1, 1), date(2025, 2, 1), folds=3) == []
    assert validation.walk_forward_splits(date(2025, 1, 1), date(2025, 1, 1), folds=3) == []


def test_summarize_oos_ignores_none_folds():
    stats = validation.summarize_oos(
        [{"ic_mean": 0.05}, {"ic_mean": None}, {"ic_mean": 0.03}, {"ic_mean": 0.04}]
    )
    assert stats["evaluated_folds"] == 3
    assert stats["mean_ic"] == pytest.approx(0.04)
    assert stats["sign_consistency"] == 1.0


def test_oos_gate_passes_consistent_positive_folds():
    result = validation.oos_gate(
        [{"ic_mean": 0.05}, {"ic_mean": 0.03}, {"ic_mean": 0.04}], _policies()
    )
    assert result["ok"] is True


def test_oos_gate_rejects_low_ic():
    result = validation.oos_gate([{"ic_mean": 0.001}, {"ic_mean": -0.001}, {"ic_mean": 0.002}], _policies())
    assert result["ok"] is False
    assert "mean |ic|" in result["reason"]


def test_oos_gate_rejects_inconsistent_signs():
    result = validation.oos_gate(
        [{"ic_mean": 0.20}, {"ic_mean": -0.05}, {"ic_mean": -0.04}], _policies(promotion_min_oos_ic=0.02)
    )
    assert result["ok"] is False
    assert "consistency" in result["reason"]


def test_oos_gate_disabled_or_insufficient_is_unknown():
    disabled = validation.oos_gate([{"ic_mean": 0.0}], _policies(promotion_require_oos=False))
    assert disabled["ok"] is None
    empty = validation.oos_gate([], _policies())
    assert empty["ok"] is None
    assert "insufficient" in empty["reason"]


def test_rolling_oos_without_instruments_is_unknown():
    result = validation.rolling_oos_validation(
        [{"name": "A", "expression": "close", "weight": 1.0}],
        date(2024, 1, 1),
        date(2025, 1, 1),
        _policies(),
        instruments=None,
    )
    assert result["ok"] is None


def test_expression_hash_is_deterministic():
    a = validation.expression_hash("1.0 * (close)")
    b = validation.expression_hash(" 1.0 * (close) ")
    assert a == b and len(a) == 40


def test_advance_shadow_marks_passed_after_target_days(monkeypatch):
    row = {
        "id": 1,
        "expression_hash": "h" * 40,
        "expression": "close",
        "status": "shadow",
        "start_date": date(2025, 1, 1),
        "target_days": 3,
        "days_observed": 0,
        "instruments": '["000001.SZ"]',
    }
    executed = []
    committed = []

    class FakeResult:
        def fetchall(self):
            return [type("Row", (), {"_mapping": row})()]

        def fetchone(self):
            return None

    class FakeConn:
        def __enter__(self):
            return self

        def __exit__(self, *a):
            return False

        def execute(self, stmt, params=None):
            executed.append((str(stmt), params))
            return FakeResult()

        def commit(self):
            committed.append(1)

    monkeypatch.setattr(validation, "connection", lambda name: FakeConn())
    monkeypatch.setattr(
        validation, "expression_ic_window", lambda *a, **k: {"ic_mean": 0.05, "ic_ir": 0.5, "days": 5}
    )
    out = validation.advance_shadow_candidates(date(2025, 1, 10), _policies())
    assert len(out) == 1
    assert out[0]["status"] == "passed"
    assert committed


def test_advance_shadow_marks_failed_on_low_ic(monkeypatch):
    row = {
        "id": 2,
        "expression_hash": "g" * 40,
        "expression": "close",
        "status": "shadow",
        "start_date": date(2025, 1, 1),
        "target_days": 3,
        "instruments": '["000001.SZ"]',
    }

    class FakeResult:
        def fetchall(self):
            return [type("Row", (), {"_mapping": row})()]

    class FakeConn:
        def __enter__(self):
            return self

        def __exit__(self, *a):
            return False

        def execute(self, stmt, params=None):
            return FakeResult()

        def commit(self):
            pass

    monkeypatch.setattr(validation, "connection", lambda name: FakeConn())
    monkeypatch.setattr(
        validation, "expression_ic_window", lambda *a, **k: {"ic_mean": 0.001, "ic_ir": 0.1, "days": 5}
    )
    out = validation.advance_shadow_candidates(date(2025, 1, 10), _policies())
    assert out[0]["status"] == "failed"


def test_advance_shadow_stays_in_progress_before_target(monkeypatch):
    row = {
        "id": 3,
        "expression_hash": "k" * 40,
        "expression": "close",
        "status": "shadow",
        "start_date": date(2025, 1, 1),
        "target_days": 5,
        "instruments": '["000001.SZ"]',
    }

    class FakeResult:
        def fetchall(self):
            return [type("Row", (), {"_mapping": row})()]

    class FakeConn:
        def __enter__(self):
            return self

        def __exit__(self, *a):
            return False

        def execute(self, stmt, params=None):
            return FakeResult()

        def commit(self):
            pass

    monkeypatch.setattr(validation, "connection", lambda name: FakeConn())
    monkeypatch.setattr(
        validation, "expression_ic_window", lambda *a, **k: {"ic_mean": 0.05, "ic_ir": 0.5, "days": 2}
    )
    out = validation.advance_shadow_candidates(date(2025, 1, 10), _policies())
    assert out[0]["status"] == "shadow"


# ── Core/satellite allocation & regime (SPEC-V3-003) ─────────────────────


def _closes(start: float, step: float, n: int):
    return [start + step * i for i in range(n)]


def test_regime_risk_on_in_uptrend():
    res = allocation.classify_market_regime(_closes(3000, 5, 80))
    assert res["regime"] == "risk_on"
    assert res["ma_short"] is not None and res["ma_long"] is not None


def test_regime_risk_off_in_downtrend():
    res = allocation.classify_market_regime(_closes(5000, -20, 80))
    assert res["regime"] == "risk_off"


def test_regime_insufficient_history_is_neutral():
    res = allocation.classify_market_regime([100.0, 101.0])
    assert res["regime"] == "neutral"
    assert "insufficient" in res["reason"]


def test_regime_high_volatility_forces_risk_off():
    closes = [100.0]
    for i in range(70):
        closes.append(closes[-1] * (1.05 if i % 2 == 0 else 0.95))
    res = allocation.classify_market_regime(closes, high_vol_pct=10.0)
    assert res["regime"] == "risk_off"


def test_capital_budget_sums_and_scales_by_regime():
    for regime in ("risk_on", "neutral", "risk_off"):
        b = allocation.capital_budget(1_000_000, regime)
        assert b["regime"] == regime
        assert b["core_pct"] + b["satellite_pct"] + b["cash_pct"] == pytest.approx(1.0)
        assert b["core_capital"] + b["satellite_capital"] + b["cash_capital"] == pytest.approx(1_000_000)
    assert allocation.capital_budget(1_000_000, "risk_off")["core_pct"] > allocation.capital_budget(1_000_000, "risk_on")["core_pct"]
    assert allocation.capital_budget(1_000_000, "unknown")["regime"] == "neutral"


def test_split_core_satellite_allocates_by_bucket():
    factors = [
        {"name": "OLD1", "expression": "close", "weight": 0.6},
        {"name": "OLD2", "expression": "open", "weight": 0.2},
        {"name": "NEW1", "expression": "high", "weight": 0.2},
    ]
    alloc = allocation.split_core_satellite(
        factors, production_names=["OLD1", "OLD2"], total_capital=100.0, regime="neutral"
    )
    by_name = {f["name"]: f for f in alloc["factors"]}
    assert by_name["OLD1"]["bucket"] == "core"
    assert by_name["NEW1"]["bucket"] == "satellite"
    assert by_name["OLD1"]["allocation_pct"] == pytest.approx(0.7 * 0.75)
    assert by_name["NEW1"]["allocation_pct"] == pytest.approx(0.25)
    assert sum(f["allocation_pct"] for f in alloc["factors"]) == pytest.approx(0.95)
    assert alloc["cash_pct"] == pytest.approx(0.05)


def test_split_core_satellite_falls_back_when_no_production_factor():
    factors = [{"name": "NEW1", "expression": "close", "weight": 0.5}, {"name": "NEW2", "expression": "open", "weight": 0.5}]
    alloc = allocation.split_core_satellite(factors, production_names=[], total_capital=100.0, regime="risk_off")
    assert alloc["core_fallback"] is True
    assert alloc["core_pct"] == 1.0 and alloc["satellite_pct"] == 0.0
    assert sum(f["allocation_pct"] for f in alloc["factors"]) == pytest.approx(1.0)
    assert alloc["cash_pct"] == 0.0


def test_split_core_satellite_empty_factors():
    alloc = allocation.split_core_satellite([], production_names=[], total_capital=100.0, regime="risk_on")
    assert alloc["factors"] == []


def test_benchmark_closes_falls_back_from_tushare_to_akshare(monkeypatch):
    from types import SimpleNamespace

    calls = []

    class _Conn:
        def execute(self, sql, params):
            return self

        def fetchall(self):
            return [SimpleNamespace(close=3.0), SimpleNamespace(close=2.0)]

    class _Ctx:
        def __enter__(self):
            return _Conn()

        def __exit__(self, *exc):
            return False

    def fake_connection(db):
        calls.append(db)
        if db == "tushare":
            raise RuntimeError("table missing")
        return _Ctx()

    monkeypatch.setattr(allocation, "connection", fake_connection)
    assert allocation.benchmark_closes() == [2.0, 3.0]
    assert calls == ["tushare", "akshare"]


def test_benchmark_closes_uses_tushare_first(monkeypatch):
    from types import SimpleNamespace

    calls = []

    class _Conn:
        def execute(self, sql, params):
            return self

        def fetchall(self):
            return [SimpleNamespace(close=4.0), SimpleNamespace(close=5.0)]

    class _Ctx:
        def __enter__(self):
            return _Conn()

        def __exit__(self, *exc):
            return False

    def fake_connection(db):
        calls.append(db)
        return _Ctx()

    monkeypatch.setattr(allocation, "connection", fake_connection)
    assert allocation.benchmark_closes() == [5.0, 4.0]
    assert calls == ["tushare"]


# ── Experiment ledger helpers (SPEC-V3-004) ──────────────────────────────


def test_build_hypothesis_lists_factor_names():
    h = experiment_ledger.build_hypothesis(
        [{"name": "LOW0"}, {"name": "KLOW"}], "weekly alpha"
    )
    assert "LOW0" in h and "KLOW" in h and "weekly alpha" in h


def test_trim_oos_keeps_fold_test_ic_and_drops_detail():
    trimmed = experiment_ledger._trim_oos(
        {"ok": True, "folds_detail": [{"ic_mean": 0.04, "fold": 1}, {"ic_mean": 0.03, "fold": 2}]}
    )
    assert "folds_detail" not in trimmed
    assert trimmed["fold_test_ic"] == [0.04, 0.03]
    assert trimmed["ok"] is True


def test_record_experiment_update_skips_none_conclusion_and_feedback(monkeypatch):
    """e3 pure holds pass conclusion=None / feedback=None; they must not
    overwrite the promotion conclusion or recorded live feedback (SPEC-V3-004)."""

    class _Res:
        def fetchone(self):
            from types import SimpleNamespace

            return SimpleNamespace(_mapping={"id": 7, "run_id": "ap-run-x"})

    class _Conn:
        def __init__(self):
            self.updates = []

        def execute(self, sql, params=None):
            s = str(sql)
            if s.startswith("UPDATE"):
                self.updates.append((s, params))
            return _Res()

        def commit(self):
            return None

        def __enter__(self):
            return self

        def __exit__(self, *exc):
            return False

    conn = _Conn()
    monkeypatch.setattr(experiment_ledger, "connection", lambda db: conn)
    experiment_ledger.record_experiment(
        "ap-run-x", live_feedback=None, conclusion=None
    )
    assert len(conn.updates) == 1
    sql, params = conn.updates[0]
    assert "conclusion" not in sql
    assert "live_feedback" not in sql


# ── Policies round-trip ──────────────────────────────────────────────────


def test_new_policy_fields_have_defaults():
    assert _policies().shadow_min_days == 5
    assert _policies(shadow_min_days=7).shadow_min_days == 7


def test_policy_roundtrip_keeps_new_fields():
    p = _policies(promotion_require_oos=False, shadow_enabled=False, rdagent_weekly_enabled=True, oos_folds=4)
    assert p.promotion_require_oos is False
    assert p.shadow_enabled is False
    assert p.rdagent_weekly_enabled is True
    assert p.oos_folds == 4
