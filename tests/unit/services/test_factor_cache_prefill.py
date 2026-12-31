"""Unit tests for factor cache prefill in the unified factor backtest task."""

from __future__ import annotations

import pandas as pd
import pytest

from app.domains.composite import factor_cache as factor_cache_module
from app.domains.composite.factor_cache import FactorCache
from app.domains.composite.orchestrator import _compute_factor_scores
from app.domains.factors.backtest_task import _prefill_factor_score_cache

EXPR = "ts_std(close, 2)/close - low/close"


def _market_data() -> dict[str, dict[str, dict[str, float]]]:
    days = ["2024-01-02", "2024-01-03", "2024-01-04", "2024-01-05"]
    base = {"000001.SZ": 10.0, "000002.SZ": 20.0, "000003.SZ": 30.0}
    data: dict[str, dict[str, dict[str, float]]] = {}
    for i, day in enumerate(days):
        day_data: dict[str, dict[str, float]] = {}
        for j, (symbol, start) in enumerate(base.items()):
            # 000003.SZ is suspended on the third day.
            if symbol == "000003.SZ" and i == 2:
                continue
            close = start + i * (j + 1) * 0.7
            day_data[symbol] = {
                "open": close - 0.1,
                "high": close + 0.3,
                "low": close - 0.3,
                "close": close,
                "volume": 1000.0 * (j + 1) + i * 100.0,
                "prev_close": close - 0.2,
            }
        data[day] = day_data
    return data


@pytest.fixture()
def cache(tmp_path, monkeypatch):
    fresh = FactorCache(max_size=100, cache_dir=tmp_path)
    monkeypatch.setattr(factor_cache_module, "_factor_cache", fresh)
    return fresh


def _expected_by_day(cache: FactorCache, expression: str, data: dict, instruments: list[str]) -> dict[str, pd.Series]:
    expected: dict[str, pd.Series] = {}
    history: dict[str, list[dict]] = {}
    for day in sorted(data):
        for symbol, snapshot in data[day].items():
            history.setdefault(symbol, []).append({"datetime": day, **snapshot})
        cache.clear()
        scores = _compute_factor_scores(expression, day, instruments, data[day], history)
        expected[day] = scores.reindex(sorted(instruments)).dropna().sort_index()
    return expected


def test_prefill_matches_per_day_engine_scores(cache):
    data = _market_data()
    instruments = ["000001.SZ", "000002.SZ", "000003.SZ"]
    expected = _expected_by_day(cache, EXPR, data, instruments)

    cache.clear()
    written = _prefill_factor_score_cache(EXPR, data, instruments)

    assert written == sum(1 for s in expected.values() if not s.empty)
    universe = sorted(instruments)
    for day, exp_scores in expected.items():
        key = cache.make_key(EXPR, universe, day, day)
        cached = cache.get(key)
        if exp_scores.empty:
            assert cached is None, f"unexpected cache key for empty day {day}"
            continue
        assert cached is not None, f"missing cache key for {day}"
        got = cached.reindex(universe).dropna().sort_index()
        pd.testing.assert_series_equal(got, exp_scores, check_names=False, atol=1e-12)


def test_prefilled_cache_short_circuits_engine_computation(cache, monkeypatch):
    data = _market_data()
    instruments = ["000001.SZ", "000002.SZ", "000003.SZ"]
    _prefill_factor_score_cache(EXPR, data, instruments)

    def _boom(*args, **kwargs):
        raise AssertionError("engine recomputed a prefilled factor")

    monkeypatch.setattr("app.domains.factors.expression_engine.compute_custom_factor", _boom)
    day = "2024-01-05"
    history: dict[str, list[dict]] = {}
    for d in sorted(data):
        for symbol, snapshot in data[d].items():
            history.setdefault(symbol, []).append({"datetime": d, **snapshot})
    scores = _compute_factor_scores(EXPR, day, instruments, data[day], history)
    assert not scores.empty
    assert set(scores.index) <= set(instruments)


def test_prefill_writes_min_volume_filtered_keys(cache):
    data = _market_data()
    instruments = ["000001.SZ", "000002.SZ", "000003.SZ"]
    day = "2024-01-04"
    # On 2024-01-04 only 000002.SZ trades above this threshold (000003.SZ is suspended).
    scores = _prefill_factor_score_cache(EXPR, data, instruments, min_volume=1500.0)
    assert scores == 3
    eligible = ["000002.SZ"]
    key = cache.make_key(EXPR, eligible, day, day)
    assert cache.get(key) is not None


def test_prefill_falls_back_for_bad_expression(cache):
    data = _market_data()
    written = _prefill_factor_score_cache("not a valid (((", data, ["000001.SZ"])
    assert written == 0
