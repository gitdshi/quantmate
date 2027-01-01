"""Tests for the shared factor evaluation context cache."""

from datetime import date
from unittest.mock import patch

import pandas as pd

from app.domains.factors import pipeline


def test_eval_context_loaded_once_per_window():
    pipeline._EVAL_CONTEXT_CACHE.clear()
    index = pd.MultiIndex.from_product(
        [pd.to_datetime(["2024-01-02", "2024-01-03"]), ["SH600000"]],
        names=["datetime", "instrument"],
    )
    ohlcv = pd.DataFrame(
        {"close": [10.0, 11.0], "volume": [1e6, 1.1e6]},
        index=index,
    )
    eval_ohlcv = ohlcv.copy()
    fwd = pd.Series([0.05, -0.02], index=index)
    calls = {"fetch": 0, "augment": 0, "fwd": 0}

    def fake_fetch(**kwargs):
        calls["fetch"] += 1
        return ohlcv

    def fake_augment(df):
        calls["augment"] += 1
        return eval_ohlcv

    def fake_fwd(df, periods=1):
        calls["fwd"] += 1
        return fwd

    with (
        patch("app.domains.factors.expression_engine.fetch_ohlcv", side_effect=fake_fetch),
        patch("app.domains.factors.expression_engine.augment_factor_eval_ohlcv", side_effect=fake_augment),
        patch("app.domains.factors.expression_engine.compute_forward_returns", side_effect=fake_fwd),
    ):
        sd, ed = date(2024, 1, 1), date(2024, 1, 31)
        first = pipeline._load_eval_context(sd, ed)
        second = pipeline._load_eval_context(sd, ed)

    assert first is second
    assert calls == {"fetch": 1, "augment": 1, "fwd": 1}
    pipeline._EVAL_CONTEXT_CACHE.clear()


def test_eval_context_empty_ohlcv_cached():
    pipeline._EVAL_CONTEXT_CACHE.clear()
    empty = pd.DataFrame()
    calls = {"fetch": 0}

    def fake_fetch(**kwargs):
        calls["fetch"] += 1
        return empty

    with patch("app.domains.factors.expression_engine.fetch_ohlcv", side_effect=fake_fetch):
        sd, ed = date(2024, 2, 1), date(2024, 2, 29)
        assert pipeline._load_eval_context(sd, ed) == (None, None)
        assert pipeline._load_eval_context(sd, ed) == (None, None)

    assert calls["fetch"] == 1
    pipeline._EVAL_CONTEXT_CACHE.clear()
