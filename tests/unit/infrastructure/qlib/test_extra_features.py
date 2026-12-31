"""Tests for extra feature extraction (valuation / moneyflow / chips / PIT financials)."""

import pandas as pd
import pytest

from app.infrastructure.qlib.extra_features import (
    EXTRA_DAILY_COLUMNS,
    FINANCIAL_COLUMNS,
    attach_extra_daily,
    attach_financial_pit,
    compute_vwap,
    fetch_extra_daily,
    fetch_financial_pit,
)


class TestComputeVwap:
    def test_basic_units(self):
        # amount=1000千元 (1e6 元), volume=100手 (1e4 股) → vwap=100 元
        amount = pd.Series([1000.0, 500.0, 0.0, -1.0])
        volume = pd.Series([100.0, 100.0, 100.0, 100.0])
        result = compute_vwap(amount, volume)
        assert result.iloc[0] == pytest.approx(100.0)
        assert result.iloc[1] == pytest.approx(50.0)
        # amount=0 → vwap 0.0 (valid math); negative amount → -0.1
        assert result.iloc[2] == pytest.approx(0.0)
        assert result.iloc[3] == pytest.approx(-0.1)

    def test_non_positive_volume_is_nan(self):
        amount = pd.Series([1000.0, 1000.0, 1000.0])
        volume = pd.Series([0.0, -5.0, None])
        result = compute_vwap(amount, volume)
        assert result.isna().all()

    def test_non_numeric_safe(self):
        amount = pd.Series(["abc", 1000.0])
        volume = pd.Series([100.0, None])
        result = compute_vwap(amount, volume)
        assert result.iloc[0] != result.iloc[0]
        assert result.iloc[1] != result.iloc[1]


class TestAttachExtraDaily:
    def _price(self):
        return pd.DataFrame(
            {
                "instrument": ["000001.SZ", "000001.SZ", "600000.SH"],
                "date": pd.to_datetime(["2026-01-05", "2026-01-06", "2026-01-05"]),
                "close": [10.0, 10.5, 20.0],
            }
        )

    def test_merges_on_instrument_and_date(self):
        extras = pd.DataFrame(
            {
                "instrument": ["000001.SZ", "000001.SZ"],
                "date": pd.to_datetime(["2026-01-05", "2026-01-06"]),
                "b_pe_ttm": [8.1, 8.2],
                "mf_net": [100.0, -50.0],
            }
        )
        out = attach_extra_daily(self._price(), extras)
        assert "b_pe_ttm" in out.columns and "mf_net" in out.columns
        assert out.loc[0, "b_pe_ttm"] == pytest.approx(8.1)
        assert out.loc[1, "b_pe_ttm"] == pytest.approx(8.2)
        # missing instrument/date → NaN
        assert out.loc[2, "b_pe_ttm"] != out.loc[2, "b_pe_ttm"]

    def test_empty_extras_fill_nan_columns(self):
        out = attach_extra_daily(self._price(), pd.DataFrame())
        for col in EXTRA_DAILY_COLUMNS:
            assert col in out.columns
        assert out["b_pb"].isna().all()

    def test_price_frame_untouched_when_empty(self):
        price = self._price()
        out = attach_extra_daily(price, pd.DataFrame())
        assert len(out) == len(price)
        assert list(out["close"]) == list(price["close"])


class TestAttachFinancialPit:
    def _pit(self):
        return pd.DataFrame(
            {
                "instrument": ["000001.SZ", "000001.SZ"],
                "date": pd.to_datetime(["2026-03-20", "2026-08-25"]),
                "fi_roe": [11.0, 12.5],
                "fi_gm": [30.0, 31.0],
            }
        )

    def _daily(self):
        return pd.DataFrame(
            {
                "instrument": ["000001.SZ"] * 4 + ["600000.SH"],
                "date": pd.to_datetime(
                    ["2026-03-19", "2026-03-20", "2026-05-10", "2026-09-01", "2026-09-01"]
                ),
                "close": [10.0, 10.1, 10.2, 10.3, 21.0],
            }
        )

    def test_no_lookahead_before_announcement(self):
        out = attach_financial_pit(self._daily(), self._pit())
        # 2026-03-19 is before the first announcement → NaN
        assert out.loc[0, "fi_roe"] != out.loc[0, "fi_roe"]

    def test_value_available_on_announcement_day(self):
        out = attach_financial_pit(self._daily(), self._pit())
        assert out.loc[1, "fi_roe"] == pytest.approx(11.0)
        # still valid (ffill) after the announcement
        assert out.loc[2, "fi_roe"] == pytest.approx(11.0)
        assert out.loc[2, "fi_gm"] == pytest.approx(30.0)

    def test_latest_report_wins_after_new_announcement(self):
        out = attach_financial_pit(self._daily(), self._pit())
        assert out.loc[3, "fi_roe"] == pytest.approx(12.5)

    def test_instrument_without_reports_gets_nan(self):
        out = attach_financial_pit(self._daily(), self._pit())
        assert out.loc[4, "fi_roe"] != out.loc[4, "fi_roe"]

    def test_empty_pit_fills_nan(self):
        out = attach_financial_pit(self._daily(), pd.DataFrame())
        for col in FINANCIAL_COLUMNS:
            assert col in out.columns
        assert out["fi_roe"].isna().all()


class TestFetchExtraDailyDegradation:
    def _mock_conn(self, frame):
        from unittest.mock import MagicMock

        conn = MagicMock()
        if frame is None:
            conn.execute.side_effect = RuntimeError("boom")
        else:
            import pandas as pd

            pd.read_sql = pd.read_sql  # keep real read_sql for frame path
        return conn

    def test_table_failure_degrades_to_empty(self, monkeypatch):
        from app.infrastructure.qlib import extra_features as ef
        from unittest.mock import MagicMock

        class _Ctx:
            def __enter__(self):
                return MagicMock()

            def __exit__(self, *exc):
                return False

        def fake_read_sql(sql, conn, params=None):
            raise RuntimeError("table missing")

        monkeypatch.setattr(ef, "connection", lambda db: _Ctx())
        monkeypatch.setattr(pd, "read_sql", fake_read_sql)
        result = fetch_extra_daily()
        assert result.empty

    def test_financial_pit_degrades_to_empty_frame(self, monkeypatch):
        from app.infrastructure.qlib import extra_features as ef
        from unittest.mock import MagicMock

        class _Ctx:
            def __enter__(self):
                return MagicMock()

            def __exit__(self, *exc):
                return False

        def fake_read_sql(sql, conn, params=None):
            raise RuntimeError("table missing")

        monkeypatch.setattr(ef, "connection", lambda db: _Ctx())
        monkeypatch.setattr(pd, "read_sql", fake_read_sql)
        result = fetch_financial_pit()
        assert list(result.columns) == ["instrument", "date", *FINANCIAL_COLUMNS]
