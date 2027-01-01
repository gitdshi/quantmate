"""Tests for extra feature extraction (valuation / moneyflow / chips / PIT financials)."""

import pandas as pd
import pytest

from app.infrastructure.qlib.extra_features import (
    EVENT_PIT_COLUMNS,
    EXTRA_DAILY_COLUMNS,
    FINANCIAL_COLUMNS,
    attach_event_pit,
    attach_extra_daily,
    attach_financial_pit,
    compute_vwap,
    fetch_event_pit,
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


class TestNewExtraSources:
    """Margin / limit events / dragon-tiger / block trades (2027-01 additions)."""

    def test_extra_daily_columns_include_new_sources(self):
        new_cols = {
            "mgn_rzye_ratio",
            "mgn_netbuy",
            "mgn_short_ratio",
            "limit_times",
            "limit_fd_amount",
            "limit_open_times",
            "inst_net_buy",
            "bt_premium",
            "bt_amount",
        }
        assert new_cols.issubset(set(EXTRA_DAILY_COLUMNS))
        # vwap is excluded from EXTRA_DAILY_COLUMNS (computed from prices).
        assert "vwap" not in EXTRA_DAILY_COLUMNS

    def test_new_queries_present_and_scoped(self):
        from app.infrastructure.qlib import extra_features as ef
        import inspect

        src = inspect.getsource(ef.fetch_extra_daily)
        for table in ("margin_detail", "limit_list_d", "top_inst", "block_trade"):
            assert table in src, f"missing query for {table}"
        # ``limit`` is a MySQL keyword and must be backtick-quoted.
        assert "`limit`" in src
        # Multi-table joins must scope the shared where filters via subqueries
        # to avoid ambiguous column errors.
        assert "SELECT ts_code, trade_date, rzye" in src

    def test_daily_basic_query_aliases_match_extra_columns(self):
        """daily_basic columns must be aliased to b_* or all 7 land as NaN."""
        from app.infrastructure.qlib import extra_features as ef
        import inspect

        src = inspect.getsource(ef.fetch_extra_daily)
        for alias in (
            "turnover_rate AS b_turnover_rate",
            "turnover_rate_f AS b_turnover_rate_f",
            "volume_ratio AS b_volume_ratio",
            "pe_ttm AS b_pe_ttm",
            "pb AS b_pb",
            "total_mv AS b_total_mv",
            "circ_mv AS b_circ_mv",
        ):
            assert alias in src, f"missing daily_basic alias: {alias}"

    def test_fetch_merges_new_sources_and_fills_nan(self, monkeypatch):
        from app.infrastructure.qlib import extra_features as ef

        class _Ctx:
            def __enter__(self):
                return object()

            def __exit__(self, *exc):
                return False

        frames = {
            "daily_basic": pd.DataFrame(
                {
                    "ts_code": ["000001.SZ"],
                    "trade_date": ["2026-01-05"],
                    "b_pe_ttm": [8.1],
                }
            ),
            "margin_detail": pd.DataFrame(
                {
                    "ts_code": ["000001.SZ"],
                    "trade_date": ["2026-01-05"],
                    "mgn_rzye_ratio": [0.03],
                    "mgn_netbuy": [1.2e6],
                    "mgn_short_ratio": [0.002],
                }
            ),
            "block_trade": pd.DataFrame(
                {
                    "ts_code": ["000001.SZ"],
                    "trade_date": ["2026-01-05"],
                    "bt_premium": [-0.15],
                    "bt_amount": [900.0],
                }
            ),
            # limit_list_d / top_inst fail → degrade to NaN columns.
            "limit_list_d": None,
            "top_inst": None,
        }

        # Most specific table names first: JOIN clauses in the margin/block
        # queries mention other table names (daily_basic / stock_daily).
        match_order = ("margin_detail", "block_trade", "limit_list_d", "top_inst", "daily_basic", "moneyflow", "cyq_perf")

        def fake_read_sql(sql, conn, params=None):
            for table in match_order:
                if table in str(sql):
                    frame = frames[table]
                    if frame is None:
                        raise RuntimeError("table missing")
                    return frame
            raise AssertionError(f"unexpected query: {str(sql)[:120]}")

        monkeypatch.setattr(ef, "connection", lambda db: _Ctx())
        monkeypatch.setattr(pd, "read_sql", fake_read_sql)
        result = fetch_extra_daily()
        assert len(result) == 1
        assert result.loc[0, "mgn_rzye_ratio"] == pytest.approx(0.03)
        assert result.loc[0, "bt_premium"] == pytest.approx(-0.15)
        # Failed sources degrade to NaN, not errors.
        assert result["limit_times"].isna().all()
        assert result["inst_net_buy"].isna().all()


class TestDailyQuoteAndFlowSources:
    """bak_daily / hsgt_top10 / moneyflow_dc columns (2027-01 second batch)."""

    def test_new_daily_columns_registered(self):
        assert {"bk_buy_ratio", "bk_swing", "bk_vol_ratio", "hsgt_net_buy", "dc_net_rate"}.issubset(
            set(EXTRA_DAILY_COLUMNS)
        )

    def test_attach_merges_new_sources(self):
        price = pd.DataFrame(
            {
                "instrument": ["000001.SZ"],
                "date": pd.to_datetime(["2026-01-05"]),
                "close": [10.0],
            }
        )
        extras = pd.DataFrame(
            {
                "instrument": ["000001.SZ"],
                "date": pd.to_datetime(["2026-01-05"]),
                "bk_buy_ratio": [0.52],
                "hsgt_net_buy": [-1234.5],
                "dc_net_rate": [3.2],
            }
        )
        out = attach_extra_daily(price, extras)
        assert out.loc[0, "bk_buy_ratio"] == pytest.approx(0.52)
        assert out.loc[0, "hsgt_net_buy"] == pytest.approx(-1234.5)
        assert out.loc[0, "dc_net_rate"] == pytest.approx(3.2)
        # Other columns still NaN-filled.
        assert out["mgn_rzye_ratio"].isna().all()


class TestEventPit:
    """Point-in-time event features (holder count / pledge / forecast / express / holder trades)."""

    def _daily(self):
        return pd.DataFrame(
            {
                "instrument": ["000001.SZ", "000001.SZ", "000001.SZ"],
                "date": pd.to_datetime(["2026-01-01", "2026-01-10", "2026-01-20"]),
                "close": [10.0, 10.0, 10.0],
            }
        )

    def test_columns_registered_and_in_all(self):
        from app.infrastructure.qlib.extra_features import ALL_EXTRA_COLUMNS

        expected = {
            "hn_holder_num",
            "hn_holder_chg",
            "pl_pledge_ratio",
            "fc_np_growth",
            "ex_roe",
            "ex_eps",
            "ht_change_ratio",
        }
        assert expected.issubset(set(EVENT_PIT_COLUMNS))
        assert expected.issubset(set(ALL_EXTRA_COLUMNS))

    def test_fetch_computes_holder_change_and_degrades(self, monkeypatch):
        from app.infrastructure.qlib import extra_features as ef

        class _Ctx:
            def __enter__(self):
                return object()

            def __exit__(self, *exc):
                return False

        frames = {
            "stk_holdernumber": pd.DataFrame(
                {
                    "ts_code": ["000001.SZ", "000001.SZ"],
                    "dcol": ["2026-01-05", "2026-01-15"],
                    "hn_holder_num": [100_000.0, 90_000.0],
                }
            ),
            "pledge_stat": None,  # fails → degrade
            "forecast": pd.DataFrame(
                {
                    "ts_code": ["000001.SZ"],
                    "dcol": ["2026-01-08"],
                    "fc_np_growth": [25.0],
                }
            ),
            "express": None,
            "stk_holdertrade": None,
        }

        def fake_read_sql(sql, conn, params=None):
            for table, frame in frames.items():
                if table in str(sql):
                    if frame is None:
                        raise RuntimeError("table missing")
                    return frame
            raise AssertionError(f"unexpected query: {str(sql)[:120]}")

        monkeypatch.setattr(ef, "connection", lambda db: _Ctx())
        monkeypatch.setattr(pd, "read_sql", fake_read_sql)
        result = fetch_event_pit()
        hn = result.dropna(subset=["hn_holder_num"]).sort_values("date")
        assert len(hn) == 2
        # Second filing: 90k vs 100k → -10%.
        assert hn.iloc[1]["hn_holder_chg"] == pytest.approx(-0.10)
        fc = result.dropna(subset=["fc_np_growth"]).reset_index(drop=True)
        assert fc.loc[0, "fc_np_growth"] == pytest.approx(25.0)
        # Failed sources present as NaN columns, no exceptions.
        assert result["pl_pledge_ratio"].isna().all()
        assert result["ht_change_ratio"].isna().all()

    def test_attach_no_lookahead(self):
        pit = pd.DataFrame(
            {
                "instrument": ["000001.SZ", "000001.SZ"],
                "date": pd.to_datetime(["2026-01-06", "2026-01-16"]),
                "fc_np_growth": [10.0, -20.0],
            }
        )
        out = attach_event_pit(self._daily(), pit)
        # Jan-01 row precedes the first announcement → NaN (no leak).
        assert out.loc[0, "fc_np_growth"] != out.loc[0, "fc_np_growth"]
        # Jan-10 sees the Jan-06 announcement, not the Jan-16 one.
        assert out.loc[1, "fc_np_growth"] == pytest.approx(10.0)
        # Jan-20 sees the Jan-16 announcement.
        assert out.loc[2, "fc_np_growth"] == pytest.approx(-20.0)

    def test_attach_empty_degrades_to_nan(self):
        out = attach_event_pit(self._daily(), pd.DataFrame())
        for col in EVENT_PIT_COLUMNS:
            assert col in out.columns
            assert out[col].isna().all()
