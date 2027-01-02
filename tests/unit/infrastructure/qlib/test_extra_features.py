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
                "date": pd.to_datetime(["2026-03-19", "2026-03-20", "2026-05-10", "2026-09-01", "2026-09-01"]),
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


class TestFetchFinancialPitMapping:
    """Regression: raw tushare fina_indicator columns must be renamed to fi_*.

    Without the rename ``attach_financial_pit`` found none of the canonical
    columns and every ``fi_*`` feature silently stayed all-NaN.
    """

    def test_raw_columns_are_renamed_and_attach_carries_values(self, monkeypatch):
        from unittest.mock import MagicMock

        from app.infrastructure.qlib import extra_features as ef

        class _Ctx:
            def __enter__(self):
                return MagicMock()

            def __exit__(self, *exc):
                return False

        raw = pd.DataFrame(
            {
                "ts_code": ["000001.SZ", "000001.SZ"],
                "ann_date": ["20260420", "20260825"],
                "roe": [11.0, 12.5],
                "quick_ratio": [1.1, 1.2],
                "roe_yoy": [-3.4, 4.5],
                "eps": [0.48, 0.52],
            }
        )
        captured = {}

        def fake_read_sql(sql, conn, params=None):
            captured["sql"] = str(sql)
            return raw.copy()

        monkeypatch.setattr(ef, "connection", lambda db: _Ctx())
        monkeypatch.setattr(pd, "read_sql", fake_read_sql)

        result = ef.fetch_financial_pit()

        # SQL still reads the raw tushare columns
        assert "quick_ratio" in captured["sql"]
        # ...but the returned frame exposes the canonical fi_* schema
        assert "roe" not in result.columns
        assert set(FINANCIAL_COLUMNS).issubset(result.columns)
        # Columns absent from the source (e.g. gross_margin) are still present
        assert result["fi_gm"].isna().all()
        assert result.loc[1, "fi_roe"] == pytest.approx(12.5)
        assert result.loc[1, "fi_quick_ratio"] == pytest.approx(1.2)
        assert result.loc[1, "fi_roe_yoy"] == pytest.approx(4.5)

        daily = pd.DataFrame(
            {
                "instrument": ["000001.SZ"],
                "date": pd.to_datetime(["2026-09-01"]),
                "close": [10.0],
            }
        )
        out = attach_financial_pit(daily, result)
        assert out.loc[0, "fi_roe"] == pytest.approx(12.5)
        assert out.loc[0, "fi_quick_ratio"] == pytest.approx(1.2)
        assert out.loc[0, "fi_eps"] == pytest.approx(0.52)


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
        match_order = (
            "margin_detail",
            "block_trade",
            "limit_list_d",
            "top_inst",
            "daily_basic",
            "moneyflow",
            "cyq_perf",
        )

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


class TestThirdBatchSources:
    """Technical snapshot / limit ecology / event-flow / extra fundamentals."""

    def test_columns_registered(self):
        from app.infrastructure.qlib.extra_features import ALL_EXTRA_COLUMNS

        daily = {
            "tf_macd",
            "tf_kdj_k",
            "tf_rsi_6",
            "tf_boll_pos",
            "tf_atr_pct",
            "tf_dmi_adx",
            "kp_net_change",
            "kp_seal_ratio",
            "kp_lianban",
            "kp_is_break",
            "sv_count_60d",
            "sv_specific_60d",
            "rp_amount_60d",
            "rp_count_60d",
            "sf_unlock_30d",
            "sf_unlock_90d",
            "rc_count_60d",
            "rc_rating_60d",
            "rc_eps_60d",
        }
        financial = {
            "fi_quick_ratio",
            "fi_cash_ratio",
            "fi_assets_turn",
            "fi_ar_turn",
            "fi_roe_waa",
            "fi_npta",
            "fi_roe_yoy",
            "fi_eps",
            "fi_profit_dedt",
            "fi_undist_profit_ps",
        }
        from app.infrastructure.qlib.extra_columns import SPARSE_PIT_COLUMNS

        assert daily.issubset(set(EXTRA_DAILY_COLUMNS))
        assert financial.issubset(set(FINANCIAL_COLUMNS))
        assert (daily | financial).issubset(set(ALL_EXTRA_COLUMNS))
        assert {"kp_net_change", "kp_seal_ratio", "kp_lianban", "kp_is_break"}.issubset(set(SPARSE_PIT_COLUMNS))
        # Flow averages stay NaN when uncovered; counts are zero-filled.
        assert "sv_count_60d" not in set(SPARSE_PIT_COLUMNS)
        assert "rc_rating_60d" not in set(SPARSE_PIT_COLUMNS)

    def test_kpl_parsing(self):
        from app.infrastructure.qlib.extra_features import _parse_lianban

        assert _parse_lianban("首板") == 1.0
        assert _parse_lianban("2连板") == 2.0
        assert _parse_lianban("3天2板") == 2.0
        assert _parse_lianban(None) != _parse_lianban(None)
        assert _parse_lianban("") != _parse_lianban("")

    def test_rating_score(self):
        from app.infrastructure.qlib.extra_features import _rating_score

        assert _rating_score("买入") == 5.0
        assert _rating_score("增持") == 4.0
        assert _rating_score("中性") == 3.0
        assert _rating_score("减持") == 2.0
        assert _rating_score("卖出") == 1.0
        assert _rating_score("买入-A") == 5.0
        assert _rating_score(None) != _rating_score(None)
        assert _rating_score("无") != _rating_score("无")

    def test_forward_window_sum_bounds(self):
        from app.infrastructure.qlib.extra_features import _forward_window_agg

        events = pd.DataFrame(
            {
                "instrument": ["000001.SZ"],
                "date": pd.to_datetime(["2026-01-10"]),
                "v": [2.0],
            }
        )
        out = _forward_window_agg(events, {"v": "sum"}, 60)
        assert len(out) == 60
        assert out["date"].min() == pd.Timestamp("2026-01-10")
        assert out["date"].max() == pd.Timestamp("2026-03-10")
        assert (out["v"] == 2.0).all()

    def test_unlock_pressure_forward_window_and_no_lookahead(self):
        from app.infrastructure.qlib.extra_features import _unlock_pressure

        events = pd.DataFrame(
            {
                "instrument": ["000001.SZ"],
                "date": pd.to_datetime(["2026-02-15"]),
                "ann_date": pd.to_datetime(["2025-12-01"]),
                "ratio": [2.0],
            }
        )
        out = _unlock_pressure(events).set_index("date")
        # Before announcement: never present (no leak of the schedule).
        assert pd.Timestamp("2025-11-25") not in out.index
        assert pd.Timestamp("2025-12-01") in out.index
        # 45 days before unlock: counted in 90d only.
        assert out.loc[pd.Timestamp("2026-01-01"), "sf_unlock_90d"] == pytest.approx(2.0)
        assert out.loc[pd.Timestamp("2026-01-01"), "sf_unlock_30d"] == pytest.approx(0.0)
        # 10 days before unlock: in both windows.
        assert out.loc[pd.Timestamp("2026-02-05"), "sf_unlock_30d"] == pytest.approx(2.0)
        assert out.loc[pd.Timestamp("2026-02-05"), "sf_unlock_90d"] == pytest.approx(2.0)
        # On/after the unlock date the pressure window is over.
        assert pd.Timestamp("2026-02-15") not in out.index

    def test_fetch_event_flow_derives_bounds_for_unlock_without_dates(self, monkeypatch):
        """Regression: default conversion passes start/end=None; share_float
        used to be skipped entirely, zero-filling sf_unlock_* to 0 forever."""
        from app.infrastructure.qlib import extra_features as ef

        class _Ctx:
            def __enter__(self):
                return object()

            def __exit__(self, *exc):
                return False

        seen_sql: list[str] = []
        unlock_params: dict = {}

        def fake_read_sql(sql, conn, params=None):
            text_sql = str(sql)
            seen_sql.append(text_sql)
            if "share_float" in text_sql:
                unlock_params.update(params or {})
                return pd.DataFrame(
                    {
                        "ts_code": ["600000.SH"],
                        "d": [pd.Timestamp("2026-12-01").date()],
                        "ann_date": [pd.Timestamp("2026-10-01").date()],
                        "ratio": [1.5],
                    }
                )
            return pd.DataFrame()

        monkeypatch.setattr(ef, "connection", lambda db: _Ctx())
        monkeypatch.setattr(pd, "read_sql", fake_read_sql)

        grid = pd.DataFrame(
            {
                "instrument": ["600000.SH", "600000.SH"],
                "date": pd.to_datetime(["2026-11-30", "2026-12-01"]),
            }
        )
        out = ef._fetch_event_flow(None, None, None, grid)

        # share_float query was issued with bounds derived from the price grid
        assert any("share_float" in s for s in seen_sql)
        assert unlock_params["start"] == pd.Timestamp("2026-11-30").date()
        assert unlock_params["end"] == pd.Timestamp("2026-12-01").date()
        # one day before unlock → pressure present on the trading day
        row = out[out["date"] == pd.Timestamp("2026-11-30")]
        assert len(row) == 1
        assert row["sf_unlock_30d"].iloc[0] == pytest.approx(1.5)
        assert row["sf_unlock_90d"].iloc[0] == pytest.approx(1.5)

    def test_fetch_extra_daily_merges_flow_and_zero_fills(self, monkeypatch):
        from datetime import date

        from app.infrastructure.qlib import extra_features as ef

        class _Ctx:
            def __enter__(self):
                return object()

            def __exit__(self, *exc):
                return False

        def fake_read_sql(sql, conn, params=None):
            sql_text = str(sql)
            if "FROM daily_basic" in sql_text:
                return pd.DataFrame(
                    {
                        "ts_code": ["000001.SZ"],
                        "trade_date": ["2026-01-05"],
                        "b_pe_ttm": [8.1],
                    }
                )
            if "FROM stk_surv" in sql_text:
                return pd.DataFrame(
                    {
                        "ts_code": ["000001.SZ"],
                        "d": ["2026-01-05"],
                        "sv_count_60d": [1],
                        "sv_specific_60d": [1],
                    }
                )
            if "FROM repurchase" in sql_text:
                return pd.DataFrame()
            if "FROM report_rc" in sql_text:
                return pd.DataFrame()
            if "FROM share_float" in sql_text:
                return pd.DataFrame()
            raise RuntimeError("table missing")

        monkeypatch.setattr(ef, "connection", lambda db: _Ctx())
        monkeypatch.setattr(pd, "read_sql", fake_read_sql)
        result = fetch_extra_daily(date(2026, 1, 5), date(2026, 1, 6))
        row = result[result["date"] == pd.Timestamp("2026-01-05")].iloc[0]
        assert row["sv_count_60d"] == pytest.approx(1.0)
        assert row["sv_specific_60d"] == pytest.approx(1.0)
        # No event → count/sum flow columns are 0, averages stay NaN.
        assert row["rp_count_60d"] == pytest.approx(0.0)
        assert row["rp_amount_60d"] == pytest.approx(0.0)
        assert row["sf_unlock_30d"] == pytest.approx(0.0)
        assert row["rc_count_60d"] == pytest.approx(0.0)
        assert row["rc_rating_60d"] != row["rc_rating_60d"]
        assert row["rc_eps_60d"] != row["rc_eps_60d"]
        # Unavailable sources degrade to NaN.
        assert row["tf_macd"] != row["tf_macd"]
        assert row["kp_lianban"] != row["kp_lianban"]
