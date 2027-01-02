"""Extra daily + point-in-time features from tushare for factor computation.

Extends the price-volume world (``stock_daily`` + ``adj_factor``) with:

* ``daily_basic``    — valuation / liquidity (turnover, PE/PB, market caps)
* ``moneyflow``      — order-size net inflows (small / main / total)
* ``cyq_perf``       — chip distribution (winner rate, cost width)
* ``margin_detail``  — margin balances/flows relative to free-float cap
* ``limit_list_d``   — limit-up/down events (streaks, seal amount, reopens)
* ``top_inst``       — dragon-tiger institutional net buying
* ``block_trade``    — block-trade premium vs same-day close and volume
* ``bak_daily``      — active buy/sell imbalance, intraday swing, volume ratio
* ``hsgt_top10``     — northbound top-10 net buying
* ``moneyflow_dc``   — Eastmoney order-size net inflow share
* ``fina_indicator`` — quarterly fundamentals, **point-in-time** aligned by
  announcement date (``ann_date``) so no future data leaks backward.
* ``stk_holdernumber`` / ``pledge_stat`` / ``forecast`` / ``express`` /
  ``stk_holdertrade`` — announced events, merged point-in-time via
  :func:`attach_event_pit`.
* ``stk_factor_pro`` — pre-computed technical indicators (MACD / KDJ / RSI /
  BOLL position / CCI / ATR / MFI / DMI ADX), qfq series.
* ``kpl_list`` — limit-up / break-board ecology (连板数, 封单比例, 主力净额).
* Event-flow features computed from ``stk_surv`` (institutional surveys),
  ``repurchase``, ``share_float`` (unlock pressure) and ``report_rc``
  (analyst coverage / ratings / EPS forecasts).

All extras are *best effort*: any table that is missing or empty degrades to
NaN columns instead of failing the pipeline. ``vwap`` is computed from
``stock_daily`` (tushare units: ``amount`` 千元, ``vol`` 手 →
``vwap = 10 * amount / vol``).

Consumers:
  * ``data_converter.convert_to_qlib_format`` — dumps extras into the Qlib
    store so Alpha158's VWAP family and ``$b_*`` / ``$mf_*`` / ``$cyq_*`` /
    ``$fi_*`` expressions work.
  * ``expression_engine.fetch_ohlcv`` — merges the same frames so custom
    expressions compute consistently with the Qlib path.
"""

from __future__ import annotations

import logging
import re
from datetime import date, timedelta
from typing import Iterable, Optional

import numpy as np
import pandas as pd
from sqlalchemy import text

from app.infrastructure.db.connections import connection
from app.infrastructure.qlib.extra_columns import (  # noqa: F401
    ALL_EXTRA_COLUMNS,
    EVENT_FLOW_COLUMNS,
    EVENT_PIT_COLUMNS,
    EXTRA_DAILY_COLUMNS,
    FINANCIAL_COLUMNS,
    FINANCIAL_FIELD_MAP,
    SPARSE_PIT_COLUMNS,
    ZERO_FILL_FLOW_COLUMNS,
)

logger = logging.getLogger(__name__)


def compute_vwap(amount: pd.Series, volume: pd.Series) -> pd.Series:
    """VWAP from tushare daily units (amount in 千元, volume in 手).

    ``vwap = amount * 1000 / (volume * 100) = 10 * amount / volume``.
    Returns NaN when volume is not positive.
    """
    vol = pd.to_numeric(volume, errors="coerce")
    amt = pd.to_numeric(amount, errors="coerce")
    with np.errstate(divide="ignore", invalid="ignore"):
        vwap = np.where(vol > 0, amt * 10.0 / vol, np.nan)
    return pd.Series(vwap, index=amount.index, dtype="float64")


def _as_date(value) -> Optional[date]:
    """Coerce str/datetime/Timestamp to ``date`` (None passes through)."""
    if value is None or isinstance(value, date):
        return value
    return pd.Timestamp(value).date()


def _in_clause(instruments: Optional[Iterable[str]]) -> tuple[str, dict]:
    if not instruments:
        return "", {}
    codes = sorted({str(c) for c in instruments if c})
    if not codes:
        return "", {}
    # Expanding bind params are overkill here; codes are alnum + dot only.
    safe = ", ".join(f"'{c}'" for c in codes if c.replace(".", "").replace("_", "").isalnum())
    if not safe:
        return "", {}
    return f" AND ts_code IN ({safe})", {}


_LIANBAN_RE = re.compile(r"(\d+)\s*板")

# Analyst rating → numeric score (5 best .. 1 worst). Unknown/unrated → NaN.
_RATING_SCORES: dict[str, float] = {
    "买入": 5.0,
    "强推": 5.0,
    "强烈推荐": 5.0,
    "强烈买入": 5.0,
    "首选": 5.0,
    "买入-A": 5.0,
    "买入-B": 4.5,
    "增持": 4.0,
    "推荐": 4.0,
    "优于大市": 4.0,
    "跑赢行业": 4.0,
    "跑赢大市": 4.0,
    "买进": 4.0,
    "谨慎推荐": 4.0,
    "强于大市": 4.0,
    "优于行业": 4.0,
    "增持评级": 4.0,
    "谨慎增持": 3.5,
    "中性": 3.0,
    "持有": 3.0,
    "同步大市": 3.0,
    "中性评级": 3.0,
    "持有评级": 3.0,
    "标配": 3.0,
    "市场表现": 3.0,
    "与大盘持平": 3.0,
    "观望": 3.0,
    "减持": 2.0,
    "跑输行业": 2.0,
    "弱于大市": 2.0,
    "谨慎减持": 2.0,
    "减持评级": 2.0,
    "卖出": 1.0,
    "回避": 1.0,
}


def _parse_lianban(status) -> float:
    """Parse kpl_list ``status`` into a board count: 首板→1, 3天2板→2."""
    if status is None:
        return np.nan
    text_value = str(status).strip()
    if not text_value or text_value.lower() in ("none", "nan", "null"):
        return np.nan
    if "首板" in text_value:
        return 1.0
    match = _LIANBAN_RE.search(text_value)
    if match:
        return float(match.group(1))
    match = re.search(r"(\d+)", text_value)
    return float(match.group(1)) if match else np.nan


def _rating_score(rating) -> float:
    if rating is None:
        return np.nan
    text_value = str(rating).strip()
    if not text_value or text_value.lower() in ("none", "nan", "null", "无"):
        return np.nan
    if text_value in _RATING_SCORES:
        return _RATING_SCORES[text_value]
    for key, value in (
        ("强烈推荐", 5.0),
        ("买入", 5.0),
        ("增持", 4.0),
        ("推荐", 4.0),
        ("优于", 4.0),
        ("跑赢", 4.0),
        ("强于", 4.0),
        ("中性", 3.0),
        ("持有", 3.0),
        ("减持", 2.0),
        ("跑输", 2.0),
        ("卖出", 1.0),
    ):
        if key in text_value:
            return value
    return np.nan


def _forward_window_agg(events: pd.DataFrame, agg_map: dict[str, str], window_days: int) -> pd.DataFrame:
    """Expand each event over ``[event_date, event_date + window_days)`` and aggregate."""
    value_cols = list(agg_map)
    if events.empty:
        return pd.DataFrame(columns=["instrument", "date", *value_cols])
    ev = events.sort_values("date").reset_index(drop=True)
    n = len(ev)
    codes, uniques = pd.factorize(ev["instrument"])
    idx = np.repeat(np.arange(n), window_days)
    offsets = np.tile(np.arange(window_days, dtype="int64"), n)
    dates = ev["date"].to_numpy()[idx] + pd.to_timedelta(offsets, unit="D").to_numpy()
    data: dict = {"code": codes[idx], "date": dates}
    for col in value_cols:
        data[col] = ev[col].to_numpy(dtype="float64")[idx]
    frame = pd.DataFrame(data)
    grouped = frame.groupby(["code", "date"], sort=False).agg(agg_map).reset_index()
    grouped["instrument"] = uniques[grouped["code"].to_numpy()]
    return grouped[["instrument", "date", *value_cols]]


def _forward_window_analyst(events: pd.DataFrame, window_days: int) -> pd.DataFrame:
    """Analyst coverage / mean rating / median EPS forecast over a forward window."""
    columns = ["instrument", "date", "rc_count_60d", "rc_rating_60d", "rc_eps_60d"]
    if events.empty:
        return pd.DataFrame(columns=columns)
    ev = events.sort_values("date").reset_index(drop=True)
    n = len(ev)
    codes, uniques = pd.factorize(ev["instrument"])
    idx = np.repeat(np.arange(n), window_days)
    offsets = np.tile(np.arange(window_days, dtype="int64"), n)
    dates = ev["date"].to_numpy()[idx] + pd.to_timedelta(offsets, unit="D").to_numpy()
    frame = pd.DataFrame(
        {
            "code": codes[idx],
            "date": dates,
            "rating": ev["rating"].to_numpy(dtype="float64")[idx],
            "eps": ev["eps"].to_numpy(dtype="float64")[idx],
        }
    )
    grouped = (
        frame.groupby(["code", "date"], sort=False)
        .agg(
            rc_count_60d=("rating", "size"),
            rc_rating_60d=("rating", "mean"),
            rc_eps_60d=("eps", "median"),
        )
        .reset_index()
    )
    grouped["instrument"] = uniques[grouped["code"].to_numpy()]
    return grouped[columns]


def _unlock_pressure(events: pd.DataFrame) -> pd.DataFrame:
    """Forward unlock-pressure sums: shares unlocking in the next 30/90 days.

    Each unlock event contributes to the calendar days *before* ``float_date``
    (offsets -90..-1) only from ``ann_date`` onward — the schedule is public
    once announced, and never leaks before the announcement.
    """
    columns = ["instrument", "date", "sf_unlock_30d", "sf_unlock_90d"]
    if events.empty:
        return pd.DataFrame(columns=columns)
    ev = events.dropna(subset=["date", "ann_date", "ratio"]).copy()
    ev = ev[ev["date"] > ev["ann_date"]].sort_values("date").reset_index(drop=True)
    if ev.empty:
        return pd.DataFrame(columns=columns)
    n = len(ev)
    codes, uniques = pd.factorize(ev["instrument"])
    window = 90
    idx = np.repeat(np.arange(n), window)
    offsets = np.tile(np.arange(-window, 0, dtype="int64"), n)
    dates = ev["date"].to_numpy()[idx] + pd.to_timedelta(offsets, unit="D").to_numpy()
    ann = ev["ann_date"].to_numpy()[idx]
    ratio = ev["ratio"].to_numpy(dtype="float64")[idx]
    valid = dates >= ann
    frame = pd.DataFrame(
        {
            "code": codes[idx][valid],
            "date": dates[valid],
            "sf_unlock_30d": np.where(offsets[valid] >= -30, ratio[valid], 0.0),
            "sf_unlock_90d": ratio[valid],
        }
    )
    if frame.empty:
        return pd.DataFrame(columns=columns)
    grouped = frame.groupby(["code", "date"], sort=False).sum().reset_index()
    grouped["instrument"] = uniques[grouped["code"].to_numpy()]
    return grouped[columns]


def _fetch_event_flow(
    start_date: Optional[date],
    end_date: Optional[date],
    instruments: Optional[Iterable[str]],
    price_grid: pd.DataFrame,
) -> pd.DataFrame:
    """Build dense event-flow columns (surveys / repurchase / unlock / analyst).

    Windows are calendar-day windows. Rows only exist for stock-days that have
    at least one event inside a window; the merge with daily extras zero-fills
    count/sum columns (see ``ZERO_FILL_FLOW_COLUMNS``) and leaves averages NaN.
    """
    start = _as_date(start_date)
    end = _as_date(end_date)
    # ``qlib-convert-data`` calls with no explicit range. Derive the bounds from
    # the price grid so every sub-window (including share_float, which needs
    # both bounds) is populated and we never scan the full event history.
    if price_grid is not None and not price_grid.empty:
        grid_dates = pd.to_datetime(price_grid["date"])
        if start is None:
            start = grid_dates.min().date()
        if end is None:
            end = grid_dates.max().date()
    inst_sql, _ = _in_clause(instruments)
    since = (start - timedelta(days=59)) if start else None

    def _read(sql: str, params: dict) -> pd.DataFrame:
        with connection("tushare") as conn:
            return pd.read_sql(text(sql), conn, params=params)

    frames: list[pd.DataFrame] = []

    # 1) Institutional surveys (stk_surv) — 60-day attention window.
    try:
        where = ["surv_date IS NOT NULL"]
        params: dict = {}
        if since:
            where.append("surv_date >= :since")
            params["since"] = since
        if end:
            where.append("surv_date <= :end")
            params["end"] = end
        sql = f"""
            SELECT ts_code, surv_date AS d,
                   COUNT(*) AS sv_count_60d,
                   SUM(CASE WHEN rece_mode LIKE '%特定对象%' THEN 1 ELSE 0 END) AS sv_specific_60d
            FROM stk_surv
            WHERE {" AND ".join(where)}{inst_sql}
            GROUP BY ts_code, surv_date
        """
        ev = _read(sql, params)
        if not ev.empty:
            ev = ev.rename(columns={"ts_code": "instrument"})
            ev["date"] = pd.to_datetime(ev["d"])
            frames.append(_forward_window_agg(ev, {"sv_count_60d": "sum", "sv_specific_60d": "sum"}, 60))
    except Exception as exc:
        logger.warning("[event-flow] stk_surv unavailable: %s", exc)

    # 2) Share repurchase (repurchase) — 60-day window. Tushare ``amount`` is
    # the cumulative amount repurchased so far at each announcement, so summing
    # snapshots double-counts; take the max snapshot for intensity and count
    # announcements separately.
    try:
        where = ["ann_date IS NOT NULL"]
        params = {}
        if since:
            where.append("ann_date >= :since")
            params["since"] = since
        if end:
            where.append("ann_date <= :end")
            params["end"] = end
        sql = f"""
            SELECT ts_code, ann_date AS d,
                   MAX(COALESCE(amount, 0)) AS rp_amount_60d,
                   COUNT(*) AS rp_count_60d
            FROM repurchase
            WHERE {" AND ".join(where)}{inst_sql}
            GROUP BY ts_code, ann_date
        """
        ev = _read(sql, params)
        if not ev.empty:
            ev = ev.rename(columns={"ts_code": "instrument"})
            ev["date"] = pd.to_datetime(ev["d"])
            frames.append(_forward_window_agg(ev, {"rp_amount_60d": "max", "rp_count_60d": "sum"}, 60))
    except Exception as exc:
        logger.warning("[event-flow] repurchase unavailable: %s", exc)

    # 3) Analyst reports (report_rc) — 60-day coverage / rating / EPS window.
    try:
        where = ["report_date IS NOT NULL"]
        params = {}
        if since:
            where.append("report_date >= :since")
            params["since"] = since
        if end:
            where.append("report_date <= :end")
            params["end"] = end
        sql = f"""
            SELECT ts_code, report_date AS d, rating, eps
            FROM report_rc
            WHERE {" AND ".join(where)}{inst_sql}
        """
        ev = _read(sql, params)
        if not ev.empty:
            ev = ev.rename(columns={"ts_code": "instrument"})
            ev["date"] = pd.to_datetime(ev["d"])
            ev["rating"] = ev["rating"].map(_rating_score)
            ev["eps"] = pd.to_numeric(ev["eps"], errors="coerce")
            frames.append(_forward_window_analyst(ev, 60))
    except Exception as exc:
        logger.warning("[event-flow] report_rc unavailable: %s", exc)

    # 4) Restricted-share unlock pressure (share_float) — forward 30/90 days.
    try:
        if start and end:
            float_end = end + timedelta(days=90)
            sql = f"""
                SELECT ts_code, float_date AS d, ann_date, float_ratio AS ratio
                FROM share_float
                WHERE ann_date IS NOT NULL AND float_date IS NOT NULL
                  AND ann_date <= :end
                  AND float_date > :start
                  AND float_date <= :float_end{inst_sql}
            """
            ev = _read(sql, {"start": start, "end": end, "float_end": float_end})
            if not ev.empty:
                ev = ev.rename(columns={"ts_code": "instrument"})
                ev["date"] = pd.to_datetime(ev["d"])
                ev["ann_date"] = pd.to_datetime(ev["ann_date"])
                ev["ratio"] = pd.to_numeric(ev["ratio"], errors="coerce")
                frames.append(_unlock_pressure(ev))
    except Exception as exc:
        logger.warning("[event-flow] share_float unavailable: %s", exc)

    if not frames:
        return pd.DataFrame(columns=["instrument", "date", *EVENT_FLOW_COLUMNS])

    flow = frames[0]
    for frame in frames[1:]:
        flow = flow.merge(frame, on=["instrument", "date"], how="outer")

    # Keep only real trading dates present in the daily price grid so the
    # extras frame does not grow weekend/holiday rows.
    if price_grid is not None and not price_grid.empty:
        trade_dates = pd.Index(pd.to_datetime(price_grid["date"].unique()))
        flow = flow[flow["date"].isin(trade_dates)].copy()
    for col in EVENT_FLOW_COLUMNS:
        if col not in flow.columns:
            flow[col] = np.nan
    return flow[["instrument", "date", *EVENT_FLOW_COLUMNS]].reset_index(drop=True)


def fetch_extra_daily(
    start_date: Optional[date] = None,
    end_date: Optional[date] = None,
    instruments: Optional[Iterable[str]] = None,
) -> pd.DataFrame:
    """Fetch daily extras (daily_basic / moneyflow / cyq_perf / margin /
    limit events / dragon-tiger / block trades / bak_daily / hsgt top10 /
    moneyflow_dc).

    Returns a frame with columns ``[instrument, date, *EXTRA_DAILY_COLUMNS]``
    where ``instrument`` is the tushare ``ts_code``. Any source table that
    fails or is empty simply contributes NaN columns.
    """
    params: dict = {}
    where_parts: list[str] = []
    if start_date:
        where_parts.append("trade_date >= :start")
        params["start"] = start_date
    if end_date:
        where_parts.append("trade_date <= :end")
        params["end"] = end_date
    inst_sql, inst_params = _in_clause(instruments)
    params.update(inst_params)
    where_sql = (" AND " + " AND ".join(where_parts)) if where_parts else ""
    key_sql = inst_sql

    out = pd.DataFrame()

    queries = {
        "daily_basic": f"""
            SELECT ts_code, trade_date,
                   turnover_rate AS b_turnover_rate,
                   turnover_rate_f AS b_turnover_rate_f,
                   volume_ratio AS b_volume_ratio,
                   pe_ttm AS b_pe_ttm,
                   pb AS b_pb,
                   total_mv AS b_total_mv,
                   circ_mv AS b_circ_mv
            FROM daily_basic
            WHERE 1=1 {where_sql}{key_sql}
        """,
        "moneyflow": f"""
            SELECT ts_code, trade_date,
                   net_mf AS mf_net,
                   (COALESCE(buy_large,0) + COALESCE(buy_huge,0)
                    - COALESCE(sell_large,0) - COALESCE(sell_huge,0)) AS mf_main_net,
                   (COALESCE(buy_small,0) - COALESCE(sell_small,0)) AS mf_small_net
            FROM moneyflow
            WHERE 1=1 {where_sql}{key_sql}
        """,
        "cyq_perf": f"""
            SELECT ts_code, trade_date,
                   winner_rate AS cyq_winner_rate,
                   CASE WHEN COALESCE(weight_avg, 0) > 0
                        THEN (cost_95pct - cost_5pct) / weight_avg END AS cyq_width
            FROM cyq_perf
            WHERE 1=1 {where_sql}{key_sql}
        """,
        # Margin detail: express balances/flows relative to free-float cap so
        # the factor is scale-free (rzye 元 vs circ_mv 万元 → *1e4). The base
        # filters run inside a subquery so they scope to margin_detail alone.
        "margin_detail": f"""
            SELECT m.ts_code, m.trade_date,
                   m.rzye / NULLIF(b.circ_mv * 10000, 0) AS mgn_rzye_ratio,
                   (COALESCE(m.rzmre, 0) - COALESCE(m.rzche, 0)) AS mgn_netbuy,
                   m.rqye / NULLIF(b.circ_mv * 10000, 0) AS mgn_short_ratio
            FROM (
                SELECT ts_code, trade_date, rzye, rzmre, rzche, rqye
                FROM margin_detail
                WHERE 1=1 {where_sql}{key_sql}
            ) m
            LEFT JOIN daily_basic b
                   ON m.ts_code = b.ts_code AND m.trade_date = b.trade_date
        """,
        # Limit-up/down events: consecutive limit count, seal amount and
        # intraday reopen count. ``limit`` is a MySQL keyword → backticks.
        "limit_list_d": f"""
            SELECT ts_code, trade_date,
                   CASE WHEN `limit` = 'U' THEN limit_times END AS limit_times,
                   fd_amount AS limit_fd_amount,
                   open_times AS limit_open_times
            FROM limit_list_d
            WHERE 1=1 {where_sql}{key_sql}
        """,
        # Dragon-tiger institutional net buying; one stock can appear on
        # several lists per day, aggregate to one row.
        "top_inst": f"""
            SELECT ts_code, trade_date, SUM(COALESCE(net_buy, 0)) AS inst_net_buy
            FROM top_inst
            WHERE 1=1 {where_sql}{key_sql}
            GROUP BY ts_code, trade_date
        """,
        # Block trades: average premium vs same-day close and total traded
        # amount (amount in 万元). Base filters scoped to block_trade via the
        # subquery to avoid ambiguity in the join.
        "block_trade": f"""
            SELECT b.ts_code, b.trade_date,
                   AVG(b.price / NULLIF(d.close, 0) - 1) AS bt_premium,
                   SUM(b.amount) AS bt_amount
            FROM (
                SELECT ts_code, trade_date, price, amount
                FROM block_trade
                WHERE 1=1 {where_sql}{key_sql}
            ) b
            LEFT JOIN stock_daily d
                   ON b.ts_code = d.ts_code AND b.trade_date = d.trade_date
            GROUP BY b.ts_code, b.trade_date
        """,
        # Backup daily quotes: active-buy share (tushare 内外盘), swing and
        # volume ratio.
        "bak_daily": f"""
            SELECT ts_code, trade_date,
                   selling / NULLIF(selling + buying, 0) AS bk_buy_ratio,
                   swing AS bk_swing,
                   vol_ratio AS bk_vol_ratio
            FROM bak_daily
            WHERE 1=1 {where_sql}{key_sql}
        """,
        # Northbound top-10 active stocks (both SH/SZ markets possible on the
        # same day → aggregate). net_amount is in 万元.
        "hsgt_top10": f"""
            SELECT ts_code, trade_date, SUM(COALESCE(net_amount, 0)) AS hsgt_net_buy
            FROM hsgt_top10
            WHERE 1=1 {where_sql}{key_sql}
            GROUP BY ts_code, trade_date
        """,
        # Eastmoney order-size flow: net inflow share is scale-free (vs the
        # raw amounts in the classic moneyflow table).
        "moneyflow_dc": f"""
            SELECT ts_code, trade_date, net_amount_rate AS dc_net_rate
            FROM moneyflow_dc
            WHERE 1=1 {where_sql}{key_sql}
        """,
        # Technical indicator snapshot (stk_factor_pro, all qfq-based).
        # Bounded set of long-window oscillators/trends that complement the
        # price-volume Alpha158 set.
        "stk_factor_pro": f"""
            SELECT ts_code, trade_date,
                   macd_qfq AS tf_macd,
                   macd_dif_qfq AS tf_macd_dif,
                   macd_dea_qfq AS tf_macd_dea,
                   kdj_k_qfq AS tf_kdj_k,
                   kdj_d_qfq AS tf_kdj_d,
                   rsi_qfq_6 AS tf_rsi_6,
                   rsi_qfq_12 AS tf_rsi_12,
                   rsi_qfq_24 AS tf_rsi_24,
                   (close_qfq - boll_lower_qfq)
                       / NULLIF(boll_upper_qfq - boll_lower_qfq, 0) AS tf_boll_pos,
                   (boll_upper_qfq - boll_lower_qfq)
                       / NULLIF(boll_mid_qfq, 0) AS tf_boll_width,
                   cci_qfq AS tf_cci,
                   atr_qfq / NULLIF(close_qfq, 0) AS tf_atr_pct,
                   mfi_qfq AS tf_mfi,
                   dmi_adx_qfq AS tf_dmi_adx
            FROM stk_factor_pro
            WHERE 1=1 {where_sql}{key_sql}
        """,
        # Limit-up / break-board ecology. ``status``/``tag`` are parsed in
        # pandas (连板数, 炸板 flag).
        "kpl_list": f"""
            SELECT ts_code, trade_date,
                   net_change AS kp_net_change,
                   limit_order / NULLIF(free_float, 0) AS kp_seal_ratio,
                   status AS _kp_status,
                   tag AS _kp_tag
            FROM kpl_list
            WHERE 1=1 {where_sql}{key_sql}
        """,
    }

    frames: list[pd.DataFrame] = []
    for table, query in queries.items():
        try:
            with connection("tushare") as conn:
                frame = pd.read_sql(text(query), conn, params=params)
        except Exception as exc:
            logger.warning("[extra-features] %s unavailable: %s", table, exc)
            continue
        if frame.empty:
            continue
        frame = frame.rename(columns={"ts_code": "instrument"})
        frame["date"] = pd.to_datetime(frame["trade_date"])
        frame = frame.drop(columns=["trade_date"])
        if table == "kpl_list":
            frame["kp_lianban"] = frame["_kp_status"].map(_parse_lianban)
            frame["kp_is_break"] = frame["_kp_tag"].map(lambda tag: 1.0 if str(tag or "").strip() == "炸板" else 0.0)
            frame = frame.drop(columns=["_kp_status", "_kp_tag"])
        frames.append(frame)

    if not frames:
        return out

    out = frames[0]
    for frame in frames[1:]:
        out = out.merge(frame, on=["instrument", "date"], how="outer")

    flow = _fetch_event_flow(start_date, end_date, instruments, out)
    if flow is not None and not flow.empty:
        out = out.merge(flow, on=["instrument", "date"], how="outer")
        for col in ZERO_FILL_FLOW_COLUMNS:
            if col in out.columns:
                out[col] = out[col].fillna(0.0)

    for col in EXTRA_DAILY_COLUMNS:
        if col not in out.columns:
            out[col] = np.nan
    return out.sort_values(["instrument", "date"]).reset_index(drop=True)


def fetch_financial_pit(
    start_date: Optional[date] = None,
    end_date: Optional[date] = None,
    instruments: Optional[Iterable[str]] = None,
    lookback_years: int = 4,
) -> pd.DataFrame:
    """Fetch quarterly fundamentals aligned to their *announcement* date.

    Rows without ``ann_date`` are dropped (never guess a disclosure date —
    that is what prevents look-ahead bias). Returns
    ``[instrument, date, *FINANCIAL_COLUMNS]`` where ``date`` is the
    announcement date, ready for :func:`merge_financial_pit`.
    """
    params: dict = {}
    where_parts: list[str] = ["ann_date IS NOT NULL"]
    end_date = _as_date(end_date)
    start_date = _as_date(start_date)
    if end_date:
        where_parts.append("ann_date <= :end")
        params["end"] = end_date
    if start_date:
        # Include reports announced before the window (they stay valid until
        # the next announcement), but only within a lookback horizon.
        where_parts.append("ann_date >= :pit_start")
        params["pit_start"] = start_date - timedelta(days=365 * max(1, lookback_years))
    inst_sql, inst_params = _in_clause(instruments)
    params.update(inst_params)
    where_sql = " AND " + " AND ".join(where_parts)

    fields = ", ".join(FINANCIAL_FIELD_MAP)
    query = f"""
        SELECT ts_code, ann_date, {fields}
        FROM fina_indicator
        WHERE 1=1 {where_sql}{inst_sql}
        ORDER BY ts_code, ann_date
    """
    try:
        with connection("tushare") as conn:
            frame = pd.read_sql(text(query), conn, params=params)
    except Exception as exc:
        logger.warning("[extra-features] fina_indicator unavailable: %s", exc)
        return pd.DataFrame(columns=["instrument", "date", *FINANCIAL_COLUMNS])

    if frame.empty:
        return pd.DataFrame(columns=["instrument", "date", *FINANCIAL_COLUMNS])

    frame = frame.rename(columns={"ts_code": "instrument", "ann_date": "date"})
    frame["date"] = pd.to_datetime(frame["date"])
    # The SQL selects raw tushare column names (``roe``, ``quick_ratio``, ...);
    # downstream ``attach_financial_pit`` expects the canonical ``fi_*`` names.
    frame = frame.rename(columns=FINANCIAL_FIELD_MAP)
    # Guarantee the full canonical schema even if the source omits a column.
    for col in FINANCIAL_COLUMNS:
        if col not in frame.columns:
            frame[col] = np.nan
    return frame.sort_values(["instrument", "date"]).reset_index(drop=True)


def fetch_event_pit(
    start_date: Optional[date] = None,
    end_date: Optional[date] = None,
    instruments: Optional[Iterable[str]] = None,
    lookback_years: int = 3,
) -> pd.DataFrame:
    """Fetch point-in-time *event* features (announced/dated, irregular).

    Sources (any table that fails or is empty simply contributes no columns):
      * ``stk_holdernumber`` — shareholder count + change vs previous filing
        (announced via ``ann_date``).
      * ``pledge_stat`` — share pledge ratio (dated by report ``end_date``).
      * ``forecast`` — earnings pre-announcement net-profit growth midpoint
        (``ann_date``, strictly earlier than the income statement).
      * ``express`` — earnings express bulletin diluted ROE / EPS.
      * ``stk_holdertrade`` — insider holder trades; ``change_ratio`` is a
        positive magnitude so ``in_de`` (IN/DE) supplies the sign.

    Returns ``[instrument, date, *EVENT_PIT_COLUMNS]`` where ``date`` is the
    announcement/report date, ready for :func:`attach_event_pit`.
    """
    params: dict = {}
    where_tpls: list[str] = []
    end_date = _as_date(end_date)
    start_date = _as_date(start_date)
    if end_date:
        where_tpls.append("{col} <= :end")
        params["end"] = end_date
    if start_date:
        # Keep older announcements so the asof merge has state at window start.
        where_tpls.append("{col} >= :pit_start")
        params["pit_start"] = start_date - timedelta(days=365 * max(1, lookback_years))
    inst_sql, _ = _in_clause(instruments)

    # Each entry is (date column, query template). ``{date_filter}`` is filled
    # per table because MySQL cannot reference SELECT aliases in WHERE.
    queries = {
        "stk_holdernumber": (
            "ann_date",
            f"""
            SELECT ts_code, ann_date AS dcol, holder_num AS hn_holder_num
            FROM stk_holdernumber
            WHERE ann_date IS NOT NULL {{date_filter}}{inst_sql}
        """,
        ),
        "pledge_stat": (
            "end_date",
            f"""
            SELECT ts_code, end_date AS dcol, pledge_ratio AS pl_pledge_ratio
            FROM pledge_stat
            WHERE end_date IS NOT NULL {{date_filter}}{inst_sql}
        """,
        ),
        "forecast": (
            "ann_date",
            f"""
            SELECT ts_code, ann_date AS dcol,
                   (COALESCE(p_change_min, 0) + COALESCE(p_change_max, 0)) / 2 AS fc_np_growth
            FROM forecast
            WHERE ann_date IS NOT NULL {{date_filter}}{inst_sql}
        """,
        ),
        "express": (
            "ann_date",
            f"""
            SELECT ts_code, ann_date AS dcol,
                   diluted_roe AS ex_roe, diluted_eps AS ex_eps
            FROM express
            WHERE ann_date IS NOT NULL {{date_filter}}{inst_sql}
        """,
        ),
        "stk_holdertrade": (
            "ann_date",
            f"""
            SELECT ts_code, ann_date AS dcol,
                   change_ratio * (CASE WHEN in_de = 'IN' THEN 1 ELSE -1 END) AS ht_change_ratio
            FROM stk_holdertrade
            WHERE ann_date IS NOT NULL AND change_ratio IS NOT NULL {{date_filter}}{inst_sql}
        """,
        ),
    }

    frames: list[pd.DataFrame] = []
    for table, (date_col, query_tpl) in queries.items():
        date_filter = " AND ".join(p.format(col=date_col) for p in where_tpls)
        date_sql = (" AND " + date_filter) if date_filter else ""
        query = query_tpl.format(date_filter=date_sql)
        try:
            with connection("tushare") as conn:
                frame = pd.read_sql(text(query), conn, params=params)
        except Exception as exc:
            logger.warning("[event-pit] %s unavailable: %s", table, exc)
            continue
        if frame.empty:
            continue
        frame = frame.rename(columns={"ts_code": "instrument", "dcol": "date"})
        frame["date"] = pd.to_datetime(frame["date"])
        # Shareholder-count change: pct change vs the previous filing.
        if table == "stk_holdernumber":
            frame = frame.sort_values(["instrument", "date"])
            frame["hn_holder_chg"] = frame.groupby("instrument")["hn_holder_num"].pct_change()
        frames.append(frame)

    if not frames:
        return pd.DataFrame(columns=["instrument", "date", *EVENT_PIT_COLUMNS])

    out = frames[0]
    for frame in frames[1:]:
        out = out.merge(frame, on=["instrument", "date"], how="outer")

    for col in EVENT_PIT_COLUMNS:
        if col not in out.columns:
            out[col] = np.nan
    return out.sort_values(["instrument", "date"]).reset_index(drop=True)


def attach_event_pit(price_df: pd.DataFrame, pit_df: pd.DataFrame) -> pd.DataFrame:
    """Point-in-time merge of event features onto a daily price frame.

    Same contract as :func:`attach_financial_pit`: each daily row receives the
    most recent **already announced** event for its instrument.
    """
    out = price_df.copy()
    out["date"] = pd.to_datetime(out["date"])
    if pit_df is None or pit_df.empty:
        for col in EVENT_PIT_COLUMNS:
            out[col] = np.nan
        return out

    pit = pit_df.copy()
    pit["date"] = pd.to_datetime(pit["date"])
    for col in EVENT_PIT_COLUMNS:
        if col not in pit.columns:
            pit[col] = np.nan

    left = out[["instrument", "date"]].sort_values("date").reset_index(drop=True)
    right = pit[["instrument", "date", *EVENT_PIT_COLUMNS]].sort_values("date").reset_index(drop=True)
    merged = pd.merge_asof(
        left,
        right,
        on="date",
        by="instrument",
        direction="backward",
        allow_exact_matches=True,
    )
    merged = merged.set_index(["instrument", "date"])
    out = out.set_index(["instrument", "date"])
    for col in EVENT_PIT_COLUMNS:
        out[col] = merged[col]
    return out.reset_index()


def attach_extra_daily(price_df: pd.DataFrame, extras_df: pd.DataFrame) -> pd.DataFrame:
    """Left-merge daily extras onto a price frame keyed by (instrument, date)."""
    if price_df.empty:
        return price_df
    out = price_df.copy()
    if extras_df is None or extras_df.empty:
        for col in EXTRA_DAILY_COLUMNS:
            out[col] = np.nan
        return out
    extras = extras_df.copy()
    extras["date"] = pd.to_datetime(extras["date"])
    for col in EXTRA_DAILY_COLUMNS:
        if col not in extras.columns:
            extras[col] = np.nan
    out["date"] = pd.to_datetime(out["date"])
    out = out.merge(
        extras[["instrument", "date", *EXTRA_DAILY_COLUMNS]],
        on=["instrument", "date"],
        how="left",
    )
    for col in EXTRA_DAILY_COLUMNS:
        if col not in out.columns:
            out[col] = np.nan
    return out


def attach_financial_pit(price_df: pd.DataFrame, pit_df: pd.DataFrame) -> pd.DataFrame:
    """Point-in-time merge of quarterly fundamentals onto a daily price frame.

    Each daily row receives the most recent **already announced** report for
    its instrument (``merge_asof`` backward on the announcement date). Rows
    before a stock's first announcement get NaN — never the future report.
    """
    out = price_df.copy()
    out["date"] = pd.to_datetime(out["date"])
    if pit_df is None or pit_df.empty:
        for col in FINANCIAL_COLUMNS:
            out[col] = np.nan
        return out

    pit = pit_df.copy()
    pit["date"] = pd.to_datetime(pit["date"])
    for col in FINANCIAL_COLUMNS:
        if col not in pit.columns:
            pit[col] = np.nan

    left = out[["instrument", "date"]].sort_values("date").reset_index(drop=True)
    right = pit[["instrument", "date", *FINANCIAL_COLUMNS]].sort_values("date").reset_index(drop=True)
    merged = pd.merge_asof(
        left,
        right,
        on="date",
        by="instrument",
        direction="backward",
        allow_exact_matches=True,
    )
    merged = merged.set_index(["instrument", "date"])
    out = out.set_index(["instrument", "date"])
    for col in FINANCIAL_COLUMNS:
        out[col] = merged[col]
    return out.reset_index()
