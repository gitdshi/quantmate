"""Extra daily + point-in-time features from tushare for factor computation.

Extends the price-volume world (``stock_daily`` + ``adj_factor``) with:

* ``daily_basic``    — valuation / liquidity (turnover, PE/PB, market caps)
* ``moneyflow``      — order-size net inflows (small / main / total)
* ``cyq_perf``       — chip distribution (winner rate, cost width)
* ``margin_detail``  — margin balances/flows relative to free-float cap
* ``limit_list_d``   — limit-up/down events (streaks, seal amount, reopens)
* ``top_inst``       — dragon-tiger institutional net buying
* ``block_trade``    — block-trade premium vs same-day close and volume
* ``fina_indicator`` — quarterly fundamentals, **point-in-time** aligned by
  announcement date (``ann_date``) so no future data leaks backward.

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
from datetime import date, timedelta
from typing import Iterable, Optional

import numpy as np
import pandas as pd
from sqlalchemy import text

from app.infrastructure.db.connections import connection

logger = logging.getLogger(__name__)

# Canonical extra columns produced by ``fetch_extra_daily`` (excluding vwap,
# which is computed from the price frame itself).
EXTRA_DAILY_COLUMNS: list[str] = [
    "b_turnover_rate",
    "b_turnover_rate_f",
    "b_volume_ratio",
    "b_pe_ttm",
    "b_pb",
    "b_total_mv",
    "b_circ_mv",
    "mf_net",
    "mf_main_net",
    "mf_small_net",
    "cyq_winner_rate",
    "cyq_width",
    # Margin trading (margin_detail, joined to daily_basic for market cap):
    # leverage / sentiment factors.
    "mgn_rzye_ratio",   # 融资余额 / 流通市值
    "mgn_netbuy",       # 融资净买入 (rzmre - rzche, 元)
    "mgn_short_ratio",  # 融券余额 / 流通市值
    # Limit-up/down events (limit_list_d). Sparse: only on event days,
    # missing days become NaN (absence == no limit event that day).
    "limit_times",      # 连板数 (涨停日 >0)
    "limit_fd_amount",  # 封单资金 (万元)
    "limit_open_times", # 开板次数
    # Dragon-tiger list institutional net buying (top_inst, 元; event days).
    "inst_net_buy",
    # Block trades (block_trade joined to stock_daily close).
    "bt_premium",       # 成交均价相对当日收盘的折溢价 (负=折价)
    "bt_amount",        # 大宗成交额合计 (万元)
]

# Point-in-time financial columns (announced quarterly).
FINANCIAL_FIELD_MAP: dict[str, str] = {
    "roe": "fi_roe",
    "roa": "fi_roa",
    "gross_margin": "fi_gm",
    "current_ratio": "fi_cr",
    "debt_to_assets": "fi_d2a",
    "netprofit_yoy": "fi_np_yoy",
    "or_yoy": "fi_or_yoy",
}
FINANCIAL_COLUMNS: list[str] = list(FINANCIAL_FIELD_MAP.values())

ALL_EXTRA_COLUMNS: list[str] = ["vwap", *EXTRA_DAILY_COLUMNS, *FINANCIAL_COLUMNS]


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


def fetch_extra_daily(
    start_date: Optional[date] = None,
    end_date: Optional[date] = None,
    instruments: Optional[Iterable[str]] = None,
) -> pd.DataFrame:
    """Fetch daily extras (daily_basic / moneyflow / cyq_perf / margin /
    limit events / dragon-tiger / block trades).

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
                   turnover_rate, turnover_rate_f, volume_ratio,
                   pe_ttm, pb, total_mv, circ_mv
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
        frames.append(frame)

    if not frames:
        return out

    out = frames[0]
    for frame in frames[1:]:
        out = out.merge(frame, on=["instrument", "date"], how="outer")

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
    return frame.sort_values(["instrument", "date"]).reset_index(drop=True)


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
