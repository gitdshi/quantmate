"""Canonical column-name constants for the extended (non price-volume) schema.

Kept dependency-free (no pandas / sqlalchemy / db imports) so that lightweight
consumers — notably the RD-Agent sidecar seeding its ``daily_pv.h5`` schema
sample (see ``app/rdagent/service.py``) — can import the column lists without
pulling in database machinery. ``extra_features.py`` re-exports everything so
existing imports keep working.
"""

from __future__ import annotations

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
    "mgn_rzye_ratio",  # 融资余额 / 流通市值
    "mgn_netbuy",  # 融资净买入 (rzmre - rzche, 元)
    "mgn_short_ratio",  # 融券余额 / 流通市值
    # Limit-up/down events (limit_list_d). Sparse: only on event days,
    # missing days become NaN (absence == no limit event that day).
    "limit_times",  # 连板数 (涨停日 >0)
    "limit_fd_amount",  # 封单资金 (万元)
    "limit_open_times",  # 开板次数
    # Dragon-tiger list institutional net buying (top_inst, 元; event days).
    "inst_net_buy",
    # Block trades (block_trade joined to stock_daily close).
    "bt_premium",  # 成交均价相对当日收盘的折溢价 (负=折价)
    "bt_amount",  # 大宗成交额合计 (万元)
    # Backup daily quotes (bak_daily): order-flow imbalance and intraday shape.
    "bk_buy_ratio",  # 内盘占比 selling/(selling+buying)；高=主动卖压
    "bk_swing",  # 日内振幅 (%)
    "bk_vol_ratio",  # 量比
    # Northbound top-10 active trades (hsgt_top10).
    "hsgt_net_buy",  # 北向净买入合计 (万元；仅上榜个股，其余 NaN)
    # Eastmoney order-size flow (moneyflow_dc, ~2026-06 onwards).
    "dc_net_rate",  # 大单净流入占比 (%，规模无关)
    # Daily technical indicator snapshot (stk_factor_pro, qfq series).
    # Pre-computed long-window oscillators/trends that would otherwise need
    # deep rolling windows in factor expressions.
    "tf_macd",  # MACD 柱 (macd_qfq)
    "tf_macd_dif",  # MACD DIF
    "tf_macd_dea",  # MACD DEA
    "tf_kdj_k",  # KDJ K
    "tf_kdj_d",  # KDJ D
    "tf_rsi_6",  # RSI 6
    "tf_rsi_12",  # RSI 12
    "tf_rsi_24",  # RSI 24
    "tf_boll_pos",  # (close - boll_lower) / (boll_upper - boll_lower)
    "tf_boll_width",  # (boll_upper - boll_lower) / boll_mid
    "tf_cci",  # CCI
    "tf_atr_pct",  # ATR / close
    "tf_mfi",  # Money Flow Index
    "tf_dmi_adx",  # DMI ADX (trend strength)
    # Limit-up / break-board ecology (kpl_list). Sparse: NaN unless the stock
    # appears on that day's limit/break list.
    "kp_net_change",  # 主力净额 (元)
    "kp_seal_ratio",  # 封单额 / 实际流通市值
    "kp_lianban",  # 连板数 (首板=1；N天M板取 M)
    "kp_is_break",  # 炸板=1，其余上榜类型=0
    # Event-flow dense features (computed from tushare events, zero-filled
    # when the stock has no event inside the rolling window):
    "sv_count_60d",  # 机构调研记录数 (past 60 calendar days)
    "sv_specific_60d",  # 其中“特定对象调研”记录数
    "rp_amount_60d",  # 回购金额合计 (元, past 60 calendar days)
    "rp_count_60d",  # 回购公告条数 (past 60 calendar days)
    "sf_unlock_30d",  # 未来 30 天限售解禁比例合计 (%)
    "sf_unlock_90d",  # 未来 90 天限售解禁比例合计 (%)
    "rc_count_60d",  # 分析师研报篇数 (past 60 calendar days)
    "rc_rating_60d",  # 研报评级均值 (5=买入 .. 1=卖出; NaN when uncovered)
    "rc_eps_60d",  # 研报 EPS 预测中位数 (NaN when uncovered)
]

# Event-flow columns are dense daily features assembled in pandas from event
# tables rather than by a direct SQL join in fetch_extra_daily.
EVENT_FLOW_COLUMNS: list[str] = [
    "sv_count_60d",
    "sv_specific_60d",
    "rp_amount_60d",
    "rp_count_60d",
    "sf_unlock_30d",
    "sf_unlock_90d",
    "rc_count_60d",
    "rc_rating_60d",
    "rc_eps_60d",
]

# Flow columns where "no event in window" means a real zero rather than
# missing data (counts/sums). Averages stay NaN when uncovered.
ZERO_FILL_FLOW_COLUMNS: frozenset[str] = frozenset(
    [
        "sv_count_60d",
        "sv_specific_60d",
        "rp_amount_60d",
        "rp_count_60d",
        "sf_unlock_30d",
        "sf_unlock_90d",
        "rc_count_60d",
    ]
)

KPL_SPARSE_COLUMNS: frozenset[str] = frozenset(["kp_net_change", "kp_seal_ratio", "kp_lianban", "kp_is_break"])

# Point-in-time event columns (announced/dated, merged by announcement date
# via merge_asof so no future data leaks backward).
EVENT_PIT_COLUMNS: list[str] = [
    "hn_holder_num",  # 股东户数 (stk_holdernumber, ann_date)
    "hn_holder_chg",  # 较上次公告的户数变化率
    "pl_pledge_ratio",  # 股权质押比例 (pledge_stat, end_date)
    "fc_np_growth",  # 业绩预告净利润增速中值% (forecast, ann_date)
    "ex_roe",  # 业绩快报摊薄 ROE% (express, ann_date)
    "ex_eps",  # 业绩快报摊薄 EPS (express, ann_date)
    "ht_change_ratio",  # 董监高增减持比例 (IN=+, DE=-；stk_holdertrade, ann_date)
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
    # Batch 3: quality / turnover / per-share fields (same fina_indicator,
    # point-in-time by ann_date).
    "quick_ratio": "fi_quick_ratio",
    "cash_ratio": "fi_cash_ratio",
    "assets_turn": "fi_assets_turn",
    "ar_turn": "fi_ar_turn",
    "roe_waa": "fi_roe_waa",
    "npta": "fi_npta",
    "roe_yoy": "fi_roe_yoy",
    "eps": "fi_eps",
    "profit_dedt": "fi_profit_dedt",
    "undist_profit_ps": "fi_undist_profit_ps",
}
FINANCIAL_COLUMNS: list[str] = list(FINANCIAL_FIELD_MAP.values())

# Sparse columns: present only on announcement/event days; missing days are
# NaN (absence == no event). Mirrors the point-in-time attach semantics.
SPARSE_PIT_COLUMNS: frozenset[str] = frozenset(
    [
        *EVENT_PIT_COLUMNS,
        "limit_times",
        "limit_fd_amount",
        "limit_open_times",
        "inst_net_buy",
        "bt_premium",
        "bt_amount",
        "hsgt_net_buy",
        *KPL_SPARSE_COLUMNS,
    ]
)

ALL_EXTRA_COLUMNS: list[str] = [
    "vwap",
    *EXTRA_DAILY_COLUMNS,
    *FINANCIAL_COLUMNS,
    *EVENT_PIT_COLUMNS,
]
