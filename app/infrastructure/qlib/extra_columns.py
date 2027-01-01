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
    # Backup daily quotes (bak_daily): order-flow imbalance and intraday shape.
    "bk_buy_ratio",     # 内盘占比 selling/(selling+buying)；高=主动卖压
    "bk_swing",         # 日内振幅 (%)
    "bk_vol_ratio",     # 量比
    # Northbound top-10 active trades (hsgt_top10).
    "hsgt_net_buy",     # 北向净买入合计 (万元；仅上榜个股，其余 NaN)
    # Eastmoney order-size flow (moneyflow_dc, ~2026-06 onwards).
    "dc_net_rate",      # 大单净流入占比 (%，规模无关)
]

# Point-in-time event columns (announced/dated, merged by announcement date
# via merge_asof so no future data leaks backward).
EVENT_PIT_COLUMNS: list[str] = [
    "hn_holder_num",    # 股东户数 (stk_holdernumber, ann_date)
    "hn_holder_chg",    # 较上次公告的户数变化率
    "pl_pledge_ratio",  # 股权质押比例 (pledge_stat, end_date)
    "fc_np_growth",     # 业绩预告净利润增速中值% (forecast, ann_date)
    "ex_roe",           # 业绩快报摊薄 ROE% (express, ann_date)
    "ex_eps",           # 业绩快报摊薄 EPS (express, ann_date)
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
    ]
)

ALL_EXTRA_COLUMNS: list[str] = [
    "vwap",
    *EXTRA_DAILY_COLUMNS,
    *FINANCIAL_COLUMNS,
    *EVENT_PIT_COLUMNS,
]
