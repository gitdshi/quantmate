"""Feature Descriptor — generate structured descriptions of available data for LLM prompting.

Produces YAML/dict summaries that RD-Agent's hypothesis generator can consume
to know which data fields exist and what they represent.
"""

from __future__ import annotations

import logging
from typing import Any

from app.domains.factors.data_catalog import get_catalog_summary
from app.infrastructure.qlib.extra_columns import (
    EVENT_PIT_COLUMNS,
    EXTRA_DAILY_COLUMNS,
    FINANCIAL_COLUMNS,
)

logger = logging.getLogger(__name__)

_PROMPT_CONTEXT_FIELD_SAMPLE_LIMIT = 8

_SEED_PRICE_VOLUME_COLUMNS: tuple[str, ...] = ("$open", "$high", "$low", "$close", "$volume", "$vwap")


def _prefix_columns(columns: list[str], *prefixes: str) -> list[str]:
    return [c for c in columns if c.startswith(prefixes)]


def _seed_field_groups() -> list[tuple[str, str, list[str]]]:
    """Group the columns actually present in the RD-Agent seed frame.

    The groups mirror ``app.rdagent.service._build_seed_factor_frame`` so the
    LLM prompt never advertises fields that are absent from ``daily_pv.h5``.
    """
    groups: list[tuple[str, str, list[str]]] = [
        (
            "Price and volume",
            "Daily OHLCV and VWAP for the instrument.",
            list(_SEED_PRICE_VOLUME_COLUMNS),
        ),
        (
            "Valuation and liquidity (daily_basic)",
            "Turnover rate, volume ratio, PE/PB and total/circulating market cap.",
            _prefix_columns(EXTRA_DAILY_COLUMNS, "b_"),
        ),
        (
            "Money flow and northbound",
            "Net money flow by order size, large-order net inflow ratio, northbound top-10 net buy.",
            _prefix_columns(EXTRA_DAILY_COLUMNS, "mf_", "dc_", "hsgt_"),
        ),
        (
            "Margin and chip distribution",
            "Margin financing balance ratio, net margin buy, short balance ratio, chip winner rate/width.",
            _prefix_columns(EXTRA_DAILY_COLUMNS, "mgn_", "cyq_"),
        ),
        (
            "Limit-up ecology and major trades",
            "Limit-up/down events and seal amount, kpl limit-up list (consecutive boards, seal ratio, break board), "
            "dragon-tiger institutional net buy, block trade premium/amount. Sparse: NaN unless on an event day.",
            _prefix_columns(EXTRA_DAILY_COLUMNS, "limit_", "kp_", "inst_", "bt_"),
        ),
        (
            "Intraday microstructure (bak_daily)",
            "Inner/outer volume ratio (sell pressure), intraday swing, volume ratio.",
            _prefix_columns(EXTRA_DAILY_COLUMNS, "bk_"),
        ),
        (
            "Technical indicators (stk_factor_pro, qfq)",
            "Pre-computed daily MACD/KDJ/RSI/Bollinger/CCI/ATR/MFI/DMI; usable directly without long rolling windows.",
            _prefix_columns(EXTRA_DAILY_COLUMNS, "tf_"),
        ),
        (
            "Event-flow windows (60-day past / 30-90 day forward, zero-filled when no event)",
            "Institutional survey counts, buyback amount/count, upcoming share-unlock pressure (%), "
            "analyst report count, mean rating (5=buy..1=sell) and median EPS forecast.",
            _prefix_columns(EXTRA_DAILY_COLUMNS, "sv_", "rp_", "sf_", "rc_"),
        ),
        (
            "Point-in-time fundamentals (fina_indicator, quarterly by announcement date)",
            "ROE/ROA/gross margin, current/quick/cash ratio, debt ratio, asset/inventory/AR turnover, "
            "ROE_WAA, net profit margin, YoY growth, EPS, deducted net profit, undistributed profit per share; "
            "forward-filled between announcements.",
            list(FINANCIAL_COLUMNS),
        ),
        (
            "Ownership, pledge and earnings events (PIT, sparse)",
            "Holder count and change, pledge ratio, forecast profit growth, express ROE/EPS, insider trade ratio. "
            "NaN unless announced.",
            list(EVENT_PIT_COLUMNS),
        ),
    ]
    return groups

# Human-readable descriptions for each category
_CATEGORY_DESCRIPTIONS: dict[str, str] = {
    "price": "Stock price data including open, high, low, close, pre_close, and price change metrics",
    "volume": "Trading volume and turnover data including vol, amount, turnover_rate",
    "fundamental": "Valuation metrics including PE, PB, PS ratios and market capitalization",
    "flow": "Money flow data segmented by trader size (small/medium/large/extra-large)",
    "margin": "Margin trading data including financing balance, buy, repay, and securities lending",
    "dividend": "Dividend and bonus data including cash dividends and stock dividends",
    "technical": "Technical indicators and adjustment factors",
    "other": "Other numeric fields not classified into standard categories",
}


def build_feature_descriptor(
    include_descriptions: bool = True,
) -> dict[str, Any]:
    """Build a structured feature descriptor for LLM consumption.

    Returns a dict suitable for YAML serialization or direct inclusion
    in LLM prompts describing the factor mining feature space.
    """
    summary = get_catalog_summary()
    categories = summary.get("categories", {})

    descriptor: dict[str, Any] = {
        "available_features": {},
        "total_fields": summary.get("total_fields", 0),
        "sources": summary.get("sources", []),
    }

    for cat_name, fields in sorted(categories.items()):
        entry: dict[str, Any] = {"fields": sorted(fields), "count": len(fields)}
        if include_descriptions and cat_name in _CATEGORY_DESCRIPTIONS:
            entry["description"] = _CATEGORY_DESCRIPTIONS[cat_name]
        descriptor["available_features"][cat_name] = entry

    return descriptor


def build_prompt_context() -> str:
    """Build a natural-language context string for inclusion in LLM prompts.

    Returns a multi-line string describing available data fields.
    """
    desc = build_feature_descriptor(include_descriptions=True)
    lines = [
        "Available data fields for factor mining:",
        "Use the category counts as the full inventory. Sample fields below are representative only.",
        "",
    ]

    features = desc.get("available_features", {})
    for cat_name, info in sorted(features.items()):
        fields = info.get("fields", [])
        description = info.get("description", "")
        sample_fields = fields[:_PROMPT_CONTEXT_FIELD_SAMPLE_LIMIT]
        omitted_count = max(len(fields) - len(sample_fields), 0)

        lines.append(f"  {cat_name} ({len(fields)} fields)")
        if description:
            lines.append(f"    Description: {description}")
        if sample_fields:
            lines.append(f"    Sample fields: {', '.join(sample_fields)}")
        if omitted_count:
            lines.append(f"    Additional fields omitted from prompt: {omitted_count}")
        lines.append("")

    total = desc.get("total_fields", 0)
    sources = desc.get("sources", [])
    lines.append(f"Total: {total} numeric fields from {', '.join(sources)}")

    return "\n".join(lines)


def build_seed_prompt_context() -> str:
    """Describe the exact column schema of the RD-Agent seed frame.

    RD-Agent's hypothesis generator reads ``data_description.txt`` and then
    writes factor code that reads ``daily_pv.h5``. Describing the real seed
    columns (price-volume + extended daily + fundamentals + event PIT) lets
    the LLM reference fields like ``tf_macd`` or ``sf_unlock_90d`` directly,
    instead of seeing a much larger catalog summary where those columns are
    hidden among hundreds of omitted samples.
    """
    groups = _seed_field_groups()
    total = sum(len(columns) for _, _, columns in groups)

    lines = [
        "Available columns in the factor-mining input dataset:",
        f"daily_pv.h5 (key='data') has {total} numeric columns. "
        "Every column listed below exists in the dataframe and can be referenced directly as a pandas "
        "column by its exact name. No other input data is available.",
        "",
    ]

    for title, description, columns in groups:
        lines.append(f"{title} ({len(columns)} fields)")
        if description:
            lines.append(f"  Description: {description}")
        lines.append(f"  Columns: {', '.join(columns)}")
        lines.append("")

    lines.append(
        "Data caveats: columns from limit-up lists (kp_*), limit/block-trade/dragon-tiger/hsgt events, "
        "the ownership/pledge/earnings-event block are NaN on days without an event; "
        "event-flow count/sum columns are 0 when no event occurred. Factor code must handle NaN "
        "without producing an all-NaN series (for example fillna(0) for count-like fields or "
        "winsorising/standardising defensively)."
    )
    return "\n".join(lines)
