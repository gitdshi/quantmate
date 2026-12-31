"""Core/satellite capital allocation with market-regime risk budget (SPEC-V3-003).

The autopilot does not need to bet 100% of the account on one newly selected
factor mix. Capital is split into:

* **core**      — factors already in ``production`` (live track record) or,
  when nothing is in production yet, the whole selected mix;
* **satellite** — factors still on ``probation`` / ``candidate``.

The core/satellite split and the deployable capital are scaled by the detected
market regime (``risk_on`` / ``neutral`` / ``risk_off``) using a simple,
deterministic trend + volatility rule on the benchmark index. All rules are
pure functions; the benchmark lookup is a best-effort DB helper.
"""

from __future__ import annotations

import logging
import math
from typing import Any, Dict, Iterable, List

from sqlalchemy import text

from app.infrastructure.db.connections import connection

logger = logging.getLogger(__name__)

# regime -> (core_pct, satellite_pct, cash_buffer_pct)
REGIME_BUDGETS: Dict[str, tuple[float, float, float]] = {
    "risk_on": (0.60, 0.35, 0.05),
    "neutral": (0.70, 0.25, 0.05),
    "risk_off": (0.85, 0.10, 0.05),
}


def classify_market_regime(
    closes: List[float],
    *,
    short_window: int = 20,
    long_window: int = 60,
    high_vol_pct: float = 30.0,
) -> Dict[str, Any]:
    """Classify regime from a benchmark close series (oldest → newest).

    Rules (deterministic):
      * ``risk_off`` when close < MA60 and MA20 < MA60, or 20d annualised
        volatility >= ``high_vol_pct``;
      * ``risk_on`` when close > MA60 and MA20 >= MA60 and volatility below
        the high-vol threshold;
      * ``neutral`` otherwise / insufficient data.
    """
    clean = []
    for c in closes or []:
        try:
            v = float(c)
        except (TypeError, ValueError):
            continue
        if math.isfinite(v) and v > 0:
            clean.append(v)

    if len(clean) < long_window:
        return {
            "regime": "neutral",
            "reason": f"insufficient benchmark history ({len(clean)} < {long_window})",
            "close": clean[-1] if clean else None,
            "ma_short": None,
            "ma_long": None,
            "volatility_pct": None,
        }

    last = clean[-1]
    ma_short = sum(clean[-short_window:]) / short_window
    ma_long = sum(clean[-long_window:]) / long_window

    rets = [clean[i] / clean[i - 1] - 1.0 for i in range(1, len(clean)) if clean[i - 1] > 0]
    recent = rets[-short_window:]
    vol_pct = None
    if len(recent) >= 2:
        mean = sum(recent) / len(recent)
        var = sum((r - mean) ** 2 for r in recent) / len(recent)
        vol_pct = round(math.sqrt(var) * math.sqrt(252) * 100.0, 2)

    if (vol_pct is not None and vol_pct >= high_vol_pct) or (last < ma_long and ma_short < ma_long):
        regime = "risk_off"
    elif last > ma_long and ma_short >= ma_long:
        regime = "risk_on"
    else:
        regime = "neutral"

    return {
        "regime": regime,
        "reason": "trend/volatility rule",
        "close": round(last, 4),
        "ma_short": round(ma_short, 4),
        "ma_long": round(ma_long, 4),
        "volatility_pct": vol_pct,
    }


def capital_budget(total_capital: float, regime: Dict[str, Any] | str) -> Dict[str, Any]:
    """Deployable capital split for a regime and an account capital base."""
    name = regime if isinstance(regime, str) else str((regime or {}).get("regime") or "neutral")
    if name not in REGIME_BUDGETS:
        name = "neutral"
    core_pct, satellite_pct, cash_pct = REGIME_BUDGETS[name]
    try:
        total = max(0.0, float(total_capital or 0.0))
    except (TypeError, ValueError):
        total = 0.0
    return {
        "regime": name,
        "total_capital": round(total, 2),
        "core_pct": core_pct,
        "satellite_pct": satellite_pct,
        "cash_pct": cash_pct,
        "core_capital": round(total * core_pct, 2),
        "satellite_capital": round(total * satellite_pct, 2),
        "cash_capital": round(total * cash_pct, 2),
        "deployable_capital": round(total * (core_pct + satellite_pct), 2),
    }


def split_core_satellite(
    factors: List[Dict[str, Any]],
    *,
    production_names: Iterable[str],
    total_capital: float,
    regime: Dict[str, Any] | str,
) -> Dict[str, Any]:
    """Split selected factors into core (production) / satellite buckets.

    Each factor's weight is renormalised inside its bucket; the returned
    ``capital`` is the amount allocated to that factor. When no selected
    factor is in production, the whole selected mix is treated as core (the
    only strategy there is) so capital is not left idle.
    """
    production = {str(n) for n in (production_names or []) if n}
    budget = capital_budget(total_capital, regime)

    selected = [
        {
            "name": str(f.get("name") or f.get("factor_name") or ""),
            "expression": f.get("expression") or f.get("name"),
            "direction": f.get("direction", 1.0),
            "weight": float(f.get("weight", 1.0) or 1.0),
            "ic_mean": f.get("ic_mean"),
            "ic_ir": f.get("ic_ir", f.get("rank_ir")),
        }
        for f in (factors or [])
        if (f.get("name") or f.get("factor_name"))
    ]

    core = [f for f in selected if f["name"] in production]
    satellite = [f for f in selected if f["name"] not in production]
    fallback_all_core = False
    if not core and selected:
        core, satellite = selected, []
        fallback_all_core = True

    core_budget = sum(f["weight"] for f in core) or 0.0
    sat_budget = sum(f["weight"] for f in satellite) or 0.0
    (core_share, sat_share, cash_share) = (
        (1.0, 0.0, 0.0)
        if fallback_all_core
        else (budget["core_pct"], budget["satellite_pct"], budget["cash_pct"])
    )

    out_factors: List[Dict[str, Any]] = []
    for bucket, items, bucket_weight, bucket_share in (
        ("core", core, core_budget, core_share),
        ("satellite", satellite, sat_budget, sat_share),
    ):
        for f in items:
            norm = (f["weight"] / bucket_weight) if bucket_weight > 0 else (1.0 / len(items))
            allocation_pct = round(bucket_share * norm, 4)
            out_factors.append(
                {
                    **f,
                    "bucket": bucket,
                    "allocation_pct": allocation_pct,
                    "capital": round(budget["total_capital"] * allocation_pct, 2),
                }
            )

    return {
        **budget,
        "core_pct": round(core_share, 4),
        "satellite_pct": round(sat_share, 4),
        "cash_pct": round(cash_share, 4),
        "core_capital": round(budget["total_capital"] * core_share, 2),
        "satellite_capital": round(budget["total_capital"] * sat_share, 2),
        "cash_capital": round(budget["total_capital"] * cash_share, 2),
        "deployable_capital": round(budget["total_capital"] * (core_share + sat_share), 2),
        "core_factor_count": len(core),
        "satellite_factor_count": len(satellite),
        "core_fallback": fallback_all_core,
        "factors": out_factors,
    }


def benchmark_closes(benchmark: str = "000300.SH", days: int = 120) -> List[float]:
    """Latest ``days`` closes for a benchmark index from ``index_daily``.

    The index table lives in the market-data schemas (``tushare`` for the
    primary Tushare ingest, ``akshare`` as fallback), never in ``quantmate``.
    """
    closes: List[float] = []
    for db in ("tushare", "akshare"):
        try:
            with connection(db) as conn:
                rows = conn.execute(
                    text(
                        "SELECT close FROM index_daily WHERE index_code = :code "
                        "ORDER BY trade_date DESC LIMIT :d"
                    ),
                    {"code": benchmark, "d": max(1, int(days))},
                ).fetchall()
            closes = [float(r.close) for r in rows if r.close is not None]
            if closes:
                break
        except Exception:
            logger.debug("[autopilot] benchmark closes unavailable in %s", db, exc_info=True)
    closes.reverse()
    return closes


def current_market_regime(benchmark: str = "000300.SH") -> Dict[str, Any]:
    """Best-effort current regime from the benchmark index."""
    closes = benchmark_closes(benchmark)
    result = classify_market_regime(closes)
    result["benchmark"] = benchmark
    return result


def current_allocation(
    factors: List[Dict[str, Any]],
    production_names: Iterable[str],
    total_capital: float,
    benchmark: str = "000300.SH",
) -> Dict[str, Any]:
    """Convenience: regime lookup + core/satellite split for the live selection."""
    regime = current_market_regime(benchmark)
    allocation = split_core_satellite(
        factors,
        production_names=production_names,
        total_capital=total_capital,
        regime=regime,
    )
    allocation["regime_detail"] = regime
    return allocation
