"""Autopilot decision engine.

Two pure rule sets:
  - research side: select factors + direction + weight from candidate metrics
  - trading side: map live paper performance to an action (continue/reduce/stop/weight)

The engine is pure (no DB writes); persistence is the caller's responsibility.
"""

from __future__ import annotations

import math
from typing import Any, Dict, List, Optional

from app.domains.autopilot.policies import Policies


# ── Research side: factor selection ───────────────────────────────────────


def _num(value: Any, default: float = 0.0) -> float:
    try:
        if value is None:
            return default
        f = float(value)
        return f if math.isfinite(f) else default
    except (TypeError, ValueError):
        return default


def _factor_metric(candidate: Dict[str, Any]) -> Dict[str, float]:
    name = (
        candidate.get("factor_name")
        or candidate.get("name")
        or candidate.get("expression")
        or "unknown"
    )
    ic_mean = _num(candidate.get("ic_mean"))
    ic_ir = _num(candidate.get("ic_ir")) or _num(candidate.get("rank_ir"))
    rank_ir = _num(candidate.get("rank_ir")) or ic_ir
    turnover = _num(candidate.get("turnover"))
    corr = _num(candidate.get("corr"), default=0.0) if candidate.get("corr") is not None else None
    return {
        "name": str(name),
        "ic_mean": ic_mean,
        "ic_ir": ic_ir,
        "rank_ir": rank_ir,
        "turnover": turnover,
        "corr": corr if corr is not None else 0.0,
        "has_corr": corr is not None,
    }


def select_factors(
    candidates: List[Dict[str, Any]],
    policies: Policies,
    previous_factors: Optional[List[str]] = None,
    excluded_factors: Optional[Dict[str, str]] = None,
) -> Dict[str, Any]:
    """Select factors from candidate metrics (research-side decision).

    ``excluded_factors`` maps factor name → reason, produced by trading-side
    feedback (live IC decay / stop decisions) and consumed here so the loop
    actually learns from live results (SPEC-V2-007).

    Returns ``{"factors": [...], "rejected": [...]}`` where each factor entry has
    ``name/direction/weight/ic_mean/ic_ir``.
    """
    previous = set(previous_factors or [])
    excluded = excluded_factors or {}

    # 1. Filter by live feedback, IC/IR thresholds and turnover cap.
    passed: List[Dict[str, Any]] = []
    rejected: List[Dict[str, str]] = []
    for c in candidates:
        m = _factor_metric(c)
        if m["name"] in excluded:
            rejected.append({"name": m["name"], "reason": f"live feedback: {excluded[m['name']]}"})
            continue
        if abs(m["rank_ir"]) < policies.ir_threshold:
            rejected.append({"name": m["name"], "reason": "rank_ir below threshold"})
            continue
        if abs(m["ic_mean"]) < policies.ic_threshold:
            rejected.append({"name": m["name"], "reason": "ic_mean below threshold"})
            continue
        if m["turnover"] >= policies.turnover_cap:
            rejected.append({"name": m["name"], "reason": "turnover above cap"})
            continue
        passed.append({**c, "_m": m})

    # 2. Correlation dedup: keep higher |IC| within correlated pairs.
    if policies.corr_threshold > 0:
        selected: List[Dict[str, Any]] = []
        for c in sorted(passed, key=lambda x: abs(x["_m"]["ic_mean"]), reverse=True):
            dup = False
            for s in selected:
                if s["_m"].get("has_corr") and abs(_corr_between(c, s)) > policies.corr_threshold:
                    dup = True
                    break
            if dup:
                rejected.append({"name": c["_m"]["name"], "reason": "correlated with higher-IC factor"})
            else:
                selected.append(c)
    else:
        selected = passed

    # 3. Direction + stability weighting.
    factors: List[Dict[str, Any]] = []
    for c in selected:
        m = c["_m"]
        direction = 1.0 if m["ic_mean"] >= 0 else -1.0
        weight = 1.5 if m["name"] in previous else 1.0
        factors.append(
            {
                "name": m["name"],
                "expression": c.get("expression") or m["name"],
                "direction": direction,
                "weight": weight,
                "ic_mean": m["ic_mean"],
                "ic_ir": m["ic_ir"],
                "rank_ir": m["rank_ir"],
            }
        )

    # 4. Rank and normalize weights, take top N.
    factors.sort(key=lambda f: (abs(f["ic_ir"]), f["weight"]), reverse=True)
    factors = factors[: policies.top_n_factor]
    total_weight = sum(f["weight"] for f in factors) or 1.0
    for f in factors:
        f["weight"] = round(f["weight"] / total_weight, 4)

    return {"factors": factors, "rejected": rejected}


def _corr_between(a: Dict[str, Any], b: Dict[str, Any]) -> float:
    # Correlation is precomputed on candidates; without a shared metric, treat
    # non-provided correlation as 0 (no dedup).
    if not a["_m"].get("has_corr") or not b["_m"].get("has_corr"):
        return 0.0
    # Candidates from the same mining run may carry pairwise corr as 'corr' only
    # for the representative factor; fall back to 0 unless explicit.
    pair_corr = a.get("_pair_corr", {}).get(b["_m"]["name"], 0.0)
    return float(pair_corr or 0.0)


# ── Trading side: performance evaluation ──────────────────────────────────


def evaluate_performance(
    analytics: Dict[str, Any],
    policies: Policies,
    history: Optional[List[Dict[str, Any]]] = None,
) -> Dict[str, Any]:
    """Map live deployment performance to a strategy action.

    ``analytics`` is deployment-scoped (see attribution.deployment_analytics):
    metrics computed since the deployment's own start date, never account-level
    cumulative history. Every action carries a ``thresholds`` snapshot so the
    decision record is self-explanatory (SPEC-V2-003 / SPEC-V2-004).

    Rule order:
      0. no active deployment or too few observation days → continue (hold)
      1. drawdown stop / daily-loss stop
      2. sharpe below floor for N consecutive days → reduce + feedback
      3. healthy → weight / continue
    """
    history = history or []
    thresholds = {
        "max_drawdown_stop_pct": policies.max_drawdown_stop_pct,
        "max_daily_loss_pct": policies.max_daily_loss_pct,
        "sharpe_floor": policies.sharpe_floor,
        "sharpe_floor_days": policies.sharpe_floor_days,
        "min_observation_days": policies.min_observation_days,
    }

    if not analytics or analytics.get("status") == "no_active_deployment":
        return {
            "action": "hold",
            "reason": "no active deployment to evaluate",
            "feedback": [],
            "thresholds": thresholds,
        }

    days_observed = int(_num(analytics.get("days_observed"), default=0))
    if days_observed < policies.min_observation_days:
        return {
            "action": "hold",
            "reason": (
                f"observation window too short: {days_observed} < "
                f"min_observation_days {policies.min_observation_days}"
            ),
            "feedback": [],
            "thresholds": thresholds,
        }

    max_drawdown_pct = _num(analytics.get("max_drawdown_pct"), default=0.0)
    daily_return_pct = analytics.get("daily_return_pct")
    sharpe_raw = analytics.get("sharpe_ratio")
    sharpe_val = None if sharpe_raw is None else _num(sharpe_raw, default=0.0)
    attribution = analytics.get("factor_attribution") or []

    # 1. Drawdown / single-day loss stop.
    if max_drawdown_pct >= policies.max_drawdown_stop_pct:
        return {
            "action": "stop",
            "reason": (
                f"deployment max_drawdown_pct {max_drawdown_pct:.2f}% >= stop threshold "
                f"{policies.max_drawdown_stop_pct}%"
            ),
            "feedback": _feedback_from_attribution(attribution, "deployment max drawdown breached"),
            "thresholds": thresholds,
        }
    if daily_return_pct is not None and _num(daily_return_pct, default=0.0) <= -abs(policies.max_daily_loss_pct):
        return {
            "action": "stop",
            "reason": (
                f"deployment daily return {_num(daily_return_pct):.2f}% <= "
                f"-{abs(policies.max_daily_loss_pct)}%"
            ),
            "feedback": _feedback_from_attribution(attribution, "deployment daily loss limit breached"),
            "thresholds": thresholds,
        }

    # 2. Sharpe floor: below floor for N consecutive days → reduce.
    below_floor = sharpe_val is not None and sharpe_val < policies.sharpe_floor
    if below_floor:
        streak = _count_below_floor(history, policies)
        if streak >= policies.sharpe_floor_days:
            feedback = _feedback_from_attribution(attribution, "live sharpe below floor")
            if not feedback:
                worst = _worst_factor(history)
                if worst:
                    feedback = [{"factor": worst, "action": "eliminate", "reason": "live sharpe below floor"}]
            return {
                "action": "reduce",
                "reason": (
                    f"deployment sharpe {sharpe_val:.4f} < floor {policies.sharpe_floor} for "
                    f"{streak} days (threshold {policies.sharpe_floor_days})"
                ),
                "feedback": feedback,
                "thresholds": thresholds,
            }

    # 3. Healthy → keep / weight stable performers.
    return {
        "action": "weight" if sharpe_val is not None and sharpe_val >= policies.sharpe_floor else "continue",
        "reason": "performance within guardrails",
        "feedback": [],
        "thresholds": thresholds,
    }


def _feedback_from_attribution(attribution: List[Dict[str, Any]], reason: str) -> List[Dict[str, Any]]:
    """Translate live factor attribution into structured research feedback.

    Factors whose live contribution (or live IC vs backtest IC) is negative are
    marked for elimination; the weakest one is always surfaced so the research
    loop has at least one concrete lever.
    """
    feedback: List[Dict[str, Any]] = []
    ranked = sorted(attribution, key=lambda a: _num(a.get("contribution"), default=0.0))
    for entry in ranked:
        name = entry.get("name") or entry.get("factor")
        if not name:
            continue
        contribution = _num(entry.get("contribution"), default=0.0)
        ic_live = entry.get("ic_live")
        ic_backtest = entry.get("ic_backtest")
        decayed = (
            ic_live is not None
            and ic_backtest is not None
            and _num(ic_backtest) != 0.0
            and abs(_num(ic_live)) < 0.5 * abs(_num(ic_backtest))
        )
        if contribution < 0 or decayed:
            feedback.append(
                {
                    "factor": name,
                    "action": "eliminate",
                    "reason": reason,
                    "contribution": round(contribution, 6),
                    "ic_live": ic_live,
                    "ic_backtest": ic_backtest,
                }
            )
    if not feedback and ranked:
        top = ranked[0]
        name = top.get("name") or top.get("factor")
        if name:
            feedback.append(
                {
                    "factor": name,
                    "action": "downweight",
                    "reason": reason,
                    "contribution": round(_num(top.get("contribution"), default=0.0), 6),
                }
            )
    return feedback


def _count_below_floor(history: List[Dict[str, Any]], policies: Policies) -> int:
    streak = 0
    for entry in reversed(history):
        s = entry.get("sharpe_ratio")
        val = _num(s, default=float("inf")) if s is not None else None
        if val is not None and val < policies.sharpe_floor:
            streak += 1
        else:
            break
    return streak


def _worst_factor(history: List[Dict[str, Any]]) -> Optional[str]:
    worst_name: Optional[str] = None
    worst_ic = float("inf")
    for entry in history:
        for f in entry.get("factors", []) or []:
            ic = abs(_num(f.get("ic_ir")))
            if ic < worst_ic:
                worst_ic = ic
                worst_name = f.get("name") or f.get("factor_name")
    return worst_name