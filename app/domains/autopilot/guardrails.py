"""Autopilot guardrails: kill-switch, data-quality gate, promotion gate, approval.

Units convention (SPEC-V2-004):
  * percentages are always expressed in percent (``15.0`` == 15%)
  * ratios / returns in backtest metrics are decimals (``0.126`` == 12.6%)
  * helpers in this module normalise decimals to percent before comparing
    against percent-denominated policy thresholds.
"""

from __future__ import annotations

import logging
from datetime import date, datetime, timedelta
from typing import Any, Dict, Optional

from sqlalchemy import text

from app.domains.autopilot.policies import Policies
from app.infrastructure.db.connections import connection

logger = logging.getLogger(__name__)


def is_kill_switch_active(policies: Policies) -> bool:
    return policies.kill_switch


# ── Unit helpers ──────────────────────────────────────────────────────────


def as_pct(value: Any) -> Optional[float]:
    """Normalise a decimal ratio (0.29) or percent (29.0) to percent.

    Values with ``abs(v) <= 1.0`` are treated as decimal ratios; larger values
    are already percentages. Returns ``None`` when not numeric.
    """
    if value is None:
        return None
    try:
        f = float(value)
    except (TypeError, ValueError):
        return None
    if f != f:  # NaN
        return None
    return f * 100.0 if abs(f) <= 1.0 else f


# ── Data-quality gate (SPEC-V2-001) ───────────────────────────────────────


def _expected_data_date(business_date: date) -> date:
    """Latest completed trading day strictly before ``business_date``."""
    try:
        from app.domains.market.calendar_service import CalendarService

        result = CalendarService().get_trade_days(
            exchange="SSE",
            start_date=business_date - timedelta(days=20),
            end_date=business_date,
        )
        days = [d for d in (result.get("trade_days") or []) if str(d) < business_date.isoformat()]
        if days:
            return date.fromisoformat(max(days))
    except Exception:
        logger.debug("[autopilot] trade calendar unavailable for data gate", exc_info=True)
    return business_date - timedelta(days=1)


expected_data_date = _expected_data_date


def data_quality_gate(business_date, policies: Policies) -> Dict[str, Any]:
    """Check that the key datasets the research loop needs are fresh.

    The gate is deliberately scoped to ``policies.required_datasets`` (default:
    tushare stock_daily / adj_factor / daily_basic / index_daily / trade_cal)
    instead of the health ratio of every interface in ``data_sync_status``:
    permanently-partial interfaces (no Tushare permission) and legacy pending
    rows from old backfills must never block the daily research loop.

    A dataset passes when it has a ``success`` row with ``sync_date`` no older
    than the expected last completed trading day (minus ``data_gate_max_lag_days``).
    """
    if isinstance(business_date, str):
        business_date = date.fromisoformat(business_date)

    pairs = policies.required_dataset_pairs()
    if not pairs:
        return {"ok": False, "reason": "no required datasets configured"}

    expected = _expected_data_date(business_date)
    min_date = expected - timedelta(days=max(0, int(policies.data_gate_max_lag_days)))

    missing: list[dict[str, Any]] = []
    freshest: dict[str, str] = {}
    with connection("quantmate") as conn:
        for source, key in pairs:
            row = conn.execute(
                text(
                    "SELECT MAX(sync_date) FROM data_sync_status "
                    "WHERE source = :src AND interface_key = :key AND status = 'success'"
                ),
                {"src": source, "key": key},
            ).fetchone()
            latest = row[0] if row else None
            label = f"{source}:{key}"
            freshest[label] = str(latest) if latest else "never"
            if latest is None or latest < min_date:
                missing.append({"dataset": label, "latest": str(latest) if latest else None, "expected": str(expected)})

        # Observability only — these counts never block the gate.
        stale_cutoff = datetime.utcnow() - timedelta(hours=max(1, int(policies.stale_pending_hours)))
        stale_pending = (
            conn.execute(
                text(
                    "SELECT COUNT(*) FROM data_sync_status "
                    "WHERE status = 'pending' AND updated_at < :cutoff"
                ),
                {"cutoff": stale_cutoff},
            ).scalar()
            or 0
        )

    if missing:
        detail = ", ".join(f"{m['dataset']} latest={m['latest']} expected>={min_date}" for m in missing)
        return {
            "ok": False,
            "reason": f"required datasets stale ({len(missing)}/{len(pairs)}): {detail}",
            "expected_date": str(expected),
            "missing": missing,
            "freshest": freshest,
            "stale_pending_ignored": int(stale_pending),
        }

    return {
        "ok": True,
        "reason": f"required datasets fresh through {expected}",
        "expected_date": str(expected),
        "missing": [],
        "freshest": freshest,
        "stale_pending_ignored": int(stale_pending),
    }


# ── Promotion gate (SPEC-V2-002) ──────────────────────────────────────────


def pre_deploy_review(deployment_plan: Dict[str, Any], policies: Policies) -> Dict[str, Any]:
    """Gate an automatic deployment on backtest evidence.

    ``deployment_plan`` keys:
      * ``factors``: list of factor dicts (name/expression/weight)
      * ``backtest_metrics``: metrics dict from the factor backtest job
        (sharpe_ratio, max_drawdown (decimal), annual_return (decimal),
        ic_mean, turnover, total_trades)
      * ``backtest_expression``: expression that was actually backtested;
        must match the deployment expression
      * ``deployment_expression``: expression built from selected factors
      * ``min_overlap_days``: backtest sample overlap

    Returns ``{ok, reason, risk_summary}``. ``risk_summary`` always carries the
    threshold snapshot used for the decision so it can be stored on the
    decision record.
    """
    problems: list[str] = []
    warnings: list[str] = []
    checks: list[dict[str, Any]] = []

    factors = deployment_plan.get("factors", []) or []
    metrics = deployment_plan.get("backtest_metrics") or {}
    thresholds = {
        "promotion_min_sharpe": policies.promotion_min_sharpe,
        "promotion_max_drawdown_pct": policies.promotion_max_drawdown_pct,
        "promotion_min_annual_return": policies.promotion_min_annual_return,
        "ic_threshold": policies.ic_threshold,
    }
    risk_summary: dict[str, Any] = {
        "factors": len(factors),
        "thresholds": thresholds,
        "warnings": warnings,
        "checks": checks,
    }

    if is_kill_switch_active(policies):
        problems.append("global kill-switch is active")

    if not factors:
        problems.append("no factors in deployment plan")

    if not metrics:
        problems.append("no backtest metrics: strategy cannot be promoted without backtest evidence")
    else:
        sharpe = metrics.get("sharpe_ratio")
        try:
            sharpe_val = float(sharpe) if sharpe is not None else None
        except (TypeError, ValueError):
            sharpe_val = None
        if sharpe_val is None:
            problems.append("backtest missing sharpe_ratio")
            checks.append({"check": "sharpe", "passed": False, "value": None, "threshold": policies.promotion_min_sharpe})
        else:
            ok = sharpe_val >= policies.promotion_min_sharpe
            checks.append({"check": "sharpe", "passed": ok, "value": round(sharpe_val, 4), "threshold": policies.promotion_min_sharpe})
            if not ok:
                problems.append(
                    f"backtest sharpe {sharpe_val:.4f} < promotion_min_sharpe {policies.promotion_min_sharpe}"
                )

        mdd_pct = as_pct(metrics.get("max_drawdown"))
        if mdd_pct is None:
            problems.append("backtest missing max_drawdown")
        else:
            ok = mdd_pct <= policies.promotion_max_drawdown_pct
            checks.append(
                {
                    "check": "max_drawdown_pct",
                    "passed": ok,
                    "value": round(mdd_pct, 2),
                    "threshold": policies.promotion_max_drawdown_pct,
                }
            )
            if not ok:
                problems.append(
                    f"backtest max_drawdown {mdd_pct:.2f}% > promotion_max_drawdown_pct "
                    f"{policies.promotion_max_drawdown_pct}%"
                )

        ann_raw = metrics.get("annual_return")
        ann = None
        if ann_raw is not None:
            try:
                ann = float(ann_raw)
                if abs(ann) > 1.0:  # tolerate percent-encoded input
                    ann = ann / 100.0
            except (TypeError, ValueError):
                ann = None
        if ann is None:
            problems.append("backtest missing annual_return")
        else:
            ok = ann >= policies.promotion_min_annual_return
            checks.append(
                {
                    "check": "annual_return",
                    "passed": ok,
                    "value": round(ann, 4),
                    "threshold": policies.promotion_min_annual_return,
                }
            )
            if not ok:
                problems.append(
                    f"backtest annual_return {ann:.2%} < promotion_min_annual_return "
                    f"{policies.promotion_min_annual_return:.2%}"
                )

        ic_mean = metrics.get("ic_mean")
        if ic_mean is not None:
            try:
                ic_val = float(ic_mean)
                ok = abs(ic_val) >= policies.ic_threshold
                checks.append(
                    {"check": "ic_mean", "passed": ok, "value": round(ic_val, 4), "threshold": policies.ic_threshold}
                )
                if not ok:
                    problems.append(f"backtest ic_mean {ic_val:.4f} below ic_threshold {policies.ic_threshold}")
            except (TypeError, ValueError):
                pass

    bt_expr = str(deployment_plan.get("backtest_expression") or "").strip()
    deploy_expr = str(deployment_plan.get("deployment_expression") or "").strip()
    if bt_expr and deploy_expr and bt_expr != deploy_expr:
        problems.append("deployed expression differs from the backtested expression")
        checks.append({"check": "expression_match", "passed": False})
    elif bt_expr and deploy_expr:
        checks.append({"check": "expression_match", "passed": True})

    overlap_days = int(deployment_plan.get("min_overlap_days", 0) or 0)
    if overlap_days < policies.min_overlap_days:
        warnings.append(
            f"backtest overlap {overlap_days}d < min_overlap_days {policies.min_overlap_days}d"
        )

    if problems:
        return {"ok": False, "reason": "; ".join(problems), "risk_summary": risk_summary}
    return {"ok": True, "reason": "deployment passed promotion gate", "risk_summary": risk_summary}


def request_approval(decision_plan: Dict[str, Any], policies: Policies) -> str:
    """Decide whether a deployment needs manual approval.

    First-day deployments always require approval when ``approval_required`` is
    set. Kinetic (subsequent intraday) adjustments inherit auto approval.
    """
    kinetic = decision_plan.get("kinetic", False)
    if policies.approval_required and not kinetic:
        return "pending_approval"
    return "auto"


def intraday_circuit_breaker(analytics: Dict[str, Any], policies: Policies) -> Dict[str, Any]:
    """Equity drawdown / single-day loss circuit breaker.

    Uses ``max_drawdown_pct`` (percent) and ``daily_return_pct`` (percent).
    Falls back to the last two points of ``equity_curve`` when
    ``daily_return_pct`` is absent — never to cumulative return (SPEC-V2-004).
    """
    max_drawdown = float(analytics.get("max_drawdown_pct") or 0.0)
    if max_drawdown >= policies.max_drawdown_stop_pct:
        return {
            "stop": True,
            "reason": f"max drawdown {max_drawdown:.2f}% >= {policies.max_drawdown_stop_pct}%",
        }

    daily = analytics.get("daily_return_pct")
    if daily is None:
        curve = analytics.get("equity_curve") or []
        if len(curve) >= 2:
            prev_eq = float(curve[-2].get("equity") or 0.0)
            last_eq = float(curve[-1].get("equity") or 0.0)
            if prev_eq > 0:
                daily = (last_eq - prev_eq) / prev_eq * 100.0

    if daily is not None:
        try:
            daily_val = float(daily)
        except (TypeError, ValueError):
            daily_val = 0.0
        if daily_val <= -abs(policies.max_daily_loss_pct):
            return {
                "stop": True,
                "reason": f"daily loss {daily_val:.2f}% <= -{abs(policies.max_daily_loss_pct)}%",
            }

    return {"stop": False, "reason": "within circuit breaker limits"}
