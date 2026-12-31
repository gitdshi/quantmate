"""Deployment-scoped performance attribution and live feedback (SPEC-V2-003/007).

The autopilot trading loop must judge a strategy on **its own** live record:
metrics are computed from the deployment's start date (its own equity curve
since ``paper_deployments.created_at``), never from the whole account's
cumulative history (which mixes in legacy/E2E accounts and retired strategies).

The resulting ``factor_attribution`` list feeds the trading-side decision, whose
feedback is persisted on ``autopilot_decisions`` and consumed by the next
research round (see ``recent_factor_feedback``).
"""

from __future__ import annotations

import json
import logging
import math
from datetime import date, datetime, timedelta
from typing import Any, Dict, List, Optional

from sqlalchemy import text

from app.domains.autopilot.policies import Policies
from app.infrastructure.db.connections import connection

logger = logging.getLogger(__name__)

_TRADING_DAYS = 252
_RISK_FREE_DAILY = 0.015 / _TRADING_DAYS


def _parse_json(value: Any) -> Any:
    if isinstance(value, (dict, list)):
        return value
    if isinstance(value, str) and value.strip():
        try:
            return json.loads(value)
        except (TypeError, ValueError):
            return {}
    return {}


def get_active_deployment(account_id: int, user_id: int) -> Optional[Dict[str, Any]]:
    """Latest running deployment on the autopilot paper account."""
    with connection("quantmate") as conn:
        row = conn.execute(
            text(
                """
                SELECT id, user_id, paper_account_id, composite_strategy_id, strategy_name,
                       vt_symbol, status, desired_status, runtime_status, source_backtest_job_id,
                       started_at, stopped_at, created_at
                FROM paper_deployments
                WHERE paper_account_id = :aid AND user_id = :uid
                  AND COALESCE(desired_status, status, '') = 'running'
                ORDER BY id DESC LIMIT 1
                """
            ),
            {"aid": account_id, "uid": user_id},
        ).fetchone()
    return dict(row._mapping) if row else None


def get_deployment(deployment_id: int) -> Optional[Dict[str, Any]]:
    with connection("quantmate") as conn:
        row = conn.execute(
            text(
                """
                SELECT id, user_id, paper_account_id, composite_strategy_id, strategy_name,
                       vt_symbol, status, desired_status, runtime_status, source_backtest_job_id,
                       started_at, stopped_at, created_at
                FROM paper_deployments WHERE id = :did
                """
            ),
            {"did": deployment_id},
        ).fetchone()
    return dict(row._mapping) if row else None


def deployment_factors(deployment: Dict[str, Any]) -> List[Dict[str, Any]]:
    """Selected factors (with weights/expressions) the deployment was built from.

    Prefers the composite's trading component config (what is actually live);
    falls back to the latest factor-selection stage result.
    """
    composite_id = deployment.get("composite_strategy_id")
    user_id = deployment.get("user_id")
    if composite_id and user_id:
        try:
            with connection("quantmate") as conn:
                row = conn.execute(
                    text(
                        """
                        SELECT sc.config
                        FROM composite_component_bindings b
                        JOIN strategy_components sc ON sc.id = b.component_id
                        WHERE b.composite_strategy_id = :cid
                          AND sc.user_id = :uid
                          AND b.layer = 'trading'
                        ORDER BY b.ordinal ASC LIMIT 1
                        """
                    ),
                    {"cid": composite_id, "uid": user_id},
                ).fetchone()
            if row and row[0]:
                config = _parse_json(row[0])
                factors = config.get("factors")
                if isinstance(factors, list) and factors:
                    return [f for f in factors if isinstance(f, dict) and (f.get("name") or f.get("expression"))]
        except Exception:
            logger.debug("[autopilot] failed to load composite factors", exc_info=True)

    with connection("quantmate") as conn:
        row = conn.execute(
            text(
                "SELECT result FROM autopilot_stages WHERE stage = 'r3_factor_selection' "
                "AND status = 'success' ORDER BY id DESC LIMIT 1"
            )
        ).fetchone()
    if row and row[0]:
        result = _parse_json(row[0])
        factors = result.get("factors") if isinstance(result, dict) else None
        if isinstance(factors, list):
            return [f for f in factors if isinstance(f, dict)]
    return []


def _snapshots(account_id: int, since: date) -> List[Dict[str, Any]]:
    with connection("quantmate") as conn:
        rows = conn.execute(
            text(
                """
                SELECT snapshot_date, total_equity, daily_pnl
                FROM paper_account_snapshots
                WHERE account_id = :aid AND snapshot_date >= :since
                ORDER BY snapshot_date ASC
                """
            ),
            {"aid": account_id, "since": since},
        ).fetchall()
    return [
        {
            "date": str(r.snapshot_date),
            "equity": float(r.total_equity or 0.0),
            "pnl": float(r.daily_pnl or 0.0),
        }
        for r in rows
    ]


def _trade_stats(deployment_id: int) -> Dict[str, Any]:
    with connection("quantmate") as conn:
        orders = conn.execute(
            text(
                """
                SELECT COUNT(*) AS n,
                       COALESCE(SUM(fee), 0) AS fees
                FROM orders
                WHERE paper_deployment_id = :did AND status = 'filled'
                """
            ),
            {"did": deployment_id},
        ).fetchone()
        lots = conn.execute(
            text(
                """
                SELECT COALESCE(SUM(realized_pnl), 0) AS realized,
                       SUM(CASE WHEN realized_pnl > 0 THEN 1 ELSE 0 END) AS wins,
                       COUNT(*) AS closed
                FROM paper_position_lots
                WHERE deployment_id = :did AND status = 'closed'
                """
            ),
            {"did": deployment_id},
        ).fetchone()
    closed = int(lots.closed or 0) if lots else 0
    return {
        "orders_count": int(orders.n or 0) if orders else 0,
        "fees": round(float(orders.fees or 0.0), 2) if orders else 0.0,
        "realized_pnl": round(float(lots.realized or 0.0), 2) if lots else 0.0,
        "closed_lots": closed,
        "win_rate": round((int(lots.wins or 0) / closed * 100.0), 2) if closed and lots else 0.0,
    }


def _compute_curve_metrics(curve: List[Dict[str, Any]]) -> Dict[str, Any]:
    """Metrics from an equity curve starting at the deployment baseline."""
    if not curve:
        return {
            "max_drawdown_pct": 0.0,
            "total_return_pct": 0.0,
            "daily_return_pct": 0.0,
            "sharpe_ratio": None,
            "days_observed": 0,
        }
    equities = [point["equity"] for point in curve]
    base = equities[0] or 1.0
    total_return_pct = (equities[-1] - base) / base * 100.0 if base > 0 else 0.0

    peak = equities[0]
    max_dd = 0.0
    for eq in equities:
        peak = max(peak, eq)
        if peak > 0:
            max_dd = max(max_dd, (peak - eq) / peak)

    daily_returns = [
        (equities[i] - equities[i - 1]) / equities[i - 1]
        for i in range(1, len(equities))
        if equities[i - 1] > 0
    ]
    daily_return_pct = daily_returns[-1] * 100.0 if daily_returns else 0.0

    sharpe = None
    if len(daily_returns) >= 2:
        mean = sum(daily_returns) / len(daily_returns)
        var = sum((r - mean) ** 2 for r in daily_returns) / len(daily_returns)
        std = math.sqrt(var)
        if std > 0:
            sharpe = round((mean - _RISK_FREE_DAILY) / std * math.sqrt(_TRADING_DAYS), 4)

    return {
        "max_drawdown_pct": round(max_dd * 100.0, 2),
        "total_return_pct": round(total_return_pct, 2),
        "daily_return_pct": round(daily_return_pct, 2),
        "sharpe_ratio": sharpe,
        "days_observed": len(daily_returns),
    }


def _live_factor_attribution(
    factors: List[Dict[str, Any]],
    start_date: date,
    end_date: date,
    instruments: Optional[List[str]] = None,
) -> List[Dict[str, Any]]:
    """Compute live IC for each deployed factor over the deployment window.

    Best-effort: failures return an empty list so the trading-side rule falls
    back to history-based attribution instead of failing the stage.
    """
    if not factors or not instruments:
        return []
    try:
        from app.domains.factors.expression_engine import (
            augment_factor_eval_ohlcv,
            compute_custom_factor,
            compute_factor_metrics,
            compute_forward_returns,
            fetch_ohlcv,
        )

        # Fetch enough history for rolling-window expressions, then restrict the
        # metric window to the live period.
        warmup_start = start_date - timedelta(days=120)
        ohlcv = fetch_ohlcv(start_date=warmup_start, end_date=end_date, instruments=instruments)
        if ohlcv is None or ohlcv.empty:
            return []
        eval_ohlcv = augment_factor_eval_ohlcv(ohlcv)
        fwd = compute_forward_returns(ohlcv, periods=1)
        if fwd is None or fwd.empty:
            return []

        live_fwd = fwd[fwd.index.get_level_values("date").date >= start_date] if hasattr(fwd.index, "get_level_values") else fwd

        out: List[Dict[str, Any]] = []
        for f in factors:
            expr = str(f.get("expression") or f.get("name") or "").strip()
            if not expr:
                continue
            try:
                values = compute_custom_factor(expr, eval_ohlcv)
                if hasattr(values.index, "get_level_values"):
                    values = values[values.index.get_level_values("date").date >= start_date]
                metrics = compute_factor_metrics(values, live_fwd)
            except Exception:
                logger.debug("[autopilot] live IC failed for %s", f.get("name"), exc_info=True)
                continue
            ic_live = metrics.get("ic_mean")
            direction = float(f.get("direction", 1.0) or 1.0)
            weight = float(f.get("weight", 0.0) or 0.0)
            contribution = direction * weight * (float(ic_live) if ic_live is not None else 0.0)
            ic_backtest = f.get("ic_mean")
            out.append(
                {
                    "name": f.get("name") or f.get("factor_name") or expr[:32],
                    "weight": weight,
                    "direction": direction,
                    "ic_live": round(float(ic_live), 6) if ic_live is not None else None,
                    "ic_backtest": round(float(ic_backtest), 6) if ic_backtest is not None else None,
                    "contribution": round(contribution, 6),
                }
            )
        return out
    except Exception:
        logger.warning("[autopilot] live factor attribution unavailable", exc_info=True)
        return []


def deployment_analytics(
    user_id: int,
    account_id: int,
    *,
    deployment_id: Optional[int] = None,
    include_attribution: bool = True,
) -> Dict[str, Any]:
    """Performance of one deployment since its own start (SPEC-V2-003)."""
    deployment = get_deployment(deployment_id) if deployment_id else get_active_deployment(account_id, user_id)
    if not deployment:
        return {"status": "no_active_deployment", "account_id": account_id, "days_observed": 0, "factor_attribution": []}

    created = deployment.get("created_at")
    start_date = created.date() if isinstance(created, datetime) else (created or date.today())
    curve = _snapshots(account_id, start_date)
    metrics = _compute_curve_metrics(curve)
    stats = _trade_stats(int(deployment["id"]))
    factors = deployment_factors(deployment)

    attribution: List[Dict[str, Any]] = []
    if include_attribution and factors:
        end = curve[-1]["date"] if curve else str(date.today())
        symbols = [s.strip() for s in str(deployment.get("vt_symbol") or "").split(",") if s.strip()][:300]
        try:
            attribution = _live_factor_attribution(
                factors, start_date, date.fromisoformat(str(end)[:10]), instruments=symbols
            )
        except Exception:
            attribution = []

    return {
        "status": "ok",
        "deployment_id": int(deployment["id"]),
        "composite_strategy_id": deployment.get("composite_strategy_id"),
        "strategy_name": deployment.get("strategy_name"),
        "deployment_start": str(start_date),
        "account_id": account_id,
        "initial_equity": curve[0]["equity"] if curve else None,
        "latest_equity": curve[-1]["equity"] if curve else None,
        "equity_curve": curve[-60:],
        **metrics,
        **stats,
        "factor_count": len(factors),
        "factor_attribution": attribution,
    }


def recent_factor_feedback(policies: Policies, *, now: Optional[datetime] = None) -> Dict[str, str]:
    """Trading-side factor feedback from recent adjust decisions (SPEC-V2-007).

    Returns ``{factor_name: reason}`` for factors marked ``eliminate`` or
    ``downweight`` within ``policies.feedback_max_age_days``. The next research
    selection excludes these factors, closing the loop.
    """
    since = (now or datetime.utcnow()) - timedelta(days=max(1, int(policies.feedback_max_age_days)))
    with connection("quantmate") as conn:
        rows = conn.execute(
            text(
                """
                SELECT id, action, input_summary, reason, created_at
                FROM autopilot_decisions
                WHERE decision_type = 'adjust' AND action IN ('reduce', 'stop')
                  AND created_at >= :since
                ORDER BY id DESC LIMIT 100
                """
            ),
            {"since": since},
        ).fetchall()

    excluded: Dict[str, str] = {}
    for row in rows:
        summary = _parse_json(row.input_summary)
        feedback = summary.get("feedback") if isinstance(summary, dict) else None
        if not isinstance(feedback, list):
            continue
        for item in feedback:
            if not isinstance(item, dict):
                continue
            name = item.get("factor")
            act = str(item.get("action") or "eliminate")
            if not name or name in excluded:
                continue
            excluded[name] = f"{act}: {item.get('reason') or row.reason or 'live feedback'}"
    return excluded
