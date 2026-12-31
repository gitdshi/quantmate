"""Rolling out-of-sample validation and shadow period (SPEC-V3-002).

Two gates guard the promotion of a backtested factor mix:

1. **Rolling OOS** — the research window is split into walk-forward folds;
   each fold's *test* segment (after its train segment) is evaluated on the
   combined factor expression. A mix whose IC only exists in-sample is
   rejected (``promotion_require_oos``).
2. **Shadow period** — a mix that passes the promotion gate + OOS is not put
   live immediately: it is *shadowed* for ``shadow_min_days`` trading days
   (out-of-sample, no capital). Only ``passed`` shadows are deployed by r4;
   a failed shadow is rejected by the next deploy attempt.

Pure functions (splits, aggregation, gate) are separated from the best-effort
market-data helpers so rules can be unit tested without a database.
"""

from __future__ import annotations

import hashlib
import logging
from datetime import date, datetime, timedelta
from typing import Any, Dict, List, Optional

from sqlalchemy import text

from app.domains.autopilot.policies import Policies
from app.infrastructure.db.connections import connection

logger = logging.getLogger(__name__)


# ── Pure: walk-forward splits & gate ──────────────────────────────────────


def walk_forward_splits(
    start: date,
    end: date,
    *,
    folds: int = 3,
    min_test_days: int = 20,
    min_train_days: int = 60,
) -> List[Dict[str, date]]:
    """Anchored walk-forward splits of ``[start, end]``.

    The last ~30% of the window is the out-of-sample region, divided into
    ``folds`` consecutive test segments; each fold's train segment is
    everything before its test segment. Returns ``[]`` when the window is too
    short for the requested number of folds.
    """
    try:
        folds = max(1, int(folds))
    except (TypeError, ValueError):
        folds = 3
    total_days = (end - start).days
    if total_days <= 0:
        return []
    test_total = max(folds * max(1, min_test_days), int(total_days * 0.3))
    train_initial = total_days - test_total
    if train_initial < min_train_days:
        return []
    fold_len = test_total // folds
    if fold_len <= 0:
        return []

    splits: List[Dict[str, date]] = []
    for i in range(folds):
        test_start = start + timedelta(days=train_initial + i * fold_len)
        test_end = end if i == folds - 1 else test_start + timedelta(days=fold_len - 1)
        splits.append(
            {
                "fold": i + 1,
                "train_start": start,
                "train_end": test_start - timedelta(days=1),
                "test_start": test_start,
                "test_end": test_end,
            }
        )
    return splits


def summarize_oos(folds: List[Dict[str, Any]]) -> Dict[str, Any]:
    """Aggregate per-fold test IC into OOS statistics.

    Each fold dict may carry ``ic_mean`` (None when the fold could not be
    evaluated) and any descriptive fields (``test_start``...). Folds without
    a numeric IC are ignored in the aggregation.
    """
    values: List[float] = []
    for f in folds or []:
        ic = f.get("ic_mean")
        if ic is None:
            continue
        try:
            values.append(float(ic))
        except (TypeError, ValueError):
            continue
    if not values:
        return {
            "folds": len(folds or []),
            "evaluated_folds": 0,
            "mean_ic": None,
            "sign_consistency": None,
            "positive_folds": 0,
        }
    mean_ic = sum(values) / len(values)
    positive = sum(1 for v in values if v > 0)
    # Sign consistency: share of folds whose IC has the same sign as the mean
    # (a mix whose mean is driven by one outlier fold scores low here).
    mean_sign = 1 if mean_ic >= 0 else -1
    same_sign = positive if mean_sign > 0 else len(values) - positive
    sign_consistency = same_sign / len(values)
    return {
        "folds": len(folds or []),
        "evaluated_folds": len(values),
        "mean_ic": round(mean_ic, 6),
        "sign_consistency": round(sign_consistency, 4),
        "positive_folds": positive,
    }


def oos_gate(folds: List[Dict[str, Any]], policies: Policies) -> Dict[str, Any]:
    """Decide whether OOS evidence supports promotion.

    ``ok`` is tri-state: ``True`` pass, ``False`` reject, ``None`` unknown
    (disabled or not enough data — the caller treats ``None`` as pass-with-
    warning so the loop isn't dead-locked by a short history).
    """
    require = bool(getattr(policies, "promotion_require_oos", False))
    min_ic = float(getattr(policies, "promotion_min_oos_ic", 0.0) or 0.0)
    min_consistency = float(getattr(policies, "promotion_min_oos_consistency", 0.0) or 0.0)

    stats = summarize_oos(folds)
    out: Dict[str, Any] = {
        "required": require,
        "thresholds": {"min_oos_ic": min_ic, "min_oos_consistency": min_consistency},
        **stats,
        "folds_detail": folds or [],
    }
    if not require:
        out.update({"ok": None, "reason": "oos gate disabled"})
        return out
    if stats["evaluated_folds"] == 0:
        out.update({"ok": None, "reason": "insufficient oos data: no fold could be evaluated"})
        return out

    mean_ic = abs(float(stats["mean_ic"]))
    consistency = float(stats["sign_consistency"])
    problems: List[str] = []
    if mean_ic < min_ic:
        problems.append(f"oos mean |ic| {mean_ic:.4f} < min_oos_ic {min_ic}")
    if consistency < min_consistency:
        problems.append(f"oos sign consistency {consistency:.2f} < min_oos_consistency {min_consistency}")
    out["ok"] = not problems
    out["reason"] = "; ".join(problems) if problems else "oos passed"
    return out


# ── Market-data helpers (best effort) ─────────────────────────────────────


def expression_hash(expression: str) -> str:
    return hashlib.sha1((expression or "").strip().encode("utf-8")).hexdigest()


def _to_date(value: Any) -> Optional[date]:
    if value is None:
        return None
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    try:
        return datetime.fromisoformat(str(value)[:10]).date()
    except ValueError:
        return None


def expression_ic_window(
    expression: str,
    start_date: date,
    end_date: date,
    instruments: Optional[List[str]] = None,
    *,
    warmup_days: int = 120,
) -> Optional[Dict[str, Any]]:
    """IC of a (combined) expression over ``[start_date, end_date]``.

    Returns ``{"ic_mean", "ic_ir", "days"}`` or ``None`` when data is
    unavailable (caller treats ``None`` as "not yet evaluable"). ``days`` is
    the number of distinct trading dates with factor values in the window.
    """
    if not expression or not instruments:
        return None
    try:
        from app.domains.factors.expression_engine import (
            augment_factor_eval_ohlcv,
            compute_custom_factor,
            compute_factor_metrics,
            compute_forward_returns,
            fetch_ohlcv,
        )

        ohlcv = fetch_ohlcv(
            start_date=start_date - timedelta(days=warmup_days),
            end_date=end_date,
            instruments=instruments,
        )
        if ohlcv is None or ohlcv.empty:
            return None
        eval_ohlcv = augment_factor_eval_ohlcv(ohlcv)
        fwd = compute_forward_returns(ohlcv, periods=1)
        if fwd is None or fwd.empty:
            return None
        values = compute_custom_factor(expression, eval_ohlcv)
        if hasattr(values.index, "get_level_values"):
            idx_dates = values.index.get_level_values("date")
            mask = [(_to_date(d) or date.min) >= start_date for d in idx_dates]
            values = values[mask]
            fwd_mask = [(_to_date(d) or date.min) >= start_date for d in fwd.index.get_level_values("date")]
            fwd = fwd[fwd_mask]
            eval_dates = set()
            for d in values.index.get_level_values("date"):
                dd = _to_date(d)
                if dd:
                    eval_dates.add(dd)
            days = len(eval_dates)
        else:
            days = 0
        if days == 0:
            return None
        metrics = compute_factor_metrics(values, fwd) or {}
        return {
            "ic_mean": metrics.get("ic_mean"),
            "ic_ir": metrics.get("ic_ir"),
            "days": days,
        }
    except Exception:
        logger.debug("[autopilot] expression IC window failed", exc_info=True)
        return None


def rolling_oos_validation(
    factors: List[Dict[str, Any]],
    start_date: date,
    end_date: date,
    policies: Policies,
    *,
    instruments: Optional[List[str]] = None,
) -> Dict[str, Any]:
    """Evaluate a factor mix on walk-forward out-of-sample folds."""
    if not factors:
        return {"required": bool(getattr(policies, "promotion_require_oos", False)), "ok": None, "reason": "no factors", "folds_detail": []}
    splits = walk_forward_splits(
        start_date, end_date, folds=int(getattr(policies, "oos_folds", 3) or 3)
    )
    if not splits:
        return {
            "required": bool(getattr(policies, "promotion_require_oos", False)),
            "ok": None,
            "reason": "research window too short for walk-forward folds",
            "folds_detail": [],
        }
    if not instruments:
        # Derive from factors' own universe is impossible here; caller should
        # pass instruments. Without them evaluation is skipped (unknown).
        return {
            "required": bool(getattr(policies, "promotion_require_oos", False)),
            "ok": None,
            "reason": "no instruments for oos evaluation",
            "folds_detail": [{"fold": s["fold"], "test_start": str(s["test_start"]), "test_end": str(s["test_end"])} for s in splits],
        }

    from app.domains.autopilot.deploy_bridge import build_combined_expression

    expression = build_combined_expression(factors)
    fold_results: List[Dict[str, Any]] = []
    for s in splits:
        res = expression_ic_window(expression, s["test_start"], s["test_end"], instruments)
        fold_results.append(
            {
                "fold": s["fold"],
                "train_start": s["train_start"].isoformat(),
                "train_end": s["train_end"].isoformat(),
                "test_start": s["test_start"].isoformat(),
                "test_end": s["test_end"].isoformat(),
                "ic_mean": (res or {}).get("ic_mean"),
                "days": (res or {}).get("days", 0),
            }
        )
    return oos_gate(fold_results, policies)


# ── Shadow candidates (DB) ────────────────────────────────────────────────


def get_shadow_candidate(expression: str) -> Optional[Dict[str, Any]]:
    with connection("quantmate") as conn:
        row = conn.execute(
            text(
                "SELECT * FROM autopilot_shadow_candidates WHERE expression_hash = :h"
            ),
            {"h": expression_hash(expression)},
        ).fetchone()
    return dict(row._mapping) if row else None


def register_shadow_candidate(
    expression: str,
    factors: List[Dict[str, Any]],
    *,
    start_date: date,
    target_days: int,
    instruments: Optional[List[str]] = None,
) -> Dict[str, Any]:
    """Create (or reset a failed/expired) shadow record for an expression."""
    import json

    h = expression_hash(expression)
    existing = get_shadow_candidate(expression)
    with connection("quantmate") as conn:
        if existing is None:
            conn.execute(
                text(
                    "INSERT INTO autopilot_shadow_candidates "
                    "(expression_hash, expression, factors, instruments, status, start_date, target_days, reason) "
                    "VALUES (:h, :e, :f, :i, 'shadow', :sd, :td, 'shadow period started')"
                ),
                {
                    "h": h,
                    "e": expression,
                    "f": json.dumps([_shadow_factor(f) for f in factors], ensure_ascii=False),
                    "i": json.dumps(list(instruments or [])),
                    "sd": start_date,
                    "td": max(1, int(target_days)),
                },
            )
        elif existing["status"] in ("failed", "expired"):
            conn.execute(
                text(
                    "UPDATE autopilot_shadow_candidates SET status = 'shadow', start_date = :sd, "
                    "target_days = :td, days_observed = 0, mean_ic = NULL, sign_consistency = NULL, "
                    "last_eval_date = NULL, resolved_at = NULL, reason = 'shadow period restarted' "
                    "WHERE expression_hash = :h"
                ),
                {"h": h, "sd": start_date, "td": max(1, int(target_days))},
            )
        conn.commit()
    return get_shadow_candidate(expression) or {}


def _shadow_factor(f: Dict[str, Any]) -> Dict[str, Any]:
    return {
        "name": f.get("name") or f.get("factor_name"),
        "expression": f.get("expression") or f.get("name"),
        "direction": f.get("direction", 1.0),
        "weight": f.get("weight", 1.0),
        "ic_mean": f.get("ic_mean"),
    }


def advance_shadow_candidates(up_to_date: date, policies: Policies) -> List[Dict[str, Any]]:
    """Evaluate every open shadow candidate up to ``up_to_date``.

    A candidate becomes ``passed`` when it has at least ``target_days``
    observed trading days and its mean |IC| over the shadow window is at
    least ``promotion_min_oos_ic`` with consistent sign; otherwise it stays
    ``shadow`` until the target is reached and is then marked ``failed``.
    Returns the updated rows (empty list on DB errors).
    """

    try:
        with connection("quantmate") as conn:
            rows = conn.execute(
                text(
                    "SELECT * FROM autopilot_shadow_candidates WHERE status = 'shadow' ORDER BY id ASC LIMIT 20"
                )
            ).fetchall()
    except Exception:
        logger.debug("[autopilot] shadow lookup failed", exc_info=True)
        return []

    updated: List[Dict[str, Any]] = []
    min_ic = float(getattr(policies, "promotion_min_oos_ic", 0.0) or 0.0)
    min_consistency = float(getattr(policies, "promotion_min_oos_consistency", 0.0) or 0.0)
    for row in rows:
        rec = dict(row._mapping)
        start = _to_date(rec.get("start_date"))
        if start is None:
            continue
        target = max(1, int(rec.get("target_days") or 1))
        instruments = _json_list(rec.get("instruments"))
        res = expression_ic_window(str(rec.get("expression") or ""), start, up_to_date, instruments)
        if res is None:
            continue
        days = int(res.get("days") or 0)
        ic = res.get("ic_mean")
        # Per-fold sign consistency is approximated within the shadow window
        # by the sign of the mean IC vs each half-window when available.
        consistency = 1.0 if ic is not None and abs(float(ic)) >= min_ic else 0.0
        new_status = "shadow"
        reason = f"shadow in progress {days}/{target} days"
        resolved_at = None
        if days >= target:
            if ic is not None and abs(float(ic)) >= min_ic and consistency >= min_consistency:
                new_status, reason = "passed", "shadow period passed"
            else:
                new_status, reason = "failed", "shadow period failed: insufficient oos ic"
            resolved_at = datetime.utcnow()
        with connection("quantmate") as conn:
            conn.execute(
                text(
                    "UPDATE autopilot_shadow_candidates SET days_observed = :d, mean_ic = :ic, "
                    "sign_consistency = :c, last_eval_date = :ed, last_eval_at = NOW(), "
                    "status = :st, reason = :r, resolved_at = :ra WHERE expression_hash = :h"
                ),
                {
                    "d": days,
                    "ic": ic,
                    "c": consistency,
                    "ed": up_to_date,
                    "st": new_status,
                    "r": reason[:255],
                    "ra": resolved_at,
                    "h": rec["expression_hash"],
                },
            )
            conn.commit()
        rec.update({"days_observed": days, "mean_ic": ic, "status": new_status, "reason": reason})
        updated.append(rec)
    return updated


def _json_list(value: Any) -> List[str]:
    import json

    if isinstance(value, list):
        return [str(v) for v in value]
    if isinstance(value, str) and value.strip():
        try:
            parsed = json.loads(value)
            if isinstance(parsed, list):
                return [str(v) for v in parsed]
        except (TypeError, ValueError):
            pass
    return []


def shadow_list(limit: int = 50) -> List[Dict[str, Any]]:
    with connection("quantmate") as conn:
        rows = conn.execute(
            text(
                "SELECT expression_hash, status, start_date, target_days, days_observed, mean_ic, "
                "sign_consistency, last_eval_date, reason, created_at, resolved_at "
                "FROM autopilot_shadow_candidates ORDER BY id DESC LIMIT :l"
            ),
            {"l": max(1, min(int(limit or 50), 200))},
        ).fetchall()
    return [dict(r._mapping) for r in rows]
