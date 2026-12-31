"""Experiment ledger for the autopilot research loop (SPEC-V3-004).

Every research round is recorded as one experiment row:

    hypothesis → data version → backtest → OOS → shadow → live conclusion

so a decision can be traced back to the evidence that produced it (which data
snapshot, which metrics, which gate rejected it or let it through, what
happened live afterwards).
"""

from __future__ import annotations

import json
import logging
from typing import Any, Dict, List, Optional

from sqlalchemy import text

from app.infrastructure.db.connections import connection

logger = logging.getLogger(__name__)

_OUTCOMES = ("deployed", "rejected", "shadowing", "held", "failed")


def _dumps(value: Any) -> Optional[str]:
    if value is None:
        return None
    try:
        return json.dumps(value, ensure_ascii=False, default=str)
    except (TypeError, ValueError):
        return None


def _parse(value: Any) -> Any:
    if isinstance(value, (dict, list)):
        return value
    if isinstance(value, str) and value.strip():
        try:
            return json.loads(value)
        except (TypeError, ValueError):
            return None
    return None


def build_hypothesis(factors: List[Dict[str, Any]], notes: Optional[str] = None) -> str:
    names = [str(f.get("name") or f.get("factor_name") or "?") for f in factors or []]
    base = f"combined alpha of {len(names)} factors ({', '.join(names[:8])}) achieves positive risk-adjusted return out-of-sample"
    return (base + (f"; {notes}" if notes else ""))[:500]


def record_experiment(
    run_id: str,
    *,
    hypothesis: Optional[str] = None,
    data_version: Optional[Dict[str, Any]] = None,
    research_window: Optional[List[str]] = None,
    factors: Optional[List[Dict[str, Any]]] = None,
    expression_hash: Optional[str] = None,
    backtest_job_id: Optional[str] = None,
    backtest_metrics: Optional[Dict[str, Any]] = None,
    oos_result: Optional[Dict[str, Any]] = None,
    shadow_result: Optional[Dict[str, Any]] = None,
    allocation: Optional[Dict[str, Any]] = None,
    outcome: Optional[str] = None,
    conclusion: Optional[str] = None,
    live_feedback: Optional[Any] = None,
) -> Optional[dict]:
    """Insert or update the experiment row for ``run_id``."""
    window = None
    if research_window:
        window = f"{research_window[0]}..{research_window[-1]}"[:64]
    try:
        with connection("quantmate") as conn:
            existing = conn.execute(
                text("SELECT id FROM autopilot_experiments WHERE run_id = :r"), {"r": run_id}
            ).fetchone()
            if existing is None:
                conn.execute(
                    text(
                        "INSERT INTO autopilot_experiments "
                        "(run_id, hypothesis, data_version, research_window, factors, expression_hash, "
                        " backtest_job_id, backtest_metrics, oos_result, shadow_result, allocation, "
                        " outcome, conclusion, live_feedback) "
                        "VALUES (:run_id, :hyp, :dv, :rw, :f, :eh, :bj, :bm, :oos, :sh, :al, :oc, :cc, :lf)"
                    ),
                    {
                        "run_id": run_id,
                        "hyp": (hypothesis or "")[:500] or None,
                        "dv": _dumps(data_version),
                        "rw": window,
                        "f": _dumps(
                            [
                                {
                                    "name": f.get("name") or f.get("factor_name"),
                                    "direction": f.get("direction"),
                                    "weight": f.get("weight"),
                                    "ic_mean": f.get("ic_mean"),
                                }
                                for f in (factors or [])
                            ]
                        ),
                        "eh": expression_hash,
                        "bj": backtest_job_id,
                        "bm": _dumps(backtest_metrics),
                        "oos": _dumps(_trim_oos(oos_result)),
                        "sh": _dumps(shadow_result),
                        "al": _dumps(allocation),
                        "oc": outcome,
                        "cc": conclusion,
                        "lf": _dumps(live_feedback),
                    },
                )
            else:
                sets = ["updated_at = NOW()"]
                params: Dict[str, Any] = {"r": run_id}
                optional = {
                    "hypothesis": ("hyp", (hypothesis or "")[:500] or None),
                    "data_version": ("dv", _dumps(data_version)),
                    "research_window": ("rw", window),
                    "backtest_job_id": ("bj", backtest_job_id),
                    "backtest_metrics": ("bm", _dumps(backtest_metrics)),
                    "oos_result": ("oos", _dumps(_trim_oos(oos_result))),
                    "shadow_result": ("sh", _dumps(shadow_result)),
                    "allocation": ("al", _dumps(allocation)),
                    "outcome": ("oc", outcome),
                    "conclusion": ("cc", conclusion),
                    "live_feedback": ("lf", _dumps(live_feedback)),
                }
                for col, (ph, val) in optional.items():
                    if val is not None:
                        sets.append(f"{col} = :{ph}")
                        params[ph] = val
                if factors:
                    sets.append("factors = :f")
                    params["f"] = _dumps(
                        [
                            {
                                "name": f.get("name") or f.get("factor_name"),
                                "direction": f.get("direction"),
                                "weight": f.get("weight"),
                                "ic_mean": f.get("ic_mean"),
                            }
                            for f in factors
                        ]
                    )
                conn.execute(
                    text(f"UPDATE autopilot_experiments SET {', '.join(sets)} WHERE run_id = :r"), params
                )
            conn.commit()
    except Exception:
        logger.warning("[autopilot] failed to record experiment for %s", run_id, exc_info=True)
        return None
    return get_experiment(run_id)


def _trim_oos(oos: Optional[Dict[str, Any]]) -> Optional[Dict[str, Any]]:
    """Keep the OOS record compact for storage (drop bulky fold details)."""
    if not isinstance(oos, dict):
        return oos
    trimmed = {k: v for k, v in oos.items() if k != "folds_detail"}
    if oos.get("folds_detail"):
        trimmed["fold_test_ic"] = [
            f.get("ic_mean") for f in oos["folds_detail"] if isinstance(f, dict)
        ]
    return trimmed


def get_experiment(run_id: str) -> Optional[Dict[str, Any]]:
    with connection("quantmate") as conn:
        row = conn.execute(
            text("SELECT * FROM autopilot_experiments WHERE run_id = :r"), {"r": run_id}
        ).fetchone()
    if not row:
        return None
    return _hydrate(dict(row._mapping))


def list_experiments(limit: int = 30, outcome: Optional[str] = None) -> List[Dict[str, Any]]:
    sql = "SELECT * FROM autopilot_experiments"
    params: Dict[str, Any] = {"l": max(1, min(int(limit or 30), 200))}
    if outcome:
        sql += " WHERE outcome = :oc"
        params["oc"] = outcome
    sql += " ORDER BY id DESC LIMIT :l"
    with connection("quantmate") as conn:
        rows = conn.execute(text(sql), params).fetchall()
    return [_hydrate(dict(r._mapping)) for r in rows]


def _hydrate(row: Dict[str, Any]) -> Dict[str, Any]:
    for key in ("data_version", "factors", "backtest_metrics", "oos_result", "shadow_result", "allocation", "live_feedback"):
        if key in row:
            row[key] = _parse(row[key])
    for key in ("created_at", "updated_at"):
        if row.get(key) is not None:
            row[key] = str(row[key])
    return row
