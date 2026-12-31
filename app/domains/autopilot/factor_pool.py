"""Evergreen factor pool with lifecycle states (SPEC-V3-001).

Lifecycle: ``candidate → probation → production → retired``.

* ``candidate``  — newly mined factor, not yet qualified
* ``probation``  — passed screening, eligible for selection/backtest
* ``production`` — part of a live deployment
* ``retired``    — eliminated by live feedback (or manual retirement); never
  selected again until explicitly ``reactivate``-d

State transitions live in the pure ``next_status`` function; the DB helpers
persist them on ``autopilot_factor_pool``. All DB helpers are best-effort and
swallow connection errors at call sites (the orchestrator wraps them) so a
missing pool never breaks the daily loop.
"""

from __future__ import annotations

import logging
from datetime import datetime
from typing import Any, Dict, Iterable, List, Optional

from sqlalchemy import text

from app.infrastructure.db.connections import connection

logger = logging.getLogger(__name__)

LIFECYCLE = ("candidate", "probation", "production", "retired")

# event -> {current_status: next_status}
_TRANSITIONS: Dict[str, Dict[str, str]] = {
    "qualify": {
        "candidate": "probation",
        "probation": "probation",
        "production": "production",
        "retired": "retired",
    },
    "fail_screen": {
        "candidate": "candidate",
        "probation": "candidate",
        "production": "production",
        "retired": "retired",
    },
    "deploy": {
        "candidate": "production",
        "probation": "production",
        "production": "production",
        "retired": "retired",
    },
    "undeploy": {
        "candidate": "candidate",
        "probation": "probation",
        "production": "probation",
        "retired": "retired",
    },
    "eliminate": {
        "candidate": "retired",
        "probation": "retired",
        "production": "retired",
        "retired": "retired",
    },
    "retire": {
        "candidate": "retired",
        "probation": "retired",
        "production": "retired",
        "retired": "retired",
    },
    "reactivate": {
        "candidate": "probation",
        "probation": "probation",
        "production": "production",
        "retired": "probation",
    },
}


def next_status(current: str, event: str) -> str:
    """Pure lifecycle transition. Unknown events / statuses return ``current``."""
    if current not in LIFECYCLE:
        current = "candidate"
    table = _TRANSITIONS.get((event or "").strip()) or {}
    return table.get(current, current)


# ── DB helpers ────────────────────────────────────────────────────────────


def _parse_json(value: Any) -> Any:
    if isinstance(value, (dict, list)):
        return value
    if isinstance(value, str) and value.strip():
        import json

        try:
            return json.loads(value)
        except (TypeError, ValueError):
            return {}
    return {}


def pool_snapshot(status: Optional[str] = None, limit: int = 200) -> List[Dict[str, Any]]:
    """List pool entries, optionally filtered by lifecycle status."""
    sql = (
        "SELECT factor_name, expression, source, status, ic_mean, ic_ir, rank_ir, turnover, "
        "qualify_count, deploy_count, first_seen_at, promoted_at, retired_at, status_reason "
        "FROM autopilot_factor_pool"
    )
    params: Dict[str, Any] = {"limit": max(1, min(int(limit or 200), 1000))}
    if status:
        sql += " WHERE status = :status"
        params["status"] = status
    sql += " ORDER BY (status = 'production') DESC, ABS(COALESCE(ic_ir, 0)) DESC, id DESC LIMIT :limit"
    with connection("quantmate") as conn:
        rows = conn.execute(text(sql), params).fetchall()
    return [dict(r._mapping) for r in rows]


def pool_summary() -> Dict[str, int]:
    """Counts per lifecycle status (missing statuses reported as 0)."""
    out = {s: 0 for s in LIFECYCLE}
    with connection("quantmate") as conn:
        rows = conn.execute(
            text("SELECT status, COUNT(*) AS n FROM autopilot_factor_pool GROUP BY status")
        ).fetchall()
    for r in rows:
        if r.status in out:
            out[r.status] = int(r.n or 0)
    return out


def retired_factor_names() -> Dict[str, str]:
    """``{factor_name: reason}`` for every retired factor (never select again)."""
    with connection("quantmate") as conn:
        rows = conn.execute(
            text("SELECT factor_name, status_reason FROM autopilot_factor_pool WHERE status = 'retired'")
        ).fetchall()
    return {
        str(r.factor_name): str(r.status_reason or "retired in factor pool")
        for r in rows
        if r.factor_name
    }


def production_factor_names() -> List[str]:
    with connection("quantmate") as conn:
        rows = conn.execute(
            text("SELECT factor_name FROM autopilot_factor_pool WHERE status = 'production'")
        ).fetchall()
    return [str(r.factor_name) for r in rows if r.factor_name]


def _get_status(conn, name: str) -> Optional[str]:
    row = conn.execute(
        text("SELECT status FROM autopilot_factor_pool WHERE factor_name = :n"), {"n": name}
    ).fetchone()
    return str(row.status) if row else None


def apply_event(name: str, event: str, *, reason: Optional[str] = None, source: str = "alpha158") -> Optional[str]:
    """Apply a lifecycle event to one factor; returns the new status."""
    if not name:
        return None
    with connection("quantmate") as conn:
        current = _get_status(conn, name)
        if current is None:
            conn.execute(
                text(
                    "INSERT INTO autopilot_factor_pool (factor_name, source, status, status_reason) "
                    "VALUES (:n, :s, 'candidate', :r)"
                ),
                {"n": name, "s": source, "r": reason and reason[:255]},
            )
            current = "candidate"
        new = next_status(current, event)
        now = datetime.utcnow()
        sets = ["status = :st", "status_reason = :r"]
        params: Dict[str, Any] = {"n": name, "st": new, "r": (reason or event)[:255]}
        if new != current:
            sets.append("updated_at = :now")
            params["now"] = now
            if new == "production":
                sets.append("promoted_at = COALESCE(promoted_at, :now)")
                sets.append("deploy_count = deploy_count + 1")
            if new == "probation" and event == "qualify":
                sets.append("qualify_count = qualify_count + 1")
            if new == "retired":
                sets.append("retired_at = :now")
        conn.execute(
            text(f"UPDATE autopilot_factor_pool SET {', '.join(sets)} WHERE factor_name = :n"), params
        )
        conn.commit()
    return new


def sync_candidates(
    factors: Iterable[Dict[str, Any]],
    *,
    source: str = "alpha158",
    qualified: bool = True,
) -> Dict[str, str]:
    """Upsert selected/mined factors into the pool and advance their lifecycle.

    New factors start as ``candidate``; when ``qualified`` they immediately
    move to ``probation`` (they passed screening). Retired factors are left
    retired — only an explicit reactivation brings them back. Returns
    ``{name: status}`` for processed factors.
    """
    result: Dict[str, str] = {}
    now = datetime.utcnow()
    with connection("quantmate") as conn:
        for f in factors or []:
            name = str(f.get("name") or f.get("factor_name") or "").strip()
            if not name:
                continue
            expr = str(f.get("expression") or name)
            current = _get_status(conn, name)
            if current is None:
                new = "probation" if qualified else "candidate"
                conn.execute(
                    text(
                        "INSERT INTO autopilot_factor_pool "
                        "(factor_name, expression, source, status, ic_mean, ic_ir, rank_ir, turnover, "
                        " qualify_count, first_seen_at, status_reason) "
                        "VALUES (:n, :e, :s, :st, :ic, :ir, :rir, :to, :qc, :now, :reason)"
                    ),
                    {
                        "n": name,
                        "e": expr[:2000],
                        "s": source,
                        "st": new,
                        "ic": _float(f.get("ic_mean")),
                        "ir": _float(f.get("ic_ir")),
                        "rir": _float(f.get("rank_ir", f.get("ic_ir"))),
                        "to": _float(f.get("turnover")),
                        "qc": 1 if qualified else 0,
                        "now": now,
                        "reason": "selected by screening" if qualified else "new candidate",
                    },
                )
            else:
                event = "qualify" if qualified else "fail_screen"
                new = next_status(current, event)
                sets = [
                    "expression = :e",
                    "ic_mean = COALESCE(:ic, ic_mean)",
                    "ic_ir = COALESCE(:ir, ic_ir)",
                    "rank_ir = COALESCE(:rir, rank_ir)",
                    "turnover = COALESCE(:to, turnover)",
                ]
                params = {
                    "n": name,
                    "e": expr[:2000],
                    "ic": _float(f.get("ic_mean")),
                    "ir": _float(f.get("ic_ir")),
                    "rir": _float(f.get("rank_ir", f.get("ic_ir"))),
                    "to": _float(f.get("turnover")),
                }
                if new != current:
                    sets.extend(["status = :st", "status_reason = :r", "updated_at = :now"])
                    params.update(
                        {
                            "st": new,
                            "r": "passed screening" if qualified else "failed screening",
                            "now": now,
                        }
                    )
                    if event == "qualify":
                        sets.append("qualify_count = qualify_count + 1")
                    if new == "retired":
                        sets.append("retired_at = :now")
                conn.execute(
                    text(f"UPDATE autopilot_factor_pool SET {', '.join(sets)} WHERE factor_name = :n"),
                    params,
                )
            result[name] = new
        conn.commit()
    return result


def mark_deployed(names: Iterable[str], *, source: str = "alpha158") -> Dict[str, str]:
    """Mark factors part of a live deployment as ``production``."""
    out: Dict[str, str] = {}
    for name in names or []:
        name = str(name or "").strip()
        if not name:
            continue
        out[name] = apply_event(name, "deploy", reason="deployed to paper account", source=source) or "candidate"
    return out


def retire_factors(names: Iterable[str], *, reason: str = "eliminated by live feedback") -> Dict[str, str]:
    out: Dict[str, str] = {}
    for name in names or []:
        name = str(name or "").strip()
        if not name:
            continue
        out[name] = apply_event(name, "eliminate", reason=reason) or "retired"
    return out


def _float(value: Any) -> Optional[float]:
    if value is None:
        return None
    try:
        return float(value)
    except (TypeError, ValueError):
        return None
