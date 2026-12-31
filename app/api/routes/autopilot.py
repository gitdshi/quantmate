"""Autopilot closed-loop read-only routes (SPEC-V2-011).

Exposes the orchestrator's persisted state so the loop is observable and
operable without SSH: current status, stage history, decisions (including
rejections and feedback), live feedback and deployment analytics.
"""

from __future__ import annotations

from typing import Any, Optional

from fastapi import APIRouter, Depends, Query

from app.api.models.user import TokenData
from app.api.services.auth_service import get_current_user
from app.domains.autopilot.attribution import (
    deployment_analytics,
    get_active_deployment,
    recent_factor_feedback,
)
from app.domains.autopilot.dao.autopilot_dao import AutopilotDao
from app.domains.autopilot.policies import Policies
from app.domains.autopilot.resolvers import resolve_paper_account, resolve_user_id

router = APIRouter(prefix="/autopilot", tags=["Autopilot"])


@router.get("/status")
def autopilot_status(current_user: TokenData = Depends(get_current_user)) -> dict[str, Any]:
    from app.domains.autopilot.orchestrator import AutopilotOrchestrator

    return AutopilotOrchestrator().status_report()


@router.get("/runs")
def autopilot_runs(
    limit: int = Query(20, ge=1, le=100),
    current_user: TokenData = Depends(get_current_user),
) -> dict[str, Any]:
    dao = AutopilotDao()
    return {"runs": dao.list_runs(limit=limit)}


@router.get("/runs/{run_id}/stages")
def autopilot_run_stages(
    run_id: str,
    current_user: TokenData = Depends(get_current_user),
) -> dict[str, Any]:
    dao = AutopilotDao()
    run = dao.get_run(run_id)
    if not run:
        return {"run": None, "stages": []}
    return {"run": run, "stages": dao.list_stages(run_id)}


@router.get("/decisions")
def autopilot_decisions(
    limit: int = Query(50, ge=1, le=200),
    current_user: TokenData = Depends(get_current_user),
) -> dict[str, Any]:
    dao = AutopilotDao()
    return {"decisions": dao.list_decisions(limit=limit)}


@router.get("/feedback")
def autopilot_feedback(current_user: TokenData = Depends(get_current_user)) -> dict[str, Any]:
    policies = Policies.load()
    return {
        "excluded_factors": recent_factor_feedback(policies),
        "max_age_days": policies.feedback_max_age_days,
    }


@router.get("/analytics")
def autopilot_analytics(
    include_attribution: bool = Query(False),
    current_user: TokenData = Depends(get_current_user),
) -> dict[str, Any]:
    policies = Policies.load()
    user_id = resolve_user_id(policies)
    account_id = resolve_paper_account(user_id, policies)
    active = get_active_deployment(account_id, user_id)
    if not active:
        return {"status": "no_active_deployment", "account_id": account_id}
    analytics = deployment_analytics(
        user_id, account_id, deployment_id=int(active["id"]), include_attribution=include_attribution
    )
    return {"account_id": account_id, "analytics": analytics}
