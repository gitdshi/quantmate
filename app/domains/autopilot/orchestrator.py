"""Autopilot orchestrator: daily DAG state machine + CLI entry point.

Wires the existing atomic capabilities (Qlib ingest, factor mining/backtest,
decision engine, deploy bridge, settlement/analytics) into a single ordered
loop, persisted through :class:`AutopilotDao`.

Usage::

    python -m app.domains.autopilot.orchestrator --once          # run full DAG now
    python -m app.domains.autopilot.orchestrator --daemon        # scheduled loop
    python -m app.domains.autopilot.orchestrator --stage e1_settlement
    python -m app.domains.autopilot.orchestrator --status

Idempotency: a stage already ``success`` is skipped on re-run, so repeated
``--once`` invocations do not double-deploy. Heavy research steps (factor
mining / factor backtest) are dispatched to the existing RQ worker queues and
polled until completion.
"""

from __future__ import annotations

import argparse
import json
import logging
import time
import uuid
from datetime import datetime, timedelta
from typing import Any, Optional

from app.domains.autopilot.alerts import emit_autopilot_alert
from app.domains.autopilot.attribution import (
    deployment_analytics,
    deployment_factors,
    get_active_deployment,
    recent_factor_feedback,
)
from app.domains.autopilot.dao.autopilot_dao import AutopilotDao
from app.domains.autopilot.decision_engine import evaluate_performance, select_factors
from app.domains.autopilot.deploy_bridge import (
    build_composite_strategy,
    build_combined_expression,
    deploy,
)
from app.domains.autopilot.guardrails import (
    data_quality_gate,
    expected_data_date,
    intraday_circuit_breaker,
    is_kill_switch_active,
)
from app.domains.autopilot.policies import Policies
from app.domains.autopilot.resolvers import (
    get_paper_account,
    resolve_paper_account,
    resolve_user_id,
)
from app.domains.autopilot.schedule import (
    business_date_cn,
    is_trading_day,
    now_cn,
    stage_trigger_time,
)
from app.domains.autopilot.state import (
    STAGE_ORDER,
    TRADING_STAGES,
    RunStatus,
    Stage,
    StageStatus,
    stage_dependencies,
)
from app.infrastructure.db.connections import connection
from sqlalchemy import text

logger = logging.getLogger(__name__)

_POLL_INTERVAL_SECONDS = 10
_JOB_TIMEOUT_SECONDS = 1800

# Research stages that must pass the data-quality gate before running.
# Only the first research stage is gated: R2/R3 depend on R1 and re-checking
# the same data adds no safety (SPEC-V2-001).
_DATA_GATE_STAGES: frozenset[Stage] = frozenset({Stage.FACTOR_MINING})

# Failed-stage retry backoff (SPEC-OPS-002): base seconds multiplied by
# attempt count, capped. Computed from the stage's last ended_at.
_RETRY_BACKOFF_BASE_SECONDS = 300
_RETRY_BACKOFF_MAX_SECONDS = 1800

# Redis mutex so the daemon and manual --once/--stage runs never interleave
# (SPEC-OPS-004).
_LOCK_KEY = "autopilot:orchestrator:lock"
_LOCK_TTL_SECONDS = 7200

# Atomic compare-and-delete: redis-py GET returns bytes, so comparing the
# token in Python (str == bytes is always False) would leak the lock until
# its TTL. Doing it inside Redis avoids the type mismatch entirely.
_RELEASE_LOCK_LUA = """
if redis.call('get', KEYS[1]) == ARGV[1] then
    return redis.call('del', KEYS[1])
else
    return 0
end
"""


def _acquire_orchestrator_lock() -> Optional[str]:
    """Try to take the global orchestrator lock; return the token or None.

    Degrades to "always acquired" when Redis is unreachable so a Redis outage
    never stops the loop entirely (availability over strict mutual exclusion).
    """
    try:
        from app.worker.service.config import redis_conn

        token = uuid.uuid4().hex
        if redis_conn.set(_LOCK_KEY, token, nx=True, ex=_LOCK_TTL_SECONDS):
            return token
        return None
    except Exception:
        logger.warning("[autopilot] lock backend unavailable; proceeding without lock")
        return "nolock"


def _release_orchestrator_lock(token: Optional[str]) -> None:
    if not token or token == "nolock":
        return
    try:
        from app.worker.service.config import redis_conn

        redis_conn.eval(_RELEASE_LOCK_LUA, 1, _LOCK_KEY, token)
    except Exception:
        logger.debug("[autopilot] failed to release lock", exc_info=True)


class AutopilotOrchestrator:
    """Executes autopilot stages in dependency order and persists runtime state."""

    def __init__(self, dao: Optional[AutopilotDao] = None) -> None:
        self.dao = dao or AutopilotDao()
        self._last_rdagent_reap_at = 0.0

    # ── Public entry points ─────────────────────────────────────────────

    def run_once(self, start_at: Optional[Stage] = None) -> dict[str, Any]:
        """Run the full DAG (or a suffix) sequentially, ignoring the clock."""
        token = _acquire_orchestrator_lock()
        if token is None:
            return {"status": "busy", "reason": "another orchestrator run holds the lock"}
        try:
            return self._run_once_locked(start_at)
        finally:
            _release_orchestrator_lock(token)

    def _run_once_locked(self, start_at: Optional[Stage] = None) -> dict[str, Any]:
        self.dao.reset_running_runs_to_pending()
        policies = Policies.load()
        if not policies.enabled:
            return {"status": "disabled", "reason": "autopilot.enabled is false"}

        run = self._ensure_run()
        run_id = run["run_id"]
        start_idx = STAGE_ORDER.index(start_at) if start_at else 0

        for stage in STAGE_ORDER[start_idx:]:
            self._execute_stage(run_id, stage, policies, wait_for_data=False)

        self._sync_run_status(run_id)
        return {"status": "done", "run_id": run_id, "stages": self.dao.list_stages(run_id)}

    def run_single(self, stage: Stage) -> dict[str, Any]:
        """Run one stage in isolation (dependency ignored)."""
        token = _acquire_orchestrator_lock()
        if token is None:
            return {"status": "busy", "reason": "another orchestrator run holds the lock"}
        try:
            return self._run_single_locked(stage)
        finally:
            _release_orchestrator_lock(token)

    def _run_single_locked(self, stage: Stage) -> dict[str, Any]:
        self.dao.reset_running_runs_to_pending()
        policies = Policies.load()
        run = self._ensure_run()
        self._execute_stage(run["run_id"], stage, policies, wait_for_data=False)
        self._sync_run_status(run["run_id"])
        return {"status": "done", "run_id": run["run_id"]}

    def run_daemon(self, poll_interval: int = 30) -> None:
        """Scheduled loop: trigger stages once their trigger time passes."""
        self.dao.reset_running_runs_to_pending()
        logger.info("Autopilot orchestrator starting (daemon, poll=%ss)", poll_interval)
        while True:
            try:
                self._tick()
            except Exception:
                logger.exception("Autopilot daemon tick failed")
            time.sleep(poll_interval)

    # ── Scheduling ──────────────────────────────────────────────────────

    def _tick(self) -> None:
        token = _acquire_orchestrator_lock()
        if token is None:
            logger.info("[autopilot] another orchestrator run holds the lock; skipping tick")
            return
        try:
            self._tick_locked()
        finally:
            _release_orchestrator_lock(token)

    def _tick_locked(self) -> None:
        self._maybe_reap_stale_rdagent_runs()

        policies = Policies.load()
        if not policies.enabled:
            return
        business_date = business_date_cn()
        run = self.dao.get_run_for_date(business_date) or self.dao.create_run(business_date)
        run_id = run["run_id"]
        now = now_cn()

        for stage in STAGE_ORDER:
            if now < stage_trigger_time(stage, business_date):
                continue

            if stage in TRADING_STAGES and not is_trading_day(business_date):
                self._ensure_stage_skipped(run_id, stage, "non-trading day")
                continue

            current = self.dao.get_stage(run_id, stage.value)
            if current and current["status"] in {StageStatus.SUCCESS.value, StageStatus.SKIPPED.value}:
                continue

            if current and current["status"] == StageStatus.FAILED.value:
                if not self._should_retry_failed(current, policies, stage, run_id):
                    continue

            # SPEC-V2-006: dependency graph — the trading loop must keep its own
            # rhythm even when the research loop was blocked for the day.
            blocked = False
            for dep in stage_dependencies(stage):
                dep_row = self.dao.get_stage(run_id, dep.value)
                if not dep_row or dep_row["status"] != StageStatus.SUCCESS.value:
                    blocked = True
                    break
            if blocked:
                continue  # wait for dependency

            self._execute_stage(run_id, stage, policies, wait_for_data=True)

        self._sync_run_status(run_id)

    def _maybe_reap_stale_rdagent_runs(self) -> None:
        """Throttled rdagent zombie-run reaping (SPEC-OPS-006, every 10 min)."""
        now = time.time()
        if now - self._last_rdagent_reap_at < 600:
            return
        self._last_rdagent_reap_at = now
        try:
            from app.domains.factors.rdagent_service import reap_stale_rdagent_runs

            reap_stale_rdagent_runs()
        except Exception:
            logger.debug("[autopilot] rdagent reaper failed", exc_info=True)

    def _should_retry_failed(
        self, stage_row: dict[str, Any], policies: Policies, stage: Stage, run_id: str
    ) -> bool:
        """SPEC-OPS-002: retry cap + exponential backoff for FAILED stages."""
        attempt = int(stage_row.get("attempt") or 0)
        if attempt >= policies.stage_max_attempts:
            emit_autopilot_alert(
                f"stage {stage.value} gave up after {attempt} attempts (run {run_id}): {stage_row.get('error')}",
                dedupe_key=f"stage-gaveup:{run_id}:{stage.value}",
            )
            return False

        backoff = min(_RETRY_BACKOFF_BASE_SECONDS * max(attempt, 1), _RETRY_BACKOFF_MAX_SECONDS)
        ended_at = stage_row.get("ended_at")
        if ended_at:
            try:
                ended = ended_at if isinstance(ended_at, datetime) else datetime.fromisoformat(str(ended_at))
                if datetime.utcnow() < ended + timedelta(seconds=backoff):
                    return False
            except (TypeError, ValueError):
                pass
        return True

    # ── Stage execution ─────────────────────────────────────────────────

    def _execute_stage(
        self, run_id: str, stage: Stage, policies: Policies, *, wait_for_data: bool = False
    ) -> None:
        current = self.dao.get_stage(run_id, stage.value)
        if current and current["status"] == StageStatus.SUCCESS.value:
            logger.info("[autopilot %s] stage %s already succeeded; skip", run_id, stage.value)
            return

        # Retry cap applies to manual runs too, so a scripted --once loop
        # cannot spin on a deterministic failure forever (SPEC-OPS-002).
        if current and current["status"] == StageStatus.FAILED.value:
            attempt = int(current.get("attempt") or 0)
            if attempt >= policies.stage_max_attempts:
                emit_autopilot_alert(
                    f"stage {stage.value} gave up after {attempt} attempts (run {run_id}): {current.get('error')}",
                    dedupe_key=f"stage-gaveup:{run_id}:{stage.value}",
                )
                return

        if is_kill_switch_active(policies):
            self._ensure_stage_skipped(run_id, stage, "global kill-switch active")
            return

        if stage in _DATA_GATE_STAGES:
            gate = data_quality_gate(business_date_cn(), policies)
            if not gate["ok"]:
                # SPEC-OPS-001: in daemon mode keep the stage pending and retry
                # on later ticks until the gate deadline; only then give up
                # for the day (with an alert). Manual --once runs skip instead
                # of waiting.
                if wait_for_data and now_cn().hour < policies.data_gate_deadline_hour:
                    logger.info("[autopilot %s] data gate not ready for %s: %s", run_id, stage.value, gate["reason"])
                    self.dao.note_stage_error(run_id, stage.value, f"waiting for data: {gate['reason']}")
                    return
                self._ensure_stage_skipped(run_id, stage, gate["reason"])
                emit_autopilot_alert(
                    f"stage {stage.value} skipped, data gate not ready (run {run_id}): {gate['reason']}",
                    dedupe_key=f"datagate-skip:{run_id}:{stage.value}",
                )
                return

        try:
            self.dao.start_stage(run_id, stage.value)
        except Exception as exc:
            logger.exception("[autopilot %s] failed to start stage %s", run_id, stage.value)
            self.dao.finish_stage(run_id, stage.value, StageStatus.FAILED, error=str(exc))
            return

        try:
            result = self._dispatch(run_id, stage, policies)
            self.dao.finish_stage(run_id, stage.value, StageStatus.SUCCESS, result=result)
            logger.info("[autopilot %s] stage %s success", run_id, stage.value)
        except Exception as exc:
            logger.exception("[autopilot %s] stage %s failed", run_id, stage.value)
            self.dao.finish_stage(run_id, stage.value, StageStatus.FAILED, error=str(exc))

    def _ensure_stage_skipped(self, run_id: str, stage: Stage, reason: str) -> None:
        existing = self.dao.get_stage(run_id, stage.value)
        if not existing:
            self.dao.get_or_create_stage(run_id, stage.value)
        self.dao.finish_stage(run_id, stage.value, StageStatus.SKIPPED, error=reason)

    # ── Stage handlers ──────────────────────────────────────────────────

    def _dispatch(self, run_id: str, stage: Stage, policies: Policies) -> dict[str, Any]:
        handlers = {
            Stage.QLIB_INGEST: self._run_qlib_ingest,
            Stage.FACTOR_MINING: self._run_factor_mining,
            Stage.FACTOR_BACKTEST: self._run_factor_backtest,
            Stage.FACTOR_SELECTION: self._run_factor_selection,
            Stage.STRATEGY_DEPLOY: self._run_strategy_deploy,
            Stage.PREMARKET_CHECK: self._run_premarket_check,
            Stage.SETTLEMENT: self._run_settlement,
            Stage.ANALYSIS: self._run_analysis,
            Stage.STRATEGY_ADJUST: self._run_strategy_adjust,
        }
        return handlers[stage](run_id, policies)

    def _run_qlib_ingest(self, run_id: str, policies: Policies) -> dict[str, Any]:
        """D2: verify Qlib binary data covers the last completed trading day.

        If stale, rebuild it from tushare (bounded 2-year window) and verify
        again. A silent "data exists" check let Qlib sit 5 months behind while
        the research loop kept backtesting the same static snapshot
        (SPEC-V2-008).
        """
        from app.infrastructure.qlib.data_converter import convert_to_qlib_format
        from app.infrastructure.qlib.qlib_config import get_qlib_data_range

        expected = expected_data_date(business_date_cn())
        current = self._qlib_calendar_range() or get_qlib_data_range()
        if current and str(current[1]) >= expected.isoformat():
            return {"data_range": [str(current[0]), str(current[1])], "expected": expected.isoformat(), "converted": False}

        start = expected - timedelta(days=730)
        logger.info(
            "[autopilot %s] Qlib data stale (range=%s expected=%s); converting %s..%s",
            run_id,
            current,
            expected,
            start,
            expected,
        )
        summary = convert_to_qlib_format(start_date=start, end_date=expected, use_akshare_supplement=False)
        after = self._qlib_calendar_range() or get_qlib_data_range()
        if not after or str(after[1]) < expected.isoformat():
            raise RuntimeError(
                f"Qlib conversion finished but data range {after} is still behind expected {expected}"
            )
        return {
            "data_range": [str(after[0]), str(after[1])],
            "expected": expected.isoformat(),
            "converted": True,
            "conversion": summary,
        }

    def _qlib_calendar_range(self) -> Optional[tuple[str, str]]:
        """Read the Qlib day calendar straight from disk (bypasses any cached D.calendar)."""
        from pathlib import Path

        from app.infrastructure.qlib.qlib_config import QLIB_DATA_DIR

        cal_file = Path(QLIB_DATA_DIR) / "calendars" / "day.txt"
        if not cal_file.exists():
            return None
        try:
            lines = [ln.strip() for ln in cal_file.read_text().splitlines() if ln.strip()]
            if not lines:
                return None

            def _parse(text: str) -> datetime:
                if text.isdigit():
                    return datetime.fromtimestamp(int(text))
                return datetime.fromisoformat(text[:10])

            first, last = _parse(lines[0]), _parse(lines[-1])
            return first.strftime("%Y-%m-%d"), last.strftime("%Y-%m-%d")
        except Exception:
            logger.debug("[autopilot] failed to read qlib calendar", exc_info=True)
            return None

    def _run_factor_mining(self, run_id: str, policies: Policies) -> dict[str, Any]:
        from app.worker.service.factor_tasks import enqueue_factor_pipeline

        user_id = resolve_user_id(policies)
        start_date, end_date = self._research_window(policies)

        job_id = enqueue_factor_pipeline(
            user_id=user_id,
            source="alpha158",
            universe=policies.universe,
            start_date=start_date,
            end_date=end_date,
            auto_promote=False,
            ic_threshold=policies.ic_threshold,
            ir_threshold=policies.ir_threshold,
            top_n=policies.top_n_factor,
        )
        if not job_id:
            raise RuntimeError("Failed to enqueue factor mining pipeline")

        result = self._poll_job(job_id, _JOB_TIMEOUT_SECONDS)
        if result.get("status") == "failed":
            raise RuntimeError(f"Factor mining failed: {result.get('error')}")

        result["job_id"] = job_id
        result["user_id"] = user_id
        return result

    def _run_factor_backtest(self, run_id: str, policies: Policies) -> dict[str, Any]:
        user_id = resolve_user_id(policies)
        candidates = self._load_candidate_factors(user_id, policies.universe)
        if not candidates:
            raise RuntimeError("No candidate factors found; run factor mining first")

        # Backtest exactly the portfolio that selection would deploy: same
        # factor set, same directions, same weights (SPEC-V2-009). Without
        # this, r2 backtested a 10-factor equal-weight mix while r4 deployed a
        # 6-factor re-weighted one — the evidence did not describe the product.
        excluded = recent_factor_feedback(policies)
        selection = select_factors(
            candidates,
            policies,
            previous_factors=self._previous_selected_factors(),
            excluded_factors=excluded,
        )
        factors = selection["factors"]
        if not factors:
            raise RuntimeError(
                f"No factors passed selection ({len(selection['rejected'])} rejected); nothing to backtest"
            )

        expression = build_combined_expression(factors)
        start_date, end_date = self._research_window(policies)

        request_payload: dict[str, Any] = {
            "subject_type": "factor",
            "subject_id": None,
            "subject_name": "Autopilot Candidate Portfolio",
            "start_date": start_date,
            "end_date": end_date,
            "benchmark": "000300.SH",
            "initial_capital": 1_000_000.0,
            "costs": {},
            "profile": {
                "expression": expression,
                "universe": {"preset": policies.universe},
                "top_n": policies.top_n_factor,
                "forward_periods": 1,
                "market_constraints": {
                    "t_plus_one": True,
                    "limit_up_down": True,
                    "lot_size": 100,
                },
            },
        }

        job_id = self._enqueue_factor_backtest(user_id, request_payload)
        if not job_id:
            raise RuntimeError("Failed to enqueue factor backtest")

        result = self._poll_job(job_id, _JOB_TIMEOUT_SECONDS)
        if result.get("status") == "failed":
            raise RuntimeError(f"Factor backtest failed: {result.get('error')}")

        result["job_id"] = job_id
        result["candidate_factors"] = [f["name"] for f in factors]
        result["selected_factors"] = factors
        result["selection_rejected"] = selection["rejected"]
        result["selection_excluded"] = excluded
        result["expression"] = expression
        result["research_window"] = [start_date, end_date]
        return result

    def _run_factor_selection(self, run_id: str, policies: Policies) -> dict[str, Any]:
        user_id = resolve_user_id(policies)
        candidates = self._load_candidate_factors(user_id, policies.universe)
        if not candidates:
            raise RuntimeError("No candidate factors found; run factor mining first")

        # Reuse the exact selection that r2 backtested (so the deployed mix is
        # the backtested mix). Only recompute when r2 is unavailable.
        backtest = self.dao.get_stage_result(run_id, Stage.FACTOR_BACKTEST.value) or {}
        previous_names = self._previous_selected_factors()
        excluded = recent_factor_feedback(policies)
        if backtest.get("selected_factors"):
            factors = backtest["selected_factors"]
            rejected = backtest.get("selection_rejected") or []
            selection_source = "reused_from_backtest"
        else:
            result = select_factors(
                candidates,
                policies,
                previous_factors=previous_names,
                excluded_factors=excluded,
            )
            factors, rejected = result["factors"], result["rejected"]
            selection_source = "computed"

        self.dao.record_decision(
            run_id,
            decision_type="factor_selection",
            action="select",
            subject_type="factor",
            input_summary={
                "selected": [f["name"] for f in factors],
                "rejected_count": len(rejected),
                "live_feedback_excluded": excluded,
                "source": selection_source,
                "thresholds": {
                    "ic_threshold": policies.ic_threshold,
                    "ir_threshold": policies.ir_threshold,
                    "turnover_cap": policies.turnover_cap,
                    "top_n_factor": policies.top_n_factor,
                },
            },
            reason=f"selected {len(factors)} factors from {len(candidates)} candidates",
        )
        return {"factors": factors, "rejected": rejected, "excluded": excluded}

    def _run_strategy_deploy(self, run_id: str, policies: Policies) -> dict[str, Any]:
        selection = self.dao.get_stage_result(run_id, Stage.FACTOR_SELECTION.value) or {}
        factors = selection.get("factors") or []
        if not factors:
            raise RuntimeError("No selected factors; cannot build deployment")

        user_id = resolve_user_id(policies)
        account_id = resolve_paper_account(user_id, policies)

        backtest = self.dao.get_stage_result(run_id, Stage.FACTOR_BACKTEST.value) or {}
        metrics = backtest.get("metrics") or {}
        backtest_expression = backtest.get("expression") or ""
        deployment_expression = build_combined_expression(factors)

        # No-churn rule (SPEC-V2-010): if the exact same factor mix is already
        # live on the autopilot account, keep it instead of redeploying daily
        # (which used to supersede the deployment and reset its evaluation
        # window every single day).
        active = get_active_deployment(account_id, user_id)
        if active:
            active_factors = deployment_factors(active)
            active_expression = build_combined_expression(active_factors) if active_factors else ""
            if active_expression and active_expression == deployment_expression:
                self.dao.record_decision(
                    run_id,
                    decision_type="deploy",
                    action="hold",
                    subject_type="deployment",
                    subject_id=str(active["id"]),
                    input_summary={
                        "reused_deployment_id": active["id"],
                        "composite_strategy_id": active.get("composite_strategy_id"),
                        "paper_account_id": account_id,
                        "factors": [f["name"] for f in factors],
                    },
                    reason="unchanged factor mix already deployed; keeping the running deployment",
                )
                return {
                    "composite_strategy_id": active.get("composite_strategy_id"),
                    "deployment": {
                        "success": True,
                        "reused": True,
                        "deployment_id": active["id"],
                    },
                }

        universe_symbols = self._resolve_universe(policies, business_date_cn())
        composite = build_composite_strategy(user_id, factors, universe_symbols, policies)

        overlap_days = 0
        window = backtest.get("research_window") or []
        if len(window) == 2:
            try:
                overlap_days = (
                    datetime.fromisoformat(str(window[1])) - datetime.fromisoformat(str(window[0]))
                ).days
            except (TypeError, ValueError):
                overlap_days = 0

        deployment = deploy(
            user_id=user_id,
            composite_strategy_id=composite["id"],
            paper_account_id=account_id,
            selected_factors=factors,
            policies=policies,
            source_backtest_job_id=backtest.get("job_id"),
            backtest_metrics=metrics,
            backtest_expression=backtest_expression,
            deployment_expression=deployment_expression,
            min_overlap_days=overlap_days,
        )

        approval = deployment.get("approval_status", "auto")
        success = bool(deployment.get("success"))
        if success:
            action = "deploy"
        elif approval == "rejected":
            action = "reject"
        else:
            action = "hold"

        self.dao.record_decision(
            run_id,
            decision_type="deploy",
            action=action,
            subject_type="composite_strategy",
            subject_id=str(composite["id"]),
            input_summary={
                "composite_strategy_id": composite["id"],
                "paper_account_id": account_id,
                "factors": [f["name"] for f in factors],
                "weights": {f["name"]: f.get("weight") for f in factors},
                "backtest_metrics": metrics,
                "backtest_expression": backtest_expression[:500],
                "risk_summary": deployment.get("risk_summary") or {},
                "research_window": window,
            },
            reason=deployment.get("error")
            or f"deployed (deployment_id={deployment.get('deployment_id')})",
            approval_status=approval,
        )
        if not success:
            # Rejected by the promotion gate or held for approval — surface via
            # alert (negative results are recorded decisions too, SPEC-V2-002).
            emit_autopilot_alert(
                f"deploy {action} (run {run_id}): {deployment.get('error')} "
                f"[approval={approval}, composite={composite['id']}]",
                level="warning",
                dedupe_key=f"deploy-{action}:{run_id}",
            )
        return {"composite_strategy_id": composite["id"], "deployment": deployment}

    def _run_premarket_check(self, run_id: str, policies: Policies) -> dict[str, Any]:
        if is_kill_switch_active(policies):
            raise RuntimeError("global kill-switch active; cannot trade")

        user_id = resolve_user_id(policies)
        account_id = resolve_paper_account(user_id, policies)
        account = get_paper_account(user_id, account_id)
        if not account:
            raise RuntimeError(f"Paper account {account_id} not found")

        return {
            "account_id": account_id,
            "balance": account.get("balance"),
            "market_value": account.get("market_value"),
            "kill_switch": False,
            "ready": True,
        }

    def _run_settlement(self, run_id: str, policies: Policies) -> dict[str, Any]:
        from app.domains.trading.paper_settlement_service import PaperSettlementService

        return PaperSettlementService().settle_all(business_date_cn())

    def _run_analysis(self, run_id: str, policies: Policies) -> dict[str, Any]:
        """E2: deployment-scoped performance analytics (SPEC-V2-003)."""
        user_id = resolve_user_id(policies)
        account_id = resolve_paper_account(user_id, policies)
        analytics = deployment_analytics(user_id, account_id)
        return {"analytics": analytics, "account_id": account_id}

    def _run_strategy_adjust(self, run_id: str, policies: Policies) -> dict[str, Any]:
        analysis_result = self.dao.get_stage_result(run_id, Stage.ANALYSIS.value) or {}
        analytics = analysis_result.get("analytics", analysis_result) or {}
        deployment_id = analytics.get("deployment_id")

        history = self._load_performance_history(policies, deployment_id=deployment_id)
        action = evaluate_performance(analytics, policies, history=history)

        # Wire the intraday circuit breaker so an equity drawdown / single-day
        # loss forces a stop even when the rolling performance rules would not
        # (SPEC-OPS-009).
        if action["action"] != "stop" and analytics.get("status") == "ok":
            breaker = intraday_circuit_breaker(analytics, policies)
            if breaker.get("stop"):
                action = {
                    "action": "stop",
                    "reason": f"intraday circuit breaker triggered: {breaker.get('reason')}",
                    "feedback": action.get("feedback", []),
                    "thresholds": action.get("thresholds", {}),
                }

        executed: dict[str, Any] = {"executed": False, "detail": None}
        if action["action"] == "stop":
            try:
                user_id = resolve_user_id(policies)
                account_id = resolve_paper_account(user_id, policies)
                executed = self._execute_stop_decision(user_id, account_id, deployment_id=deployment_id)
            except Exception as exc:
                logger.exception("[autopilot %s] failed to execute stop decision", run_id)
                executed = {"executed": False, "detail": f"execution failed: {exc}"}
        elif action["action"] == "reduce":
            executed = {
                "executed": False,
                "detail": "reduce -> factor feedback recorded for the next research cycle",
            }

        feedback = action.get("feedback") or []
        self.dao.record_decision(
            run_id,
            decision_type="adjust",
            action=action["action"],
            subject_type="deployment" if deployment_id else None,
            subject_id=str(deployment_id) if deployment_id else None,
            input_summary={
                "deployment_id": deployment_id,
                "sharpe_ratio": analytics.get("sharpe_ratio"),
                "max_drawdown_pct": analytics.get("max_drawdown_pct"),
                "daily_return_pct": analytics.get("daily_return_pct"),
                "total_return_pct": analytics.get("total_return_pct"),
                "days_observed": analytics.get("days_observed"),
                # Structured feedback persisted so research excludes these
                # factors on the next cycle (SPEC-V2-007).
                "feedback": feedback,
                "thresholds": action.get("thresholds", {}),
                "executed": executed.get("executed"),
                "execution_detail": executed.get("detail"),
            },
            reason=action["reason"],
        )
        if action["action"] == "stop":
            emit_autopilot_alert(
                f"stop decision executed={executed.get('executed')} (run {run_id}): {action['reason']} "
                f"[detail={executed.get('detail')}]",
                dedupe_key=f"stop-decision:{run_id}",
            )
        elif action["action"] == "reduce":
            emit_autopilot_alert(
                f"reduce decision (run {run_id}): {action['reason']} "
                f"[feedback={[f.get('factor') for f in feedback]}]",
                level="warning",
                dedupe_key=f"reduce-decision:{run_id}",
            )
        return {**action, "execution": executed}

    def _execute_stop_decision(
        self, user_id: int, account_id: int, deployment_id: Optional[int] = None
    ) -> dict[str, Any]:
        """Stop the offending deployment (or every running deployment on the account).

        Positions are kept (no forced liquidation); the deployments stop
        producing new orders. The next research cycle redeploys fresh.
        """
        from sqlalchemy import text as _text

        where = "paper_account_id = :paid AND user_id = :uid AND COALESCE(desired_status, status, '') = 'running'"
        params: dict[str, Any] = {"paid": account_id, "uid": user_id}
        if deployment_id:
            where += " AND id = :did"
            params["did"] = deployment_id

        with connection("quantmate") as conn:
            stopped_ids = [
                int(r.id)
                for r in conn.execute(
                    _text(
                        "SELECT id FROM paper_deployments "
                        "WHERE COALESCE(desired_status, status, '') = 'running' AND " + where
                    ),
                    params,
                ).fetchall()
            ]
            if stopped_ids:
                conn.execute(
                    _text(
                        "UPDATE paper_deployments "
                        "SET status = 'stopped', desired_status = 'stopped', "
                        "    runtime_status = CASE WHEN runtime_status IN ('stopped', 'error') "
                        "        THEN runtime_status ELSE 'stopping' END, "
                        "    stopped_at = COALESCE(stopped_at, NOW()) "
                        "WHERE COALESCE(desired_status, status, '') = 'running' AND " + where
                    ),
                    params,
                )
                conn.commit()

        if stopped_ids:
            try:
                from app.domains.trading.paper_runtime_daemon import _publish_deployment_change

                for did in stopped_ids:
                    _publish_deployment_change("stopped", did)
            except Exception:
                logger.debug("[autopilot] failed to publish stop notifications", exc_info=True)

        return {
            "executed": True,
            "detail": f"stopped deployments {stopped_ids} on account {account_id}",
        }

    # ── Helpers ─────────────────────────────────────────────────────────

    def _ensure_run(self) -> dict[str, Any]:
        business_date = business_date_cn()
        return self.dao.get_run_for_date(business_date) or self.dao.create_run(business_date)

    def _research_window(self, policies: Policies) -> tuple[str, str]:
        from app.infrastructure.qlib.qlib_config import get_qlib_data_range

        data_range = get_qlib_data_range()
        if data_range:
            return data_range[0], data_range[1]

        from datetime import timedelta

        end = business_date_cn()
        start = end - timedelta(days=365 * policies.init_backtest_years)
        return start.isoformat(), end.isoformat()

    def _enqueue_factor_backtest(self, user_id: int, request_payload: dict[str, Any]) -> Optional[str]:
        from app.worker.service.config import get_queue

        job_id = f"autopilot-bt-{int(time.time())}"
        job = get_queue("backtest").enqueue(
            "app.domains.factors.backtest_task.run_factor_backtest_task",
            kwargs={
                "job_id": job_id,
                "user_id": user_id,
                "request_payload": request_payload,
            },
            job_id=job_id,
            job_timeout=_JOB_TIMEOUT_SECONDS,
        )
        return job.id if job else None

    def _poll_job(self, job_id: str, timeout: int) -> dict[str, Any]:
        from rq.job import Job

        from app.worker.service.config import redis_conn

        deadline = time.time() + timeout
        while time.time() < deadline:
            try:
                job = Job.fetch(job_id, connection=redis_conn)
            except Exception:
                time.sleep(_POLL_INTERVAL_SECONDS)
                continue

            if job is None:
                time.sleep(_POLL_INTERVAL_SECONDS)
                continue
            if job.is_finished:
                return job.result or {}
            if job.is_failed:
                return {"status": "failed", "error": str(job.exc_info)}
            time.sleep(_POLL_INTERVAL_SECONDS)

        return {"status": "failed", "error": f"job {job_id} timed out after {timeout}s"}

    def _load_candidate_factors(self, user_id: int, universe: str) -> list[dict[str, Any]]:
        """Read the most recent screening run's per-factor metrics."""
        with connection("quantmate") as conn:
            run_row = conn.execute(
                text(
                    "SELECT id FROM factor_screening_results WHERE user_id = :uid "
                    "ORDER BY id DESC LIMIT 1"
                ),
                {"uid": user_id},
            ).fetchone()
            if not run_row:
                return []
            rows = conn.execute(
                text(
                    "SELECT factor_name, ic_mean, rank_ir, expression, metrics "
                    "FROM factor_screening_details WHERE run_id = :rid ORDER BY rank_order ASC"
                ),
                {"rid": run_row[0]},
            ).fetchall()

        candidates: list[dict[str, Any]] = []
        for row in rows:
            metrics = json.loads(row.metrics) if row.metrics else {}
            metrics.setdefault("factor_name", row.factor_name)
            metrics.setdefault("ic_mean", float(row.ic_mean or 0))
            metrics.setdefault("rank_ir", float(row.rank_ir or 0))
            metrics.setdefault("expression", row.expression or "")
            candidates.append(metrics)
        return candidates

    def _candidate_expression(
        self, candidates: list[dict[str, Any]], top_n: int
    ) -> tuple[str, list[dict[str, Any]]]:
        ranked = sorted(
            candidates,
            key=lambda c: abs(float(c.get("rank_ir") or c.get("ic_ir") or 0)),
            reverse=True,
        )[: top_n]

        factors = []
        for c in ranked:
            ic_mean = float(c.get("ic_mean") or 0)
            factors.append(
                {
                    "name": c.get("factor_name") or c.get("name"),
                    "expression": c.get("expression") or "",
                    "direction": 1.0 if ic_mean >= 0 else -1.0,
                    "weight": 1.0,
                }
            )
        return build_combined_expression(factors), factors

    def _resolve_universe(self, policies: Policies, business_date: Any) -> list[str]:
        from app.domains.factors.backtest_task import _resolve_index_universe

        return _resolve_index_universe(policies.universe, business_date)

    def _previous_selected_factors(self) -> list[str]:
        # Best-effort: reuse the factors selected in a prior completed run.
        with connection("quantmate") as conn:
            rows = conn.execute(
                text(
                    "SELECT result FROM autopilot_stages "
                    "WHERE stage = :s AND status = 'success' ORDER BY id DESC LIMIT 1"
                ),
                {"s": Stage.FACTOR_SELECTION.value},
            ).fetchall()
        if not rows or not rows[0][0]:
            return []
        try:
            result = json.loads(rows[0][0])
            return [f.get("name") for f in result.get("factors", []) if f.get("name")]
        except Exception:
            return []

    def _load_performance_history(self, policies: Policies, deployment_id: Any = None) -> list[dict[str, Any]]:
        """Previous E2 analytics snapshots for the same deployment (SPEC-V2-003)."""
        with connection("quantmate") as conn:
            rows = conn.execute(
                text(
                    "SELECT result FROM autopilot_stages "
                    "WHERE stage = :s AND status = 'success' ORDER BY id ASC"
                ),
                {"s": Stage.ANALYSIS.value},
            ).fetchall()
        history: list[dict[str, Any]] = []
        for row in rows:
            try:
                if not row[0]:
                    continue
                result = json.loads(row[0])
                analytics = result.get("analytics", result)
                if deployment_id is not None and analytics.get("deployment_id") != deployment_id:
                    continue
                if analytics.get("status") not in (None, "ok"):
                    continue
                history.append(analytics)
            except Exception:
                continue
        return history

    def _sync_run_status(self, run_id: str) -> None:
        stages = self.dao.list_stages(run_id)
        if not stages:
            return
        statuses = [s["status"] for s in stages]
        if StageStatus.FAILED.value in statuses:
            self.dao.update_run_status(run_id, RunStatus.FAILED)
            return
        if len(stages) < len(STAGE_ORDER):
            return  # still in progress
        if not all(s in {StageStatus.SUCCESS.value, StageStatus.SKIPPED.value} for s in statuses):
            return  # still in progress
        if StageStatus.SUCCESS.value not in statuses:
            # Run finished with every stage skipped: nothing was accomplished.
            # Surface it instead of masking as success (SPEC-OPS-003).
            reasons = "; ".join(
                f"{s['stage']}: {s.get('error') or 'skipped'}" for s in stages if s["status"] == StageStatus.SKIPPED.value
            )
            emit_autopilot_alert(
                f"run {run_id} finished with all stages skipped: {reasons}",
                level="warning",
                dedupe_key=f"all-skipped:{run_id}",
            )
            self.dao.update_run_status(run_id, RunStatus.SKIPPED)
            return
        self.dao.update_run_status(run_id, RunStatus.SUCCESS)

    # ── Status reporting ────────────────────────────────────────────────

    def status_report(self) -> dict[str, Any]:
        policies = Policies.load()
        runs = self.dao.list_runs(limit=10)
        business_date = business_date_cn()
        run = self.dao.get_run_for_date(business_date)
        stages = self.dao.list_stages(run["run_id"]) if run else []
        try:
            gate = data_quality_gate(business_date, policies)
        except Exception as exc:  # status endpoint must not fail on gate errors
            gate = {"ok": False, "reason": f"gate error: {exc}"}

        deployment = None
        account_id: Optional[int] = None
        try:
            user_id = resolve_user_id(policies)
            account_id = resolve_paper_account(user_id, policies)
            active = get_active_deployment(account_id, user_id)
            if active:
                deployment = {
                    "id": active["id"],
                    "composite_strategy_id": active.get("composite_strategy_id"),
                    "strategy_name": active.get("strategy_name"),
                    "status": active.get("status"),
                    "runtime_status": active.get("runtime_status"),
                    "created_at": str(active.get("created_at")) if active.get("created_at") else None,
                    "factors": [
                        f.get("name") for f in deployment_factors(active) if f.get("name")
                    ],
                }
        except Exception as exc:
            logger.debug("[autopilot] status report deployment lookup failed: %s", exc)

        return {
            "enabled": policies.enabled,
            "kill_switch": policies.kill_switch,
            "business_date": business_date.isoformat(),
            "current_run": run,
            "current_stages": stages,
            "recent_runs": runs,
            "data_gate": gate,
            "paper_account_id": account_id,
            "active_deployment": deployment,
            "recent_decisions": self.dao.list_decisions(limit=10),
            "policies": {
                "promotion_min_sharpe": policies.promotion_min_sharpe,
                "promotion_max_drawdown_pct": policies.promotion_max_drawdown_pct,
                "max_drawdown_stop_pct": policies.max_drawdown_stop_pct,
                "max_daily_loss_pct": policies.max_daily_loss_pct,
                "min_observation_days": policies.min_observation_days,
                "required_datasets": policies.required_datasets,
            },
        }


# ── CLI ───────────────────────────────────────────────────────────────────


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Autopilot closed-loop orchestrator")
    group = parser.add_mutually_exclusive_group()
    group.add_argument("--once", action="store_true", help="run the full DAG now")
    group.add_argument("--daemon", action="store_true", help="run the scheduled loop")
    group.add_argument("--stage", type=str, help="run a single stage (e.g. e1_settlement)")
    group.add_argument("--status", action="store_true", help="print current autopilot status")
    parser.add_argument("--start-at", type=str, help="(with --once) begin at a stage value")
    parser.add_argument("--poll-interval", type=int, default=30, help="daemon poll interval seconds")
    return parser


def main(argv: Optional[list[str]] = None) -> int:
    args = _build_parser().parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")

    orchestrator = AutopilotOrchestrator()

    if args.status:
        import pprint

        pprint.pprint(orchestrator.status_report())
        return 0

    if args.stage:
        try:
            stage = Stage(args.stage)
        except ValueError:
            print(f"Unknown stage: {args.stage!r}. Valid: {[s.value for s in STAGE_ORDER]}")
            return 2
        result = orchestrator.run_single(stage)
        print(result)
        return 0

    if args.once:
        start_at = Stage(args.start_at) if args.start_at else None
        result = orchestrator.run_once(start_at=start_at)
        print(result)
        return 0

    if args.daemon:
        orchestrator.run_daemon(poll_interval=args.poll_interval)
        return 0

    _build_parser().print_help()
    return 1


if __name__ == "__main__":
    raise SystemExit(main())