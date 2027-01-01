"""Autopilot configurable policies (thresholds and switches).

All values are read from ``system_config`` via the ``autopilot.*`` keys and
fall back to environment variables, so the frontend SystemConfigTab and env
both work. Values are cached by the runtime-config layer (30s TTL).

Groups (see docs/specs/autopilot_closed_loop_v2_specs.md):
  - research side: factor selection thresholds
  - promotion gate: backtest → live promotion requirements (SPEC-V2-002)
  - trading side: live risk guardrails (SPEC-V2-003)
  - ops: data-quality gate + retry policy (SPEC-OPS-001/002)
"""

from __future__ import annotations

from dataclasses import dataclass

from app.infrastructure.config import get_runtime_bool, get_runtime_float, get_runtime_int, get_runtime_str

_DB_KEY_PREFIX = "autopilot"

# Default key datasets the research loop depends on (source:interface_key).
# The data-quality gate only looks at these: unrelated interfaces that are
# permanently partial (no Tushare permission) or legacy pending rows from an
# old backfill must never block the daily loop (SPEC-V2-001).
DEFAULT_REQUIRED_DATASETS = (
    "tushare:stock_daily,tushare:adj_factor,tushare:daily_basic,"
    "tushare:index_daily,tushare:trade_cal"
)


@dataclass(frozen=True)
class Policies:
    enabled: bool
    kill_switch: bool
    approval_required: bool

    ic_threshold: float
    ir_threshold: float
    corr_threshold: float
    turnover_cap: float
    top_n_factor: int
    max_position_pct: float
    # Portfolio turnover control: max names replaced per day in the target
    # book (0 disables the cap). 1 of 10 ≈ 10% one-way daily turnover.
    max_daily_replacements: int

    max_drawdown_stop_pct: float
    sharpe_floor: float
    sharpe_floor_days: int

    min_overlap_days: int
    universe: str
    user_id: int
    paper_account_id: int

    init_backtest_years: int

    # Ops hardening (SPEC-OPS-001/002)
    data_gate_deadline_hour: int
    stage_max_attempts: int

    # Data-quality gate: key datasets + freshness (SPEC-V2-001)
    required_datasets: str
    data_gate_max_lag_days: int
    stale_pending_hours: int

    # Promotion gate: backtest → paper deployment (SPEC-V2-002)
    promotion_min_sharpe: float
    promotion_max_drawdown_pct: float
    promotion_min_annual_return: float

    # Trading-side live guardrails (SPEC-V2-003)
    max_daily_loss_pct: float
    min_observation_days: int
    feedback_max_age_days: int

    # P2 / closed-loop v3 (SPEC-V3-001..004)
    factor_pool_enabled: bool = True
    promotion_require_oos: bool = True
    oos_folds: int = 3
    promotion_min_oos_ic: float = 0.02
    promotion_min_oos_consistency: float = 0.6
    shadow_enabled: bool = True
    shadow_min_days: int = 5
    rdagent_weekly_enabled: bool = False
    rdagent_weekday: int = 0
    rdagent_max_iterations: int = 3

    @classmethod
    def load(cls) -> "Policies":
        return cls(
            enabled=get_runtime_bool(env_keys="AUTOPILOT_ENABLED", db_key=f"{_DB_KEY_PREFIX}.enabled", default=True),
            kill_switch=get_runtime_bool(env_keys="AUTOPILOT_KILL_SWITCH", db_key=f"{_DB_KEY_PREFIX}.kill_switch", default=False),
            approval_required=get_runtime_bool(env_keys="AUTOPILOT_APPROVAL_REQUIRED", db_key=f"{_DB_KEY_PREFIX}.approval_required", default=False),
            ic_threshold=get_runtime_float(env_keys="AUTOPILOT_IC_THRESHOLD", db_key=f"{_DB_KEY_PREFIX}.ic_threshold", default=0.03),
            ir_threshold=get_runtime_float(env_keys="AUTOPILOT_IR_THRESHOLD", db_key=f"{_DB_KEY_PREFIX}.ir_threshold", default=0.1),
            corr_threshold=get_runtime_float(env_keys="AUTOPILOT_CORR_THRESHOLD", db_key=f"{_DB_KEY_PREFIX}.corr_threshold", default=0.7),
            turnover_cap=get_runtime_float(env_keys="AUTOPILOT_TURNOVER_CAP", db_key=f"{_DB_KEY_PREFIX}.turnover_cap", default=0.5),
            top_n_factor=get_runtime_int(env_keys="AUTOPILOT_TOP_N_FACTOR", db_key=f"{_DB_KEY_PREFIX}.top_n_factor", default=10),
            max_position_pct=get_runtime_float(env_keys="AUTOPILOT_MAX_POSITION_PCT", db_key=f"{_DB_KEY_PREFIX}.max_position_pct", default=0.05),
            max_daily_replacements=get_runtime_int(
                env_keys="AUTOPILOT_MAX_DAILY_REPLACEMENTS",
                db_key=f"{_DB_KEY_PREFIX}.max_daily_replacements",
                default=1,
            ),
            max_drawdown_stop_pct=get_runtime_float(env_keys="AUTOPILOT_MAX_DRAWDOWN_STOP_PCT", db_key=f"{_DB_KEY_PREFIX}.max_drawdown_stop_pct", default=15.0),
            sharpe_floor=get_runtime_float(env_keys="AUTOPILOT_SHARPE_FLOOR", db_key=f"{_DB_KEY_PREFIX}.sharpe_floor", default=0.0),
            sharpe_floor_days=get_runtime_int(env_keys="AUTOPILOT_SHARPE_FLOOR_DAYS", db_key=f"{_DB_KEY_PREFIX}.sharpe_floor_days", default=3),
            min_overlap_days=get_runtime_int(env_keys="AUTOPILOT_MIN_OVERLAP_DAYS", db_key=f"{_DB_KEY_PREFIX}.min_overlap_days", default=60),
            universe=get_runtime_str(env_keys="AUTOPILOT_UNIVERSE", db_key=f"{_DB_KEY_PREFIX}.universe", default="csi300"),
            user_id=get_runtime_int(env_keys="AUTOPILOT_USER_ID", db_key=f"{_DB_KEY_PREFIX}.user_id", default=0),
            paper_account_id=get_runtime_int(env_keys="AUTOPILOT_PAPER_ACCOUNT_ID", db_key=f"{_DB_KEY_PREFIX}.paper_account_id", default=0),
            init_backtest_years=get_runtime_int(env_keys="AUTOPILOT_INIT_BACKTEST_YEARS", db_key=f"{_DB_KEY_PREFIX}.init_backtest_years", default=3),
            data_gate_deadline_hour=get_runtime_int(env_keys="AUTOPILOT_DATA_GATE_DEADLINE_HOUR", db_key=f"{_DB_KEY_PREFIX}.data_gate_deadline_hour", default=9),
            stage_max_attempts=get_runtime_int(env_keys="AUTOPILOT_STAGE_MAX_ATTEMPTS", db_key=f"{_DB_KEY_PREFIX}.stage_max_attempts", default=3),
            required_datasets=get_runtime_str(
                env_keys="AUTOPILOT_REQUIRED_DATASETS",
                db_key=f"{_DB_KEY_PREFIX}.required_datasets",
                default=DEFAULT_REQUIRED_DATASETS,
            ),
            data_gate_max_lag_days=get_runtime_int(
                env_keys="AUTOPILOT_DATA_GATE_MAX_LAG_DAYS",
                db_key=f"{_DB_KEY_PREFIX}.data_gate_max_lag_days",
                default=0,
            ),
            stale_pending_hours=get_runtime_int(
                env_keys="AUTOPILOT_STALE_PENDING_HOURS",
                db_key=f"{_DB_KEY_PREFIX}.stale_pending_hours",
                default=48,
            ),
            promotion_min_sharpe=get_runtime_float(
                env_keys="AUTOPILOT_PROMOTION_MIN_SHARPE",
                db_key=f"{_DB_KEY_PREFIX}.promotion_min_sharpe",
                default=0.3,
            ),
            promotion_max_drawdown_pct=get_runtime_float(
                env_keys="AUTOPILOT_PROMOTION_MAX_DRAWDOWN_PCT",
                db_key=f"{_DB_KEY_PREFIX}.promotion_max_drawdown_pct",
                default=15.0,
            ),
            promotion_min_annual_return=get_runtime_float(
                env_keys="AUTOPILOT_PROMOTION_MIN_ANNUAL_RETURN",
                db_key=f"{_DB_KEY_PREFIX}.promotion_min_annual_return",
                default=0.0,
            ),
            max_daily_loss_pct=get_runtime_float(
                env_keys="AUTOPILOT_MAX_DAILY_LOSS_PCT",
                db_key=f"{_DB_KEY_PREFIX}.max_daily_loss_pct",
                default=5.0,
            ),
            min_observation_days=get_runtime_int(
                env_keys="AUTOPILOT_MIN_OBSERVATION_DAYS",
                db_key=f"{_DB_KEY_PREFIX}.min_observation_days",
                default=5,
            ),
            feedback_max_age_days=get_runtime_int(
                env_keys="AUTOPILOT_FEEDBACK_MAX_AGE_DAYS",
                db_key=f"{_DB_KEY_PREFIX}.feedback_max_age_days",
                default=30,
            ),
            factor_pool_enabled=get_runtime_bool(
                env_keys="AUTOPILOT_FACTOR_POOL_ENABLED",
                db_key=f"{_DB_KEY_PREFIX}.factor_pool_enabled",
                default=True,
            ),
            promotion_require_oos=get_runtime_bool(
                env_keys="AUTOPILOT_PROMOTION_REQUIRE_OOS",
                db_key=f"{_DB_KEY_PREFIX}.promotion_require_oos",
                default=True,
            ),
            oos_folds=get_runtime_int(
                env_keys="AUTOPILOT_OOS_FOLDS",
                db_key=f"{_DB_KEY_PREFIX}.oos_folds",
                default=3,
            ),
            promotion_min_oos_ic=get_runtime_float(
                env_keys="AUTOPILOT_PROMOTION_MIN_OOS_IC",
                db_key=f"{_DB_KEY_PREFIX}.promotion_min_oos_ic",
                default=0.02,
            ),
            promotion_min_oos_consistency=get_runtime_float(
                env_keys="AUTOPILOT_PROMOTION_MIN_OOS_CONSISTENCY",
                db_key=f"{_DB_KEY_PREFIX}.promotion_min_oos_consistency",
                default=0.6,
            ),
            shadow_enabled=get_runtime_bool(
                env_keys="AUTOPILOT_SHADOW_ENABLED",
                db_key=f"{_DB_KEY_PREFIX}.shadow_enabled",
                default=True,
            ),
            shadow_min_days=get_runtime_int(
                env_keys="AUTOPILOT_SHADOW_MIN_DAYS",
                db_key=f"{_DB_KEY_PREFIX}.shadow_min_days",
                default=5,
            ),
            rdagent_weekly_enabled=get_runtime_bool(
                env_keys="AUTOPILOT_RDAGENT_WEEKLY_ENABLED",
                db_key=f"{_DB_KEY_PREFIX}.rdagent_weekly_enabled",
                default=False,
            ),
            rdagent_weekday=get_runtime_int(
                env_keys="AUTOPILOT_RDAGENT_WEEKDAY",
                db_key=f"{_DB_KEY_PREFIX}.rdagent_weekday",
                default=0,
            ),
            rdagent_max_iterations=get_runtime_int(
                env_keys="AUTOPILOT_RDAGENT_MAX_ITERATIONS",
                db_key=f"{_DB_KEY_PREFIX}.rdagent_max_iterations",
                default=3,
            ),
        )

    def required_dataset_pairs(self) -> list[tuple[str, str]]:
        """Parse ``required_datasets`` into ``[(source, interface_key), ...]``."""
        pairs: list[tuple[str, str]] = []
        for raw in (self.required_datasets or "").split(","):
            item = raw.strip()
            if not item:
                continue
            if ":" in item:
                source, key = item.split(":", 1)
                pairs.append((source.strip(), key.strip()))
            else:
                pairs.append(("tushare", item))
        return pairs
