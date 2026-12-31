# Autopilot 闭环 v3（P2）实施说明

对应 `autopilot_closed_loop_v2_specs.md` 第 8 节“后续路线（P2）”。本轮把 P2 的 5 项全部落地为可运行的模块、迁移和只读 API，并接入每日 DAG。

## 1. 常青因子池与生命周期（SPEC-V3-001）

- 模块：`app/domains/autopilot/factor_pool.py`，表 `autopilot_factor_pool`（迁移 `065_autopilot_p2_tables.sql`）。
- 状态机：`candidate → probation → production → retired`，纯函数 `next_status(current, event)`：
  - `qualify`：candidate/probation → probation；production 保持不变；retired 不可复活。
  - `deploy`：probation/candidate → production（记录 `promoted_at`、`deploy_count`）。
  - `eliminate` / `retire`：任意状态 → retired（记录 `retired_at`、`status_reason`）。
  - `reactivate`：retired → probation（显式人工操作）。
- 接线：
  - r2 回测前合并 `recent_factor_feedback` 与 `retired_factor_names()` 作为排除集（退休因子永不再选）。
  - r2 通过筛选的因子由 `sync_candidates()` 写入池子并晋级 `probation`。
  - r4 部署成功后 `mark_deployed()` 将选中因子置 `production`。
  - e3 的 `eliminate` 反馈由 `retire_factors()` 退休对应因子。
- 配置：`autopilot.factor_pool_enabled`（默认 true）。

## 2. 滚动样本外回测 + 影子期（SPEC-V3-002）

- 模块：`app/domains/autopilot/validation.py`，表 `autopilot_shadow_candidates`。
- **OOS**：`walk_forward_splits(start, end, folds=3)` 把窗口后 ~30% 切成 N 个连续测试段（train 段锚定在窗口起点）；`rolling_oos_validation()` 对每个测试段计算组合表达式的 IC，`oos_gate()` 要求：
  - `|mean OOS IC| ≥ promotion_min_oos_ic`（默认 0.02）
  - 与均值同号的 fold 占比 ≥ `promotion_min_oos_consistency`（默认 0.6）
  - 关闭开关或数据不足时 `ok=None`（不阻断，只记录）。
- **影子期**：通过晋升闸门与 OOS 的组合表达式不会立即上线，而是登记为 shadow（`start_date` = 最近交易日，`target_days=shadow_min_days` 默认 5 个交易日，不占用资金）。
  - e2 每日调用 `advance_shadow_candidates()`，在影子窗口上计算组合表达式 IC。
  - 达到目标天数且 `|mean IC| ≥ promotion_min_oos_ic` → `passed`，下一轮 r4 才允许部署；不达标 → `failed`，r4 当轮 `reject` 并重开新影子窗口。
  - 影子未完成时 r4 记 `hold` 决策（`shadow period in progress x/y trading days`），不产生部署。
- 配置：`autopilot.promotion_require_oos`、`autopilot.oos_folds`、`autopilot.promotion_min_oos_ic`、`autopilot.promotion_min_oos_consistency`、`autopilot.shadow_enabled`、`autopilot.shadow_min_days`。
- 复杂度控制：r4 先用本地 `pre_deploy_review` 做廉价闸门，未通过时不再计算 OOS/影子。

## 3. 多策略资金分配（core/satellite）与 regime 风险预算（SPEC-V3-003）

- 模块：`app/domains/autopilot/allocation.py`（纯函数）。
- `classify_market_regime(closes)`：以沪深300收盘序列判断 `risk_on / neutral / risk_off`（MA20 vs MA60 + 20 日年化波动率阈值 30%）。
- `REGIME_BUDGETS`：

| regime | core | satellite | cash |
| --- | --- | --- | --- |
| risk_on | 60% | 35% | 5% |
| neutral | 70% | 25% | 5% |
| risk_off | 85% | 10% | 5% |

- `split_core_satellite(factors, production_names, total_capital, regime)`：池内 `production` 因子归 core，其余归 satellite；桶内按因子权重归一；若没有 production 因子，则全部按 core 处理（避免资金闲置，标记 `core_fallback=true`）。
- 接线：r4 将分配结果写入决策 `input_summary.allocation` 与实验台账；暴露 `GET /api/v1/autopilot/allocation`。

## 4. 实验台账（SPEC-V3-004）

- 模块：`app/domains/autopilot/experiment_ledger.py`，表 `autopilot_experiments`（`run_id` 唯一）。
- 一条记录覆盖：假设（`build_hypothesis`）、数据版本（Qlib 日历区间 / 期望数据日 / 因子来源）、研究窗口、因子与权重、回测 job 与指标、OOS 结果（折叠测试 IC 压缩为 `fold_test_ic`）、影子状态、资金分配、结果（`deployed/rejected/shadowing/held`）、结论。
- e3 回写 `live_feedback` 与结论。
- API：`GET /api/v1/autopilot/experiments?limit=&outcome=`。

## 5. RD-Agent 周频候选生成（SPEC-V3-005）

- r1 通过 `_choose_mining_source()` 选择来源：
  - `autopilot.rdagent_weekly_enabled=false`（默认）时始终 `alpha158`；
  - 开启后，在 `rdagent_weekday`（0=周一）且近 7 天无 `rdagent_trigger` 决策时，调用 `RDAgentService().start_mining()` 触发异步挖掘，并记录 `rdagent_trigger` 决策（同一周不会重复触发）；
  - 若 `rdagent_discovered_factors` 中存在 `discovered/validated` 因子，则本次流水线 `source=rdagent`，否则回退 `alpha158`（两者并存，不会互相阻塞）。
- 配置：`autopilot.rdagent_weekly_enabled`、`autopilot.rdagent_weekday`、`autopilot.rdagent_max_iterations`。

## 6. 新增只读 API

- `GET /api/v1/autopilot/factor-pool?status=&limit=` → `{summary, factors}`
- `GET /api/v1/autopilot/shadow?limit=` → `{candidates}`
- `GET /api/v1/autopilot/experiments?limit=&outcome=` → `{experiments}`
- `GET /api/v1/autopilot/allocation` → 当前 regime + 活跃部署的 core/satellite 分配
- `GET /api/v1/autopilot/status` 新增 `factor_pool`（各状态计数）、`shadow_candidates`、`market_regime`、`policies` 新字段。

## 7. 验收

- 单测：`tests/unit/domains/autopilot/test_closed_loop_v3.py`（35 例）覆盖状态机、walk-forward 切分、OOS 闸门、影子推进（pass/fail/in-progress）、regime 分类、regime 预算、core/satellite 分配与回退、实验台账工具、配置字段。
- 迁移：`065_autopilot_p2_tables.sql` 为幂等建表，staging 启动时由迁移器应用。
- staging 默认行为：`promotion_require_oos=true`、`shadow_enabled=true`；当前复合策略因晋升闸门不通过仍被 `reject`，不会进入 OOS/影子计算，原有行为不变；`rdagent_weekly_enabled=false`，不产生额外外部调用。
