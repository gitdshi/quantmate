# Autopilot 闭环 v2 业务规格（SPEC-V2）

> 状态：生效（2026-12-31）　适用范围：QuantMate staging 的 Autopilot 自动闭环
> 关联文档：`autopilot_specs.md`（v1 阶段机）、`autopilot_ops_specs.md`（运维）、`autopilot_closed_loop_design.md`
> 实现位置：`app/domains/autopilot/`、`app/datasync/`、`app/domains/trading/paper_composite_executor.py`、`app/api/routes/autopilot.py`

---

## 1. 背景与问题

v1 闭环在 staging 运行 130 天的实测结论：

| 现象 | 根因 | 对应 SPEC |
| --- | --- | --- |
| 连续 74 天 r1 被跳过 | 数据质量门按全表 `pending/partial` 比例判断，被无权限接口和遗留 pending 永久卡住 | SPEC-V2-001 |
| 研究每天复用同一份静态结果 | Qlib 数据停在 5 个月前，D2 只检查"存在"不转换 | SPEC-V2-008 |
| Sharpe -0.82 的回测被自动部署 46 次 | 回测结果只被引用，不参与部署决策；回测组合 ≠ 部署组合 | SPEC-V2-002 / 009 |
| 收益无法评估 | 按"最早 active 账户"选到遗留账户，评估用账户累计绩效 | SPEC-V2-003 / 005 |
| `reduce` 判了 15 次无任何动作 | 反馈写了但被丢弃，研究侧从不消费 | SPEC-V2-007 |
| 数据质量门挡住 R1 后结算/分析全停 | 单链强依赖 `D2→R1→…→E3` | SPEC-V2-006 |
| 单只标的缺报价导致部署 halt | 执行器循环无异常隔离 | SPEC-V2-012 |
| 指标口径三套（小数/百分数/累计） | 无统一单位约定 | SPEC-V2-004 |
| 无监控入口 | 无 `/api/v1/autopilot/*` 路由 | SPEC-V2-011 |
| datasync 卡死 19 天无人知 | 线程池 `with` 退出等待卡住的 HTTP 线程 | SPEC-OPS-011 |

## 2. 目标与非目标

**目标**：让 `因子挖掘 → 策略 → 回测 → 模拟交易 → 因子调整 → 再挖掘` 成为真正自动运转的闭环，在可控风险下持续提高风险调整后收益。

**非目标（本轮不做）**：实盘下单、多账户资金分配、分钟级高频、跨市场。

**北极星指标**（滚动 60 交易日）：上线策略成本后年化超额收益 ≥ 5%，组合 Sharpe ≥ 1.0，最大回撤 ≤ 15%，日换手 ≤ 30%；且任一策略/因子的盈亏都能追溯到具体决策记录。

## 3. 目标架构：三环一库

```
┌───────────── 数据环（日频，datasync） ─────────────┐
│  Tushare/AkShare → 关键数据集(日线/复权/指标/指数/日历) │
│  → 数据质量门（关键数据集新鲜度） → Qlib 二进制快照      │
└──────────────┬─────────────────────────────────────┘
               │ 数据就绪信号（只读）
┌──────────────▼──── 研究环（日跑，可降级）────────────┐
│ R1 因子挖掘 → R2 组合回测（与R3同一组合）→ R3 因子选择   │
│ → 晋升闸门(Sharpe/回撤/年化/IC/表达式一致)              │
│ → R4 部署（与已上线组合相同则 hold，不重复部署）          │
│        ▲                                           │
│        │ 剔除/降权反馈（SPEC-V2-007）                  │
└────────┼───────────────────────────────────────────┘
         │
┌────────┴─────── 交易环（日频，独立节律）───────────────┐
│ R5 盘前检查 → 盘中执行(容错重试) → E1 收盘结算             │
│ → E2 部署级绩效与因子归因 → E3 调整(stop/reduce/hold)      │
│ → 结构化 feedback 落库                                  │
└──────────────────────────────────────────────────────┘
```

三条设计原则：

1. **环间解耦**：研究失败（数据未就绪、无因子通过）只影响研究，不阻断结算/分析/风控。依赖关系显式声明在 `state.stage_dependencies()`。
2. **闸门前置**：回测证据是部署的硬前提；不达标就是 `reject`，负结果同样落决策记录。
3. **评估独立**：每笔部署从自己的起始日独立计算净值与归因，使用专属账户 `Autopilot Paper`，不继承任何历史包袱。

## 4. 阶段规格

阶段顺序（`state.STAGE_ORDER`）与依赖（`stage_dependencies`）：

| 阶段 | 名称 | 依赖 | 触发(Asia/Shanghai) | 成功产物 |
| --- | --- | --- | --- | --- |
| d2_qlib_ingest | Qlib 数据校验/重建 | — | 02:30 | `data_range` 覆盖上一交易日 |
| r1_factor_mining | 因子挖掘/筛选 | d2 | 03:00 | `top_factors`、`screening_id` |
| r2_factor_backtest | 组合回测 | r1 | 03:30 | `metrics`、`selected_factors`、`expression` |
| r3_factor_selection | 因子选择确认 | r2 | 04:00 | `factors`（与 r2 同一份） |
| r4_strategy_deploy | 晋升闸门 + 部署 | r3 | 04:30 | 部署记录 / reject 决策 |
| r5_premarket_check | 盘前检查 | — | 08:00 | 账户与熔断状态 |
| e1_settlement | 收盘结算 | — | 15:30 | 账户快照、持仓市值 |
| e2_analysis | 部署级分析 | — | 16:00 | `analytics`（含 `deployment_id`） |
| e3_strategy_adjust | 策略调整 | e2 | 17:00 | 决策 + `feedback` |

### SPEC-V2-001 数据质量门

- **检查范围**：`autopilot.required_datasets`，默认 `tushare:stock_daily, adj_factor, daily_basic, index_daily, trade_cal`。其他接口（无权限 partial、历史 pending/rate_limited）**一律不参与阻断**，只做计数观测（`stale_pending_ignored`）。
- **新鲜度**：`data_sync_status` 中该数据集 `status='success'` 的最大 `sync_date` ≥ 期望日期 − `data_gate_max_lag_days`（默认 0）。期望日期 = 业务日之前最近一个交易日。
- **行为**：未通过时 09:00 前保持 pending 重试，截止后记 `skipped` 并发告警；不计入 run 失败。
- **验收**：关键数据集齐全时门必定通过；单个无权限接口永久失败不影响门。

### SPEC-V2-002 晋升闸门（回测 → 模拟盘）

在 `guardrails.pre_deploy_review` 内实现，全部为硬条件：

| 检查 | 条件 | 默认阈值配置 |
| --- | --- | --- |
| 回测存在 | `metrics` 非空 | — |
| Sharpe | `sharpe_ratio ≥ promotion_min_sharpe` | 0.3 |
| 最大回撤 | `max_drawdown ≤ promotion_max_drawdown_pct` | 15% |
| 年化收益 | `annual_return ≥ promotion_min_annual_return` | 0 |
| 组合 IC | `|ic_mean| ≥ ic_threshold` | 0.03 |
| 表达式一致 | 回测表达式 == 部署表达式 | — |
| 熔断 | kill-switch 未开启 | — |

- 通过 → `deploy`；不通过 → `deploy` 动作记为 `reject`，`reason` 为具体不达标项，`input_summary` 保存指标快照、阈值快照与逐项检查结果。
- 审批：`approval_required=true` 时返回 `pending_approval` 并落 `hold` 决策。
- **验收**：Sharpe<0 或回撤超阈值的策略 100% 被拒，且拒绝原因可查。

### SPEC-V2-003 部署级绩效评估

- `attribution.deployment_analytics()` 以 `paper_deployments.created_at::date` 为起点，取 `paper_account_snapshots` 的账户净值曲线计算：`days_observed`、`total_return_pct`、`daily_return_pct`、`max_drawdown_pct`、`sharpe_ratio`（年化，日收益），以及 `orders_count`、`fees`、`realized_pnl`、`win_rate`。
- `deployment_factors()` 从组合 trading 组件配置读取实际部署的因子与权重。
- `factor_attribution`：在部署窗口内用 `fetch_ohlcv` + `compute_custom_factor` 计算每个因子的 live IC，输出 `{name, weight, direction, ic_live, ic_backtest, contribution}`（方向×权重×live IC）。计算失败时返回空列表并降级到历史法，不使阶段失败。
- 观察期：`days_observed < min_observation_days`（默认 5）时 E3 一律 `hold`。
- **验收**：E2 结果必含 `deployment_id`、`days_observed`；账户无关。

### SPEC-V2-004 指标单位约定

| 量 | 单位 | 位置 |
| --- | --- | --- |
| 百分比（回撤、收益率、胜率） | 百分数，15.0 = 15% | `analytics.*_pct`、阈值配置 |
| 回测比率（`max_drawdown`、`annual_return`、`total_return`、`ic_mean`） | 小数，0.29 = 29% | r2 `metrics` |
| Sharpe / Sortino / Calmar | 无量纲 | 各处 |

- 归一化函数 `guardrails.as_pct()`：`|v| ≤ 1` 视为小数转百分数。
- 熔断 `intraday_circuit_breaker` 只使用 `max_drawdown_pct` 与 `daily_return_pct`（或净值曲线末两点），**禁止**使用累计收益 `total_return_pct`。
- 每条决策 `input_summary.thresholds` 保存当时阈值快照。
- **验收**：不存在"小数与百分数直接比较"的分支；同一指标在任何决策记录中单位一致。

### SPEC-V2-005 专属模拟账户

- 解析顺序：`autopilot.paper_account_id`（必须存在、归属目标用户且 active）→ 名为 `Autopilot Paper` 的 active 账户 → 新建 `Autopilot Paper`（初始资金 1,000,000）。
- **禁止**回退到"任意最早 active 账户"。
- **验收**：`resolve_paper_account` 不会返回 `staging-e2e-*`、`Probe Account` 等非专属账户。

### SPEC-V2-006 阶段依赖与解耦

- 研究与交易各自独立链路：`d2→r1→r2→r3→r4`，`r5 / e1 / e2` 无依赖，`e3→e2`。
- 研究阶段因数据门 `skipped` 时，run 仍可因交易阶段成功而 `success`；`r4` 不执行。
- **验收**：数据门挡住 r1 的交易日，e1/e2/e3 照常成功执行。

### SPEC-V2-007 反馈回流（因子调整 → 再挖掘）

1. E3 产出结构化 `feedback`：`[{factor, action: eliminate|downweight, reason, contribution, ic_live, ic_backtest}]`。规则：归因中贡献为负或 live IC 绝对值低于回测 IC 一半的因子 → `eliminate`；若都健康但有 reduce/stop，则对贡献最低者 `downweight`。
2. `feedback` 写入 `autopilot_decisions.input_summary.feedback`（决策 `adjust`、`action ∈ {reduce, stop}`）。
3. 研究侧 `attribution.recent_factor_feedback()` 读取最近 `feedback_max_age_days`（默认 30）天的 `eliminate/downweight` 因子。
4. R2/R3 的 `select_factors(excluded_factors=...)` 把这些因子标记为 `live feedback: ...` 拒绝，并重算权重。
5. `reduce`：记录反馈并告警，不强制平仓；下一次研究周期用剔除后因子重新选股并走晋升闸门部署（若组合变化）。`stop`：立即停止对应 deployment（保留持仓），并记录反馈。
- **验收**：被 `eliminate` 的因子在下一轮 r2/r3 结果中不再出现；决策记录可追溯该因子的淘汰原因。

### SPEC-V2-008 数据新鲜度与 Qlib 重建

- D2：读取 Qlib 日历文件最后日期（绕过进程内缓存），若 < 上一交易日则调用 `convert_to_qlib_format(start=expected-730d, end=expected)` 重建，再校验；仍不达标则阶段失败并告警。
- **验收**：D2 成功后 Qlib 日历末日 == 上一交易日。

### SPEC-V2-009 回测与部署同一组合

- R2 先调用 `select_factors(...)` 得到 `factors`（含方向与归一化权重），用 `build_combined_expression(factors)` 作为回测表达式，并把 `selected_factors` 写入结果。
- R3 直接复用 R2 的 `selected_factors` 与 rejected（不重算），保证部署组合 == 回测组合。
- R4 的晋升闸门校验 `backtest_expression == deployment_expression`。
- **验收**：R2 的 `expression` 与 R4 组合 trading 组件的 `factor_expression` 字符串完全相等。

### SPEC-V2-010 不重复部署（No-churn）

- R4 部署前读取账户当前 active deployment 的因子组合表达式；若与本次 `deployment_expression` 相同则记录 `hold`（`reused_deployment_id`），不新建组合、不 supersede。
- 目的：避免每天重建部署导致评估窗口清零、订单与换手无谓增加。
- **验收**：相同因子组合连续多日只产生一次 `deploy`，后续均为 `hold`。

### SPEC-V2-011 可观测 API

`GET /api/v1/autopilot/status|runs|runs/{run_id}/stages|decisions|feedback|analytics`。`status` 包含：当前 run 与各阶段、数据门结果、专属账户、当前部署与因子、最近 10 条决策、关键阈值。全部只读，需登录。

### SPEC-V2-012 执行器容错

- 单个标的取价失败或无有效价格（≤0）→ 本周期跳过该标的，其余标的照常；`_throttled_warning` 限频打日志。
- 若所有活跃标的都无有效价格，记一次迭代失败。
- 迭代级异常不立即 halt：连续失败 < 30 次时等待下一轮；达到 30 次才置 `runtime_status=error`、清 `desired_status` 并发告警。
- 成功一次即清零连续失败计数。
- **验收**：mock 单个标的报价缺失时部署线程继续运行；连续 30 次失败才停止。

### SPEC-OPS-011 datasync 每日同步超时护栏

- `daily_sync` 使用显式 `ThreadPoolExecutor` + `wait(timeout)`，总超时 `DATASYNC_DAILY_TIMEOUT_SECONDS`（默认 14400s）。
- 超时后：把未完成接口记为 `error: timed out after Ns`，`executor.shutdown(wait=False, cancel_futures=True)`，记录卡住接口列表，进程继续下一天。
- **验收**：任一接口线程阻塞不会冻结 daemon 超过配置时长。

## 5. 配置项（`system_configs` / 环境变量）

| key | 默认 | 说明 |
| --- | --- | --- |
| autopilot.required_datasets | 5 个 tushare 关键接口 | 数据门范围 |
| autopilot.data_gate_max_lag_days | 0 | 允许滞后天数 |
| autopilot.stale_pending_hours | 48 | 仅观测用 |
| autopilot.promotion_min_sharpe | 0.3 | 晋升 |
| autopilot.promotion_max_drawdown_pct | 15.0 | 晋升 |
| autopilot.promotion_min_annual_return | 0.0 | 晋升（小数） |
| autopilot.max_drawdown_stop_pct | 15.0 | 部署级回撤止损 |
| autopilot.max_daily_loss_pct | 5.0 | 单日亏损熔断 |
| autopilot.min_observation_days | 5 | 观察期 |
| autopilot.feedback_max_age_days | 30 | 反馈有效期 |
| autopilot.paper_account_id | 0 | 专属账户（部署时显式配置） |

## 6. 部署流程（staging）

1. 合并 main → CI 构建镜像 `ghcr.io/gitdshi/quantmate-api:sha-<commit>`。
2. staging `/opt/quantmate/.env` 更新 `IMAGE_TAG`，`docker compose -f docker-compose.staging.yml up -d`。
3. 校验：`/api/v1/autopilot/status` 数据门通过、专属账户存在、autopilot 容器日志无报错。
4. 手工触发 `python -m app.domains.autopilot.orchestrator --once` 跑通完整 DAG 并检查各阶段结果。
5. 回滚：`IMAGE_TAG` 指回上一版本并 `up -d`。

## 7. 验收清单

**阶段性（本轮即可验证）**
- [ ] 关键数据集新鲜至最近交易日，数据门通过
- [ ] Qlib 日历末日 = 最近交易日
- [ ] `--once` 跑完后 r1~r4 有明确结果：deploy 或 reject（带原因）
- [ ] r2 回测组合 == r4 部署组合；不达标时无部署
- [ ] 专属账户 `Autopilot Paper` 存在且 `autopilot.paper_account_id` 指向它
- [ ] e1/e2/e3 在无部署时返回 `hold`/`no_active_deployment` 且阶段成功
- [ ] `/api/v1/autopilot/*` 可访问
- [ ] reduce/stop 决策包含非空 `feedback`

**运营（持续 20 交易日）**
- [ ] 三环连续 20 个交易日不中断、数据门零误杀
- [ ] 部署不因单标的缺价 halt
- [ ] 被 `eliminate` 的因子在下一轮选择中被剔除
- [ ] 上线策略成本后年化超额 > 5%、Sharpe > 1、回撤 < 15%、日换手 < 30%

## 8. 后续路线（P2）

已实施（2026-12-31），详见 `autopilot_closed_loop_v3_p2_specs.md`：

- 常青因子池与生命周期（candidate → probation → production → retired）— SPEC-V3-001。
- RD-Agent 周频候选生成（`source=rdagent`）与 Alpha158 并存 — SPEC-V3-005。
- 滚动样本外回测与影子期（shadow）并行验证后才能晋升 — SPEC-V3-002。
- 多策略资金分配（core/satellite）与市场状态（regime）风险预算 — SPEC-V3-003。
- 实验台账：假设 → 数据版本 → 回测 → 影子 → 实盘结论 — SPEC-V3-004。
