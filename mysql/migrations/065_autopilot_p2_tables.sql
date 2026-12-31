-- 065_autopilot_p2_tables.sql
-- Autopilot P2 (closed-loop v3) state:
--   autopilot_factor_pool          evergreen factor pool + lifecycle
--   autopilot_shadow_candidates    out-of-sample shadow observation before promotion
--   autopilot_experiments          experiment ledger (hypothesis -> data -> backtest -> shadow -> live)
--
-- Idempotent: safe to re-run on environments that already applied it.

CREATE TABLE IF NOT EXISTS `quantmate`.`autopilot_factor_pool` (
    `id`              BIGINT AUTO_INCREMENT PRIMARY KEY,
    `factor_name`     VARCHAR(128) NOT NULL,
    `expression`      TEXT DEFAULT NULL,
    `source`          VARCHAR(32)  NOT NULL DEFAULT 'alpha158',
    `status`          VARCHAR(20)  NOT NULL DEFAULT 'candidate',
    `ic_mean`         DOUBLE       DEFAULT NULL,
    `ic_ir`           DOUBLE       DEFAULT NULL,
    `rank_ir`         DOUBLE       DEFAULT NULL,
    `turnover`        DOUBLE       DEFAULT NULL,
    `qualify_count`   INT          NOT NULL DEFAULT 0,
    `deploy_count`    INT          NOT NULL DEFAULT 0,
    `first_seen_at`   DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP,
    `promoted_at`     DATETIME     DEFAULT NULL,
    `retired_at`      DATETIME     DEFAULT NULL,
    `status_reason`   VARCHAR(255) DEFAULT NULL,
    `meta`            JSON         DEFAULT NULL,
    `updated_at`      TIMESTAMP    NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    UNIQUE KEY `uq_ap_factor_pool_name` (`factor_name`),
    INDEX `idx_ap_factor_pool_status` (`status`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='Autopilot evergreen factor pool (candidate/probation/production/retired)';

CREATE TABLE IF NOT EXISTS `quantmate`.`autopilot_shadow_candidates` (
    `id`               BIGINT AUTO_INCREMENT PRIMARY KEY,
    `expression_hash`  CHAR(40)     NOT NULL,
    `expression`       TEXT         NOT NULL,
    `factors`          JSON         DEFAULT NULL,
    `instruments`      JSON         DEFAULT NULL,
    `status`           VARCHAR(20)  NOT NULL DEFAULT 'shadow',
    `start_date`       DATE         NOT NULL,
    `target_days`      INT          NOT NULL DEFAULT 5,
    `days_observed`    INT          NOT NULL DEFAULT 0,
    `mean_ic`          DOUBLE       DEFAULT NULL,
    `sign_consistency` DOUBLE       DEFAULT NULL,
    `last_eval_date`   DATE         DEFAULT NULL,
    `last_eval_at`     DATETIME     DEFAULT NULL,
    `resolved_at`      DATETIME     DEFAULT NULL,
    `reason`           VARCHAR(255) DEFAULT NULL,
    `created_at`       DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP,
    `updated_at`       TIMESTAMP    NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    UNIQUE KEY `uq_ap_shadow_hash` (`expression_hash`),
    INDEX `idx_ap_shadow_status` (`status`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='Autopilot shadow-period candidates before live promotion';

CREATE TABLE IF NOT EXISTS `quantmate`.`autopilot_experiments` (
    `id`              BIGINT AUTO_INCREMENT PRIMARY KEY,
    `run_id`          VARCHAR(64)  NOT NULL,
    `hypothesis`      VARCHAR(512) DEFAULT NULL,
    `data_version`    JSON         DEFAULT NULL,
    `research_window` VARCHAR(64)  DEFAULT NULL,
    `factors`         JSON         DEFAULT NULL,
    `expression_hash` CHAR(40)     DEFAULT NULL,
    `backtest_job_id` VARCHAR(64)  DEFAULT NULL,
    `backtest_metrics` JSON        DEFAULT NULL,
    `oos_result`      JSON         DEFAULT NULL,
    `shadow_result`   JSON         DEFAULT NULL,
    `allocation`      JSON         DEFAULT NULL,
    `outcome`         VARCHAR(32)  DEFAULT NULL,
    `conclusion`      TEXT         DEFAULT NULL,
    `live_feedback`   JSON         DEFAULT NULL,
    `created_at`      DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP,
    `updated_at`      TIMESTAMP    NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    UNIQUE KEY `uq_ap_experiments_run` (`run_id`),
    INDEX `idx_ap_experiments_outcome` (`outcome`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='Autopilot experiment ledger';
