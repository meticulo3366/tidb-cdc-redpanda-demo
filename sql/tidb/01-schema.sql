-- TiDB target. Same business columns as Aurora plus replication bookkeeping.
-- Hotspot guidance: source keys are sequential, so the insert-heavy tables
-- use a NONCLUSTERED primary key with SHARD_ROW_ID_BITS so new rows spread
-- across TiKV regions instead of hammering the last one.
CREATE DATABASE IF NOT EXISTS ledger;
USE ledger;

CREATE TABLE IF NOT EXISTS customers (
  customer_id    BIGINT       NOT NULL,
  full_name      VARCHAR(128) NOT NULL,
  email          VARCHAR(255) NOT NULL,
  tax_id         VARCHAR(16)  NOT NULL,
  segment        VARCHAR(32)  NOT NULL,
  country        CHAR(2)      NOT NULL,
  created_at     TIMESTAMP(6) NOT NULL,
  updated_at     TIMESTAMP(6) NOT NULL,
  _src_lsn       VARCHAR(32)  NULL,
  _src_commit_ms BIGINT       NULL,
  _applied_at    TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6),
  PRIMARY KEY (customer_id) CLUSTERED
);

CREATE TABLE IF NOT EXISTS accounts (
  account_id     BIGINT        NOT NULL,
  customer_id    BIGINT        NOT NULL,
  product        VARCHAR(32)   NOT NULL,
  currency       CHAR(3)       NOT NULL,
  balance        DECIMAL(18,2) NOT NULL,
  status         VARCHAR(16)   NOT NULL,
  opened_at      TIMESTAMP(6)  NOT NULL,
  updated_at     TIMESTAMP(6)  NOT NULL,
  _src_lsn       VARCHAR(32)   NULL,
  _src_commit_ms BIGINT        NULL,
  _applied_at    TIMESTAMP(6)  NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6),
  PRIMARY KEY (account_id) CLUSTERED
);

CREATE TABLE IF NOT EXISTS transactions (
  txn_id         BIGINT        NOT NULL,
  account_id     BIGINT        NOT NULL,
  amount         DECIMAL(18,2) NOT NULL,
  currency       CHAR(3)       NOT NULL,
  merchant       VARCHAR(64)   NOT NULL,
  mcc            CHAR(4)       NOT NULL,
  channel        VARCHAR(16)   NOT NULL,
  status         VARCHAR(16)   NOT NULL,
  created_at     TIMESTAMP(6)  NOT NULL,
  updated_at     TIMESTAMP(6)  NOT NULL,
  _src_lsn       VARCHAR(32)   NULL,
  _src_commit_ms BIGINT        NULL,
  _applied_at    TIMESTAMP(6)  NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6),
  PRIMARY KEY (txn_id) NONCLUSTERED,
  KEY idx_account (account_id)
) SHARD_ROW_ID_BITS = 4 PRE_SPLIT_REGIONS = 4;

CREATE TABLE IF NOT EXISTS ledger_entries (
  txn_id         BIGINT        NOT NULL,
  entry_no       SMALLINT      NOT NULL,
  account_id     BIGINT        NOT NULL,
  direction      CHAR(1)       NOT NULL,
  amount         DECIMAL(18,2) NOT NULL,
  booked_at      TIMESTAMP(6)  NOT NULL,
  _src_lsn       VARCHAR(32)   NULL,
  _src_commit_ms BIGINT        NULL,
  _applied_at    TIMESTAMP(6)  NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6),
  PRIMARY KEY (txn_id, entry_no) NONCLUSTERED
) SHARD_ROW_ID_BITS = 4 PRE_SPLIT_REGIONS = 4;

CREATE TABLE IF NOT EXISTS risk_scores (
  account_id     BIGINT       NOT NULL,
  score          INT          NOT NULL,
  band           VARCHAR(16)  NOT NULL,
  model_version  VARCHAR(32)  NOT NULL,
  scored_at      TIMESTAMP(6) NOT NULL,
  _src_lsn       VARCHAR(32)  NULL,
  _src_commit_ms BIGINT       NULL,
  _applied_at    TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6),
  PRIMARY KEY (account_id) CLUSTERED
);

-- Fed from MSK (existing event streams), not from Aurora.
CREATE TABLE IF NOT EXISTS card_authorizations (
  auth_id        VARCHAR(36)   NOT NULL,
  account_id     BIGINT        NOT NULL,
  amount         DECIMAL(18,2) NOT NULL,
  merchant       VARCHAR(64)   NOT NULL,
  mcc            CHAR(4)       NOT NULL,
  decision       VARCHAR(16)   NOT NULL,
  event_ms       BIGINT        NOT NULL,
  _src_partition INT           NOT NULL,
  _src_offset    BIGINT        NOT NULL,
  _applied_at    TIMESTAMP(6)  NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6),
  PRIMARY KEY (auth_id) NONCLUSTERED,
  KEY idx_account (account_id)
) SHARD_ROW_ID_BITS = 4 PRE_SPLIT_REGIONS = 4;
