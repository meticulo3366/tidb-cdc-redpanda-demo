-- Aurora PostgreSQL stand-in: the operational ledger database.
-- Synthetic data only. Logical replication requires wal_level=logical
-- (set on the container command line; on Aurora: rds.logical_replication=1).

CREATE TABLE customers (
  customer_id  bigserial PRIMARY KEY,
  full_name    text        NOT NULL,
  email        text        NOT NULL,
  tax_id       text        NOT NULL,          -- PII, masked downstream
  segment      text        NOT NULL,
  country      char(2)     NOT NULL,
  created_at   timestamptz NOT NULL DEFAULT clock_timestamp(),
  updated_at   timestamptz NOT NULL DEFAULT clock_timestamp()
);

CREATE TABLE accounts (
  account_id   bigserial PRIMARY KEY,
  customer_id  bigint        NOT NULL,
  product      text          NOT NULL,        -- checking, savings, credit, loan
  currency     char(3)       NOT NULL,
  balance      numeric(18,2) NOT NULL DEFAULT 0,
  status       text          NOT NULL,
  opened_at    timestamptz   NOT NULL DEFAULT clock_timestamp(),
  updated_at   timestamptz   NOT NULL DEFAULT clock_timestamp()
);

CREATE TABLE transactions (
  txn_id       bigserial PRIMARY KEY,
  account_id   bigint        NOT NULL,
  amount       numeric(18,2) NOT NULL,
  currency     char(3)       NOT NULL,
  merchant     text          NOT NULL,
  mcc          char(4)       NOT NULL,
  channel      text          NOT NULL,
  status       text          NOT NULL,        -- posted, pending, reversed
  created_at   timestamptz   NOT NULL DEFAULT clock_timestamp(),
  updated_at   timestamptz   NOT NULL DEFAULT clock_timestamp()
);

CREATE TABLE ledger_entries (
  txn_id       bigint        NOT NULL,
  entry_no     smallint      NOT NULL,
  account_id   bigint        NOT NULL,
  direction    char(1)       NOT NULL,        -- D or C
  amount       numeric(18,2) NOT NULL,
  booked_at    timestamptz   NOT NULL DEFAULT clock_timestamp(),
  PRIMARY KEY (txn_id, entry_no)
);

CREATE TABLE risk_scores (
  account_id    bigint      PRIMARY KEY,
  score         integer     NOT NULL,
  band          text        NOT NULL,
  model_version text        NOT NULL,
  scored_at     timestamptz NOT NULL DEFAULT clock_timestamp()
);

-- Replication role used by Redpanda Connect (least privilege).
CREATE ROLE cdc_reader WITH LOGIN REPLICATION PASSWORD :'cdc_password';
GRANT SELECT ON ALL TABLES IN SCHEMA public TO cdc_reader;
ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT ON TABLES TO cdc_reader;
-- The publication is owned by the DBA role and managed by tools/factory.py,
-- so cdc_reader needs no table ownership.
