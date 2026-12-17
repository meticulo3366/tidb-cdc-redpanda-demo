-- Downstream analytics database (stand-in for Redshift or an analytics
-- Postgres). Fed from TiDB through TiCDC and Redpanda. PII never arrives
-- here in clear text: fanout-reporting replaces email and tax_id.
CREATE SCHEMA ledger;
SET search_path = ledger;

CREATE TABLE customers (
  customer_id      bigint PRIMARY KEY,
  full_name        text        NOT NULL,
  email_sha256     char(64)    NOT NULL,
  tax_id_last4     char(4)     NOT NULL,
  segment          text        NOT NULL,
  country          char(2)     NOT NULL,
  created_at       timestamptz NOT NULL,
  updated_at       timestamptz NOT NULL,
  _src_lsn         text,
  _src_commit_ms   bigint,
  _tidb_applied_at timestamptz,
  _tidb_commit_ms  bigint,
  _reported_at     timestamptz NOT NULL DEFAULT clock_timestamp()
);

CREATE TABLE accounts (
  account_id       bigint PRIMARY KEY,
  customer_id      bigint        NOT NULL,
  product          text          NOT NULL,
  currency         char(3)       NOT NULL,
  balance          numeric(18,2) NOT NULL,
  status           text          NOT NULL,
  opened_at        timestamptz   NOT NULL,
  updated_at       timestamptz   NOT NULL,
  _src_lsn         text,
  _src_commit_ms   bigint,
  _tidb_applied_at timestamptz,
  _tidb_commit_ms  bigint,
  _reported_at     timestamptz   NOT NULL DEFAULT clock_timestamp()
);

CREATE TABLE transactions (
  txn_id           bigint PRIMARY KEY,
  account_id       bigint        NOT NULL,
  amount           numeric(18,2) NOT NULL,
  amount_band      text          NOT NULL,     -- derived downstream
  currency         char(3)       NOT NULL,
  merchant         text          NOT NULL,
  mcc              char(4)       NOT NULL,
  channel          text          NOT NULL,
  status           text          NOT NULL,
  created_at       timestamptz   NOT NULL,
  updated_at       timestamptz   NOT NULL,
  _src_lsn         text,
  _src_commit_ms   bigint,
  _tidb_applied_at timestamptz,
  _tidb_commit_ms  bigint,
  _reported_at     timestamptz   NOT NULL DEFAULT clock_timestamp()
);

CREATE TABLE ledger_entries (
  txn_id           bigint        NOT NULL,
  entry_no         smallint      NOT NULL,
  account_id       bigint        NOT NULL,
  direction        char(1)       NOT NULL,
  amount           numeric(18,2) NOT NULL,
  booked_at        timestamptz   NOT NULL,
  _src_lsn         text,
  _src_commit_ms   bigint,
  _tidb_applied_at timestamptz,
  _tidb_commit_ms  bigint,
  _reported_at     timestamptz   NOT NULL DEFAULT clock_timestamp(),
  PRIMARY KEY (txn_id, entry_no)
);

CREATE TABLE risk_scores (
  account_id       bigint PRIMARY KEY,
  score            integer     NOT NULL,
  band             text        NOT NULL,
  model_version    text        NOT NULL,
  scored_at        timestamptz NOT NULL,
  _src_lsn         text,
  _src_commit_ms   bigint,
  _tidb_applied_at timestamptz,
  _tidb_commit_ms  bigint,
  _reported_at     timestamptz NOT NULL DEFAULT clock_timestamp()
);

CREATE TABLE card_authorizations (
  auth_id          text PRIMARY KEY,
  account_id       bigint        NOT NULL,
  amount           numeric(18,2) NOT NULL,
  merchant         text          NOT NULL,
  mcc              char(4)       NOT NULL,
  decision         text          NOT NULL,
  event_ms         bigint        NOT NULL,
  _src_partition   integer       NOT NULL,
  _src_offset      bigint        NOT NULL,
  _tidb_applied_at timestamptz,
  _tidb_commit_ms  bigint,
  _reported_at     timestamptz   NOT NULL DEFAULT clock_timestamp()
);

-- Every apply refreshes _reported_at so per-row latency stays honest.
CREATE FUNCTION touch_reported_at() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN NEW._reported_at := clock_timestamp(); RETURN NEW; END $$;
DO $$
DECLARE t text;
BEGIN
  FOREACH t IN ARRAY ARRAY['customers','accounts','transactions','ledger_entries','risk_scores','card_authorizations'] LOOP
    EXECUTE format('CREATE TRIGGER %I BEFORE UPDATE ON ledger.%I FOR EACH ROW EXECUTE FUNCTION touch_reported_at()', t || '_touch', t);
  END LOOP;
END $$;

CREATE ROLE reporting_writer WITH LOGIN PASSWORD :'writer_password';
GRANT USAGE ON SCHEMA ledger TO reporting_writer;
GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA ledger TO reporting_writer;
ALTER DEFAULT PRIVILEGES IN SCHEMA ledger GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO reporting_writer;
ALTER ROLE reporting_writer SET search_path = ledger;
-- TiCDC renders timestamps without an offset (in UTC, --tz=UTC); the writer
-- session must read them as UTC whatever the server default is.
ALTER ROLE reporting_writer SET timezone = 'UTC';
