-- One card purchase: transaction, two ledger lines, balance update.
\set acct random(1, :accounts)
\set cents random(100, 250000)
BEGIN;
INSERT INTO transactions (account_id, amount, currency, merchant, mcc, channel, status)
VALUES (:acct, :cents / 100.0, 'USD', 'merchant-' || (:acct % 977), lpad((5000 + :acct % 4000)::text, 4, '0'), 'card', 'posted')
RETURNING txn_id \gset
INSERT INTO ledger_entries (txn_id, entry_no, account_id, direction, amount)
VALUES (:txn_id, 1, :acct, 'D', :cents / 100.0), (:txn_id, 2, 0, 'C', :cents / 100.0);
UPDATE accounts SET balance = balance - :cents / 100.0, updated_at = clock_timestamp() WHERE account_id = :acct;
END;
