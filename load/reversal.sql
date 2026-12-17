-- Reversal: a posted seed transaction and its ledger lines are deleted.
\set t random(1, :seed_txns)
BEGIN;
DELETE FROM ledger_entries WHERE txn_id = :t;
DELETE FROM transactions WHERE txn_id = :t;
END;
