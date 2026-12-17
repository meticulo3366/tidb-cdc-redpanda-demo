-- Deterministic synthetic seed. Sizes come from psql variables set by 00-init.sh.
SELECT setseed(0.42);

INSERT INTO customers (full_name, email, tax_id, segment, country)
SELECT 'Customer ' || g,
       'customer' || g || '@example.com',
       lpad((100000000 + (g * 7919) % 899999999)::text, 9, '0'),
       (ARRAY['retail','business','private','premier'])[1 + g % 4],
       (ARRAY['US','US','US','CA','GB'])[1 + g % 5]
FROM generate_series(1, :customers) g;

INSERT INTO accounts (customer_id, product, currency, balance, status)
SELECT 1 + (g % :customers),
       (ARRAY['checking','savings','credit','loan'])[1 + g % 4],
       'USD',
       round((random() * 50000)::numeric, 2),
       CASE WHEN g % 97 = 0 THEN 'frozen' ELSE 'open' END
FROM generate_series(1, :accounts) g;

INSERT INTO transactions (account_id, amount, currency, merchant, mcc, channel, status)
SELECT 1 + (g % :accounts),
       round((random() * 2500 + 1)::numeric, 2),
       'USD',
       'merchant-' || (g % 977),
       lpad((5000 + g % 4000)::text, 4, '0'),
       (ARRAY['card','ach','wire','p2p'])[1 + g % 4],
       'posted'
FROM generate_series(1, :transactions) g;

-- Double entry: every transaction has a debit and a credit line.
INSERT INTO ledger_entries (txn_id, entry_no, account_id, direction, amount)
SELECT t.txn_id, e.n, CASE WHEN e.n = 1 THEN t.account_id ELSE 0 END,
       CASE WHEN e.n = 1 THEN 'D' ELSE 'C' END, t.amount
FROM transactions t CROSS JOIN (VALUES (1::smallint), (2::smallint)) AS e(n);

INSERT INTO risk_scores (account_id, score, band, model_version)
SELECT account_id, s, CASE WHEN s >= 800 THEN 'high' WHEN s >= 500 THEN 'medium' ELSE 'low' END, 'gbm-2026.12'
FROM (SELECT account_id, (random() * 1000)::int AS s FROM accounts) x;

ANALYZE;
