-- Scale act: an event into one of the evt_NNNN tables.
\set n random(1, :scale_tables)
\set acct random(1, :accounts)
SELECT format('INSERT INTO evt_%s (account_id, kind, amount) VALUES (%s, %L, %s)',
              lpad(:n::text, 4, '0'), :acct, 'event', round((random() * 500)::numeric, 2)) AS stmt \gset
:stmt;
