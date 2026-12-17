-- Risk model rescoring: upsert on the primary key.
\set acct random(1, :accounts)
\set s random(0, 999)
INSERT INTO risk_scores (account_id, score, band, model_version, scored_at)
VALUES (:acct, :s, CASE WHEN :s >= 800 THEN 'high' WHEN :s >= 500 THEN 'medium' ELSE 'low' END, 'gbm-2026.12', clock_timestamp())
ON CONFLICT (account_id) DO UPDATE SET score = EXCLUDED.score, band = EXCLUDED.band,
  model_version = EXCLUDED.model_version, scored_at = EXCLUDED.scored_at;
