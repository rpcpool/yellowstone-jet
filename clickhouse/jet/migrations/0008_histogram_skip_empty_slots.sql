--
-- Migration: leave slots without transactions out of mv_chain_entry_txn_bucket_density_histogram_1m.
-- Their share is 0/0 (NaN), which has no density bin.
-- Idempotent: MODIFY QUERY overwrites the view's query with the same one on each run.
--

ALTER TABLE jet.mv_chain_entry_txn_bucket_density_histogram_1m MODIFY QUERY
SELECT
    toStartOfMinute(now()) - INTERVAL 2 MINUTE AS period_start,
    bucket,
    least(50, toUInt8(floor(bucket_txn_share * 256 * 10))) AS density_bin,
    count() AS n_observations
FROM jet.chain_entry_txn_bucket_distribution FINAL
WHERE slot_first_seen_ts >= toStartOfMinute(now()) - INTERVAL 2 MINUTE
  AND slot_first_seen_ts <  toStartOfMinute(now()) - INTERVAL 1 MINUTE
  AND isFinite(bucket_txn_share)
GROUP BY bucket, density_bin;
