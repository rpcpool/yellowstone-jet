--
-- Migration: keep the durable tables for 60 days.
--
-- DESTRUCTIVE: this deletes rows older than 60 days. Before, the limit was 90 or 180 days. Skip it to keep more
-- history. No other migration depends on it.
-- ttl_only_drop_parts deletes a day of data as whole parts, so a row can stay up to one day longer.
-- Idempotent: each statement sets the same value on each run.
--

ALTER TABLE jet.txn_trace MODIFY SETTING ttl_only_drop_parts = 1;
ALTER TABLE jet.txn_trace MODIFY TTL ts + INTERVAL 60 DAY;

ALTER TABLE jet.landed_transaction_entry_pos MODIFY SETTING ttl_only_drop_parts = 1;
ALTER TABLE jet.landed_transaction_entry_pos MODIFY TTL ts + INTERVAL 60 DAY;

ALTER TABLE jet.landed_transactions MODIFY SETTING ttl_only_drop_parts = 1;
ALTER TABLE jet.landed_transactions MODIFY TTL ts + INTERVAL 60 DAY;

ALTER TABLE jet.landed_transaction_slot_latency_1m MODIFY SETTING ttl_only_drop_parts = 1;
ALTER TABLE jet.landed_transaction_slot_latency_1m MODIFY TTL window_start + INTERVAL 60 DAY;

ALTER TABLE jet.chain_entry_txn_bucket_distribution MODIFY SETTING ttl_only_drop_parts = 1;
ALTER TABLE jet.chain_entry_txn_bucket_distribution MODIFY TTL slot_first_seen_ts + INTERVAL 60 DAY;

ALTER TABLE jet.chain_entry_txn_bucket_density_histogram_1m MODIFY SETTING ttl_only_drop_parts = 1;
ALTER TABLE jet.chain_entry_txn_bucket_density_histogram_1m MODIFY TTL period_start + INTERVAL 60 DAY;
