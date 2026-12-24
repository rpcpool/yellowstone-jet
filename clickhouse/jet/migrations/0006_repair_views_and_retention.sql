--
-- Migration: add the two repair views, skip empty slots in the density histogram, and keep 60 days of data.
-- DESTRUCTIVE: the last section deletes rows older than 60 days. Apply 0004 and 0005 before this file, not after.
-- Idempotent: if a run stops partway, run the whole file again.
--

-- Adds the landings that mv_landed_transactions missed, for the newest 2700 slots.
CREATE MATERIALIZED VIEW IF NOT EXISTS jet.mv_landed_transactions_1m
REFRESH EVERY 1 MINUTE
APPEND
TO jet.landed_transactions
AS
WITH
    150 AS max_slots_to_land,
    (SELECT slot FROM jet.chain_transaction_staging ORDER BY slot DESC LIMIT 1) - 2700 AS first_slot
SELECT
    lt.signature AS signature,
    lt.failed AS failed,
    lt.txn_index AS txn_index,
    tt.remote_peer_identity AS trace_remote_peer_identity,
    tt.remote_peer_addr AS trace_remote_peer_addr,
    tt.x_request_id AS trace_x_request_id,
    tt.x_subscription_id AS trace_x_subscription_id,
    tt.signer AS trace_signer,
    assumeNotNull(tt.send_at_slot) AS send_at_slot,
    lt.slot AS landed_slot,
    tt.ts AS trace_inserted_at
FROM jet.txn_trace AS tt
ALL INNER JOIN
(
    SELECT signature, slot, txn_index, failed, ts
    FROM jet.chain_transaction_staging
    WHERE slot > first_slot
      AND ts < now() - INTERVAL 1 MINUTE
      AND cityHash64(signature) IN (
          SELECT cityHash64(signature) FROM jet.txn_trace
          WHERE ts > now() - INTERVAL 30 MINUTE AND state = 'sent'
      )
      AND (slot, signature) NOT IN (
          SELECT landed_slot, signature FROM jet.landed_transactions WHERE landed_slot > first_slot
      )
    ORDER BY slot
    LIMIT 100000
) AS lt ON tt.signature = lt.signature
WHERE tt.ts > now() - INTERVAL 30 MINUTE
  AND tt.state = 'sent'
  AND tt.send_at_slot BETWEEN lt.slot - max_slots_to_land AND lt.slot
ORDER BY tt.ts <= lt.ts DESC, tt.ts DESC, tt._block_number DESC, tt._part_offset DESC
LIMIT 1 BY lt.slot, lt.signature;

-- Replaces the insert-triggered mv_landed_transaction_entry_pos, which lost a position when the entries of a slot
-- arrived after its transactions or on another replica. The old view goes only after the new one exists.
CREATE MATERIALIZED VIEW IF NOT EXISTS jet.mv_landed_transaction_entry_pos_1m
REFRESH EVERY 1 MINUTE
APPEND
TO jet.landed_transaction_entry_pos
AS
WITH
    (SELECT landed_slot FROM jet.landed_transactions ORDER BY landed_slot DESC LIMIT 1) - 4500 AS first_slot,
    missing AS
    (
        SELECT signature, landed_slot, txn_index
        FROM jet.landed_transactions
        WHERE landed_slot > first_slot
          AND (landed_slot, txn_index) NOT IN (
              SELECT slot, txn_index FROM jet.landed_transaction_entry_pos WHERE slot > first_slot
          )
        ORDER BY landed_slot DESC
        LIMIT 1 BY landed_slot, txn_index
        LIMIT 200000
    )
SELECT
    lt.signature AS signature,
    lt.landed_slot AS slot,
    es.entry_index AS entry_index,
    lt.txn_index AS txn_index
FROM missing AS lt
ASOF INNER JOIN
(
    SELECT
        slot,
        entry_index,
        txn_count_cumu_upper_bound,
        toUInt64(txn_count_cumu_upper_bound - txn_count) AS txn_count_cumu_lower_bound
    FROM
    (
        SELECT
            slot,
            entry_index,
            txn_count,
            sum(txn_count) OVER (
                PARTITION BY slot
                ORDER BY entry_index
                ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
            ) AS txn_count_cumu_upper_bound,
            count() OVER (PARTITION BY slot) AS entries,
            max(entry_index) OVER (PARTITION BY slot) AS last_entry_index,
            max(conflict) OVER (PARTITION BY slot) AS slot_conflict
        FROM
        (
            SELECT
                slot,
                entry_index,
                max(executed_transactions_count) AS txn_count,
                txn_count != min(executed_transactions_count) AS conflict
            FROM jet.chain_entry_staging
            WHERE slot > first_slot AND slot IN (SELECT landed_slot FROM missing)
            GROUP BY slot, entry_index
        )
    )
    WHERE entries = last_entry_index + 1 AND NOT slot_conflict AND txn_count > 0
) AS es
ON lt.landed_slot = es.slot
AND lt.txn_index >= es.txn_count_cumu_lower_bound
WHERE lt.txn_index < es.txn_count_cumu_upper_bound;

DROP VIEW IF EXISTS jet.mv_landed_transaction_entry_pos;

-- Leaves out slots without transactions. Their share is 0/0 (NaN), which has no density bin.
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

-- RETENTION: deletes rows older than 60 days from the tables below. The limit was 90 or 180 days before.
-- ttl_only_drop_parts deletes a day of data as whole parts, so a row can stay up to one day longer.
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
