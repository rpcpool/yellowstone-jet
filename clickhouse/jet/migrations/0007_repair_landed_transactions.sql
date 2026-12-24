--
-- Migration: add mv_landed_transactions_1m, which adds the landings that mv_landed_transactions missed.
-- Idempotent. It covers the newest 2700 slots, so it does not fill older gaps.
--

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
