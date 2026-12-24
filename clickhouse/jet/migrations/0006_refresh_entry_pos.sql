--
-- Migration: replace the insert-triggered mv_landed_transaction_entry_pos with mv_landed_transaction_entry_pos_1m.
-- The trigger lost a position when the entries of a slot arrived after its transactions, or on another replica.
-- Idempotent. Apply 0004 and 0005 before this one, not after: they alter the view that this one drops.
--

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
