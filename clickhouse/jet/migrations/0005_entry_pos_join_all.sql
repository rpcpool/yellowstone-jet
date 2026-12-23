--
-- Migration: give every transaction in an entry a position in mv_landed_transaction_entry_pos.
-- Idempotent: MODIFY QUERY overwrites the view's query with the same one on each run.
--

ALTER TABLE jet.mv_landed_transaction_entry_pos MODIFY QUERY
SELECT
    lt.signature AS signature,
    lt.landed_slot AS slot,
    es.entry_index AS entry_index,
    lt.txn_index AS txn_index
FROM jet.landed_transactions AS lt
ALL INNER JOIN (
    SELECT
        slot,
        entry_index,
        sum(txn_count) OVER (
            PARTITION BY slot
            ORDER BY entry_index
            ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
        ) AS txn_count_cumu_upper_bound,
        txn_count_cumu_upper_bound - txn_count AS txn_count_cumu_lower_bound
    FROM (
        SELECT
            slot,
            entry_index,
            max(executed_transactions_count) AS txn_count
        FROM jet.chain_entry_staging
        WHERE slot IN (SELECT landed_slot FROM jet.landed_transactions)
        GROUP BY slot, entry_index
    )
) AS es
ON lt.landed_slot = es.slot
AND lt.txn_index < es.txn_count_cumu_upper_bound
AND lt.txn_index >= es.txn_count_cumu_lower_bound
SETTINGS join_use_nulls = 1;
