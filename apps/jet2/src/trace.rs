//! The trace forwarder: a tokio task that moves the sender thread's [`TraceRecord`]s from
//! the trace ring to jet's trace drains (Lewis or the HTTP transaction trace drain).
//!
//! ```ignore
//! let (sink, drain_input) = tokio::sync::mpsc::unbounded_channel();
//! // `drain_input` feeds `create_lewis_pipeline` or `HttpTxnTraceDrain`, as in jet.
//! tokio::spawn(trace::forward(trace_consumer, sink, cancel.child_token()));
//! ```
//!
//! # Contract
//!
//! - **Each record becomes one [`TpuSenderResponse`]** ([`to_response`]), the one jet's
//!   TPU client emits for the same outcome, so each drain records it as it records jet's:
//!   `TxSent` when the leader acknowledged it; `TxDrop` when it was never sent (no ready
//!   connection is jet's [`TxDropReason::RemotePeerUnreachable`], no free payload slot its
//!   [`TxDropReason::RateLimited`]); `TxFailed` when a send was attempted and lost. Its
//!   transaction info is the record's [`JetTxnInfo`], which is what the drains downcast to.
//! - **The forwarder never refuses the sender:** the sender thread counts a full ring as a
//!   dropped record ([`trace_record_dropped`](crate::metrics::trace_record_dropped)); this
//!   task only empties the ring, every 5 ms.
//! - **It stops on cancel, after emptying the ring,** or as soon as the drain's receiver is
//!   dropped (records still in the ring are then lost).
//!
//! This runs on tokio, so it may allocate: each `TxFailed` carries a `String`, each
//! `TxDrop` a one-entry `VecDeque`.

use {
    crate::{
        link::ring::RingConsumer,
        messages::{TraceEvent, TraceRecord},
    },
    std::{collections::VecDeque, ops::ControlFlow, time::Duration},
    tokio::{
        sync::mpsc::UnboundedSender,
        time::{self, MissedTickBehavior},
    },
    tokio_util::sync::CancellationToken,
    yellowstone_jet::transactions::JetTxnInfo,
    yellowstone_jet_tpu_client::core::{
        TpuSenderResponse, TpuSenderTxn, TpuSenderTxnInfo, TxDrop, TxDropReason, TxFailed, TxSent,
    },
};

/// How often [`forward`] empties the trace ring.
const DRAIN_INTERVAL: Duration = Duration::from_millis(5);

/// The most records [`forward`] moves per [`DRAIN_INTERVAL`] tick, so a busy ring cannot
/// keep the task from yielding to the runtime.
const MAX_RECORDS_PER_TICK: usize = 4096;

/// The attempt count of the one transaction in a [`TxDrop`] built by [`to_response`]: the
/// count jet's TPU client gives a transaction dropped before its first send (both drains
/// ignore it).
const DROPPED_TXN_ATTEMPTS: usize = 1;

/// Converts a trace record into the response jet's trace drains consume.
///
/// [`forward`] calls it for every record; call it directly only to feed a drain some other
/// way.
///
/// # Arguments
///
/// * `record` - What happened to one transaction sent to one leader.
///
/// # Returns
///
/// The response jet's TPU client emits for the same outcome:
///
/// | `record.event` | Response |
/// |---|---|
/// | [`TraceEvent::Acked`] | [`TpuSenderResponse::TxSent`] |
/// | [`TraceEvent::NotReady`] | [`TpuSenderResponse::TxDrop`], [`TxDropReason::RemotePeerUnreachable`] |
/// | [`TraceEvent::NoPayloadSlot`], [`TraceEvent::ConnBusy`] | [`TpuSenderResponse::TxDrop`], [`TxDropReason::RateLimited`] |
/// | [`TraceEvent::Stopped`], [`TraceEvent::ConnLost`], [`TraceEvent::Rejected`] | [`TpuSenderResponse::TxFailed`], with a short fixed `failure_reason` naming the event |
///
/// `remote_peer_identity` is always the leader. `TxSent` and `TxFailed` carry the leader's
/// TPU QUIC address in `remote_peer_addr` and `record.info` in `info`. A `TxDrop` has no
/// address, as in jet, and holds one transaction, whose `remote_peer` is the leader, whose
/// `info` is `record.info` and whose wire bytes are empty (no drain reads them). Downcast
/// an `info` with
/// [`TpuSenderTxnInfo::downcast_ref::<JetTxnInfo>`](TpuSenderTxnInfo::downcast_ref).
///
/// # Examples
///
/// ```ignore
/// let response = trace::to_response(&record);
/// sink.send(response)?;
/// ```
pub fn to_response(record: &TraceRecord) -> TpuSenderResponse {
    let info = Some(TpuSenderTxnInfo::new::<JetTxnInfo>(record.info));
    let failure_reason = match record.event {
        TraceEvent::Acked => {
            return TpuSenderResponse::TxSent(TxSent {
                remote_peer_identity: record.leader,
                remote_peer_addr: record.leader_addr,
                info,
            });
        }
        TraceEvent::NotReady => {
            return dropped(record, info, TxDropReason::RemotePeerUnreachable);
        }
        // jet's equivalent of both: a full per-leader queue.
        TraceEvent::NoPayloadSlot | TraceEvent::ConnBusy => {
            return dropped(record, info, TxDropReason::RateLimited);
        }
        TraceEvent::Stopped => "stream stopped by the leader before it was acknowledged",
        TraceEvent::ConnLost => "connection lost before the leader acknowledged it",
        TraceEvent::Rejected => "connection not ready when the send was attempted",
    };
    TpuSenderResponse::TxFailed(TxFailed {
        remote_peer_identity: record.leader,
        remote_peer_addr: record.leader_addr,
        failure_reason: failure_reason.to_owned(),
        info,
    })
}

/// Builds the [`TpuSenderResponse::TxDrop`] jet's TPU client emits for one transaction it
/// dropped before sending it to `record.leader`.
///
/// # Arguments
///
/// * `record` - The dropped transaction's trace record.
/// * `info` - `record.info`, already wrapped for the response.
/// * `drop_reason` - jet's reason for the equivalent drop.
///
/// # Returns
///
/// A `TxDrop` for the leader holding one transaction with `info` and empty wire bytes.
fn dropped(
    record: &TraceRecord,
    info: Option<TpuSenderTxnInfo>,
    drop_reason: TxDropReason,
) -> TpuSenderResponse {
    // The drains read only the transaction's info; an empty owner avoids copying the wire,
    // which the trace record does not carry anyway.
    let txn = TpuSenderTxn::from_owned(record.leader, [0u8; 0], info);
    TpuSenderResponse::TxDrop(TxDrop {
        remote_peer_identity: record.leader,
        drop_reason,
        dropped_tx_vec: VecDeque::from([(txn, DROPPED_TXN_ATTEMPTS)]),
    })
}

/// Moves trace records from the sender thread's trace ring to the trace drains until
/// cancelled or until the drains are gone.
///
/// Spawn it once on tokio, with the consuming end of the trace ring and the sending end
/// of the channel jet's Lewis pipeline or HTTP trace drain reads.
///
/// # Arguments
///
/// * `records` - The trace ring's consuming end; the sender thread holds the producer.
/// * `sink` - Where each [`to_response`] goes: the channel the trace drain reads.
/// * `cancel` - Stops the task; what is in the ring at that point is still forwarded.
///
/// # Returns
///
/// Completes once `cancel` fired and the ring is empty, or as soon as `sink`'s receiver is
/// dropped (records still in the ring are then lost). Cancel it after the sender thread
/// has stopped, so its last records are forwarded too.
///
/// # Examples
///
/// ```ignore
/// let (sink, drain_input) = tokio::sync::mpsc::unbounded_channel();
/// let forwarder = tokio::spawn(trace::forward(trace_consumer, sink, cancel.child_token()));
/// // ... at shutdown, after the sender thread has stopped:
/// cancel.cancel();
/// forwarder.await?;
/// ```
pub async fn forward(
    mut records: RingConsumer<'static, TraceRecord>,
    sink: UnboundedSender<TpuSenderResponse>,
    cancel: CancellationToken,
) {
    let mut ticks = time::interval(DRAIN_INTERVAL);
    // After a slow tick, wait a full interval rather than firing the missed ticks in a burst.
    ticks.set_missed_tick_behavior(MissedTickBehavior::Delay);
    loop {
        tokio::select! {
            // Cancel first, so a cancelled forwarder empties the ring and returns instead of
            // waiting for another tick.
            biased;
            () = cancel.cancelled() => {
                // No limit: this ends once it catches up with the sender thread, which
                // produces a record per completed send, far slower than this pops.
                let _ = drain(&mut records, &sink, usize::MAX);
                return;
            }
            () = sink.closed() => break,
            _ = ticks.tick() => {
                if drain(&mut records, &sink, MAX_RECORDS_PER_TICK).is_break() {
                    break;
                }
            }
        }
    }
    tracing::warn!("trace drain closed: no more transaction traces are forwarded");
}

/// Pops up to `max_records` records and sends each, converted, to `sink`.
///
/// # Arguments
///
/// * `records` - The trace ring's consuming end.
/// * `sink` - The trace drain's channel.
/// * `max_records` - The most records to move in this call.
///
/// # Returns
///
/// [`ControlFlow::Continue`] when the ring is empty or `max_records` were moved;
/// [`ControlFlow::Break`] when `sink`'s receiver is gone (the record just popped is lost).
fn drain(
    records: &mut RingConsumer<'static, TraceRecord>,
    sink: &UnboundedSender<TpuSenderResponse>,
    max_records: usize,
) -> ControlFlow<()> {
    for _ in 0..max_records {
        let Some(record) = records.pop() else {
            break;
        };
        if sink.send(to_response(&record)).is_err() {
            return ControlFlow::Break(());
        }
    }
    ControlFlow::Continue(())
}

#[cfg(test)]
mod tests {
    use {
        super::*,
        crate::{
            carve::{Carver, Footprint, REGION_ALIGN},
            link::ring::{self, RingLayout, RingProducer},
        },
        solana_pubkey::Pubkey,
        solana_signature::Signature,
        std::net::SocketAddr,
        tokio::sync::mpsc::{UnboundedReceiver, unbounded_channel},
        uuid::Uuid,
    };

    /// Waits at most this long for the forwarder; it normally takes one tick.
    const WAIT: Duration = Duration::from_secs(2);

    /// Every [`TraceEvent`] that becomes a [`TpuSenderResponse::TxFailed`].
    const FAILED_EVENTS: [TraceEvent; 3] = [
        TraceEvent::Stopped,
        TraceEvent::ConnLost,
        TraceEvent::Rejected,
    ];

    /// Every [`TraceEvent`] that becomes a [`TpuSenderResponse::TxDrop`], with jet's reason
    /// for the equivalent drop.
    const DROPPED_EVENTS: [(TraceEvent, TxDropReason); 3] = [
        (TraceEvent::NotReady, TxDropReason::RemotePeerUnreachable),
        (TraceEvent::NoPayloadSlot, TxDropReason::RateLimited),
        (TraceEvent::ConnBusy, TxDropReason::RateLimited),
    ];

    /// What jet's HTTP trace drain (`apps/jet/src/txn_trace_drain.rs`, `get_txn_info` then
    /// `into_txn_trace_entry`) writes for one transaction, minus what it derives from these
    /// fields alone (the solana client lookup and the drain id).
    #[derive(Debug, PartialEq, Eq)]
    struct HttpTraceEntry {
        signature: Signature,
        send_at_slot: u64,
        x_request_id: Option<Uuid>,
        x_subscription_id: Option<Uuid>,
        signer: Pubkey,
        state: &'static str,
        error_msg: Option<String>,
        remote_peer_identity: Pubkey,
        remote_peer_addr: Option<SocketAddr>,
        drop_reason: Option<&'static str>,
    }

    /// What jet's Lewis adapter (`apps/jet/src/grpc_lewis.rs`, `handle_gateway_response`)
    /// puts in one event, minus the timestamp and jet id.
    #[derive(Debug, PartialEq, Eq)]
    struct LewisEvent {
        signature: Signature,
        validator: Pubkey,
        tpu_addr: Option<SocketAddr>,
        slot: u64,
        error: Option<String>,
    }

    /// Reads `response` with the field reads of jet's HTTP trace drain: the same variants,
    /// the same `info` downcast (entries whose info is not a [`JetTxnInfo`] are skipped),
    /// and the same fields per state.
    ///
    /// # Arguments
    ///
    /// * `response` - The response to read.
    ///
    /// # Returns
    ///
    /// One entry per transaction the drain would write.
    fn http_drain_entries(response: &TpuSenderResponse) -> Vec<HttpTraceEntry> {
        let entry = |info: &JetTxnInfo,
                     state,
                     error_msg,
                     remote_peer_identity,
                     remote_peer_addr,
                     drop_reason| HttpTraceEntry {
            signature: info.signature,
            send_at_slot: info.send_at_slot,
            x_request_id: info.x_request_id,
            x_subscription_id: info.x_subscription_id,
            signer: info.signer,
            state,
            error_msg,
            remote_peer_identity,
            remote_peer_addr,
            drop_reason,
        };
        match response {
            TpuSenderResponse::TxSent(sent) => sent
                .info
                .as_ref()
                .and_then(|info| info.downcast_ref::<JetTxnInfo>())
                .map(|info| {
                    entry(
                        info,
                        "sent",
                        None,
                        sent.remote_peer_identity,
                        Some(sent.remote_peer_addr),
                        None,
                    )
                })
                .into_iter()
                .collect(),
            TpuSenderResponse::TxFailed(failed) => failed
                .info
                .as_ref()
                .and_then(|info| info.downcast_ref::<JetTxnInfo>())
                .map(|info| {
                    entry(
                        info,
                        "failed",
                        Some(failed.failure_reason.clone()),
                        failed.remote_peer_identity,
                        Some(failed.remote_peer_addr),
                        None,
                    )
                })
                .into_iter()
                .collect(),
            TpuSenderResponse::TxDrop(drop) => drop
                .dropped_tx_vec
                .iter()
                .filter_map(|(dropped_txn, _attempt)| {
                    dropped_txn
                        .info
                        .as_ref()
                        .and_then(|info| info.downcast_ref::<JetTxnInfo>())
                })
                .map(|info| {
                    entry(
                        info,
                        "drop",
                        None,
                        drop.remote_peer_identity,
                        None,
                        Some(drop.drop_reason.as_str()),
                    )
                })
                .collect(),
        }
    }

    /// Reads `response` with the field reads of jet's Lewis adapter: the same variants, the
    /// same `info` downcast (entries whose info is not a [`JetTxnInfo`] are skipped), and the
    /// same fields per variant.
    ///
    /// # Arguments
    ///
    /// * `response` - The response to read.
    ///
    /// # Returns
    ///
    /// One event per transaction the adapter would send.
    fn lewis_events(response: &TpuSenderResponse) -> Vec<LewisEvent> {
        let event = |info: &JetTxnInfo, validator, tpu_addr, error| LewisEvent {
            signature: info.signature,
            validator,
            tpu_addr,
            slot: info.send_at_slot,
            error,
        };
        match response {
            TpuSenderResponse::TxSent(sent) => sent
                .info
                .as_ref()
                .and_then(|info| info.downcast_ref::<JetTxnInfo>())
                .map(|info| {
                    event(
                        info,
                        sent.remote_peer_identity,
                        Some(sent.remote_peer_addr),
                        None,
                    )
                })
                .into_iter()
                .collect(),
            TpuSenderResponse::TxFailed(failed) => failed
                .info
                .as_ref()
                .and_then(|info| info.downcast_ref::<JetTxnInfo>())
                .map(|info| {
                    event(
                        info,
                        failed.remote_peer_identity,
                        Some(failed.remote_peer_addr),
                        Some(failed.failure_reason.clone()),
                    )
                })
                .into_iter()
                .collect(),
            TpuSenderResponse::TxDrop(drop) => {
                // Lewis records the reason's `Display`, not its `as_str`.
                let drop_reason = drop.drop_reason.to_string();
                drop.dropped_tx_vec
                    .iter()
                    .filter_map(|(dropped_txn, _attempt_count)| {
                        dropped_txn
                            .info
                            .as_ref()
                            .and_then(|info| info.downcast_ref::<JetTxnInfo>())
                    })
                    .map(|info| {
                        event(
                            info,
                            drop.remote_peer_identity,
                            None,
                            Some(drop_reason.clone()),
                        )
                    })
                    .collect()
            }
        }
    }

    /// Builds the [`TxDrop`] jet's TPU client emits when it drops one transaction for
    /// `record.leader`, as `crates/tpu-client/src/core.rs` does for a full per-leader queue
    /// (`VecDeque::from([(tx, 1)])`), with real wire bytes.
    ///
    /// # Arguments
    ///
    /// * `record` - The transaction and leader.
    /// * `drop_reason` - Why jet dropped it.
    ///
    /// # Returns
    ///
    /// The response jet would hand its drains.
    fn jet_drop(record: &TraceRecord, drop_reason: TxDropReason) -> TpuSenderResponse {
        let txn = TpuSenderTxn::from_owned(
            record.leader,
            b"wire".to_vec(),
            Some(TpuSenderTxnInfo::new(record.info)),
        );
        TpuSenderResponse::TxDrop(TxDrop {
            remote_peer_identity: record.leader,
            drop_reason,
            dropped_tx_vec: VecDeque::from([(txn, 1)]),
        })
    }

    /// Formats a trace ring in a leaked region, so both ends are `'static` like the ones
    /// [`forward`] gets in production.
    ///
    /// # Arguments
    ///
    /// * `depth` - The ring's capacity in records; a power of two.
    ///
    /// # Returns
    ///
    /// The ring's producing and consuming ends.
    fn trace_ring(
        depth: u32,
    ) -> (
        RingProducer<'static, TraceRecord>,
        RingConsumer<'static, TraceRecord>,
    ) {
        let layout = RingLayout { depth };
        let mut footprint = Footprint::default();
        layout.add_to::<TraceRecord>(&mut footprint);
        let len = footprint.total();
        let slab = vec![0u8; len + REGION_ALIGN].leak();
        let offset = slab.as_ptr().align_offset(REGION_ALIGN);
        let mut carver = Carver::new(&mut slab[offset..offset + len]);
        ring::format::<TraceRecord>(&mut carver, &layout).unwrap()
    }

    /// Builds a record told apart from others by `send_at_slot`.
    ///
    /// # Arguments
    ///
    /// * `send_at_slot` - Stored in the record's [`JetTxnInfo`]; tests use it as a sequence
    ///   number.
    /// * `event` - What happened to the transaction.
    ///
    /// # Returns
    ///
    /// The record, with fixed signature, ids, signer, leader and address.
    fn record(send_at_slot: u64, event: TraceEvent) -> TraceRecord {
        TraceRecord {
            info: JetTxnInfo {
                signature: Signature::from([7u8; 64]),
                send_at_slot,
                x_request_id: Some(Uuid::from_u128(1)),
                x_subscription_id: None,
                signer: Pubkey::new_from_array([3u8; 32]),
            },
            leader: Pubkey::new_from_array([9u8; 32]),
            leader_addr: SocketAddr::from(([10, 0, 0, 1], 8009)),
            event,
        }
    }

    /// Reads the [`JetTxnInfo`] out of `response` the way jet's drains do: by downcasting
    /// its `info`.
    ///
    /// # Arguments
    ///
    /// * `response` - A response [`to_response`] built.
    ///
    /// # Returns
    ///
    /// The transaction info the response carries.
    ///
    /// # Panics
    ///
    /// Panics if `response` is a [`TpuSenderResponse::TxDrop`] that does not hold exactly
    /// one transaction, has no `info`, or its `info` is not a [`JetTxnInfo`].
    fn jet_info(response: &TpuSenderResponse) -> JetTxnInfo {
        let info = match response {
            TpuSenderResponse::TxSent(sent) => sent.info.as_ref(),
            TpuSenderResponse::TxFailed(failed) => failed.info.as_ref(),
            TpuSenderResponse::TxDrop(drop) => {
                assert_eq!(drop.dropped_tx_vec.len(), 1, "one transaction per drop");
                drop.dropped_tx_vec[0].0.info.as_ref()
            }
        };
        *info.unwrap().downcast_ref::<JetTxnInfo>().unwrap()
    }

    /// Asserts two [`JetTxnInfo`]s are equal field by field (it has no [`PartialEq`]).
    ///
    /// # Arguments
    ///
    /// * `actual` - The info read back from a response.
    /// * `expected` - The info the record carried.
    ///
    /// # Panics
    ///
    /// Panics if any field differs.
    fn assert_info_eq(actual: &JetTxnInfo, expected: &JetTxnInfo) {
        assert_eq!(actual.signature, expected.signature);
        assert_eq!(actual.send_at_slot, expected.send_at_slot);
        assert_eq!(actual.x_request_id, expected.x_request_id);
        assert_eq!(actual.x_subscription_id, expected.x_subscription_id);
        assert_eq!(actual.signer, expected.signer);
    }

    /// Waits for the forwarder's next response, at most [`WAIT`].
    ///
    /// # Arguments
    ///
    /// * `receiver` - The drain's end of the channel.
    ///
    /// # Returns
    ///
    /// The next response, or [`None`] once the forwarder dropped its sink and the channel
    /// is empty.
    ///
    /// # Panics
    ///
    /// Panics if nothing arrives within [`WAIT`].
    async fn recv(
        receiver: &mut UnboundedReceiver<TpuSenderResponse>,
    ) -> Option<TpuSenderResponse> {
        time::timeout(WAIT, receiver.recv()).await.unwrap()
    }

    #[test]
    fn acked_becomes_tx_sent_with_the_jet_info() {
        let record = record(42, TraceEvent::Acked);
        let response = to_response(&record);
        let TpuSenderResponse::TxSent(sent) = &response else {
            panic!("expected TxSent, got {response:?}");
        };
        assert_eq!(sent.remote_peer_identity, record.leader);
        assert_eq!(sent.remote_peer_addr, record.leader_addr);
        assert_info_eq(&jet_info(&response), &record.info);
    }

    #[test]
    fn a_lost_send_becomes_tx_failed_with_its_own_reason() {
        let mut reasons = Vec::new();
        for event in FAILED_EVENTS {
            let record = record(1, event);
            let response = to_response(&record);
            let TpuSenderResponse::TxFailed(failed) = &response else {
                panic!("expected TxFailed for {event:?}, got {response:?}");
            };
            assert_eq!(failed.remote_peer_identity, record.leader);
            assert_eq!(failed.remote_peer_addr, record.leader_addr);
            assert!(!failed.failure_reason.is_empty(), "{event:?}");
            assert_info_eq(&jet_info(&response), &record.info);
            reasons.push(failed.failure_reason.clone());
        }
        reasons.sort();
        reasons.dedup();
        assert_eq!(reasons.len(), FAILED_EVENTS.len(), "reasons must differ");
    }

    #[test]
    fn a_send_never_attempted_becomes_jet_s_tx_drop() {
        for (event, drop_reason) in DROPPED_EVENTS {
            let record = record(5, event);
            let response = to_response(&record);
            let TpuSenderResponse::TxDrop(drop) = &response else {
                panic!("expected TxDrop for {event:?}, got {response:?}");
            };
            assert_eq!(drop.remote_peer_identity, record.leader, "{event:?}");
            assert_eq!(drop.drop_reason.as_str(), drop_reason.as_str(), "{event:?}");
            assert_eq!(drop.dropped_tx_vec.len(), 1, "{event:?}");
            let (txn, attempts) = &drop.dropped_tx_vec[0];
            assert_eq!(txn.remote_peer, record.leader, "{event:?}");
            assert_eq!(*attempts, DROPPED_TXN_ATTEMPTS, "{event:?}");
            assert_info_eq(&jet_info(&response), &record.info);
        }
    }

    #[test]
    fn the_http_drain_records_a_drop_as_jet_s_drop() {
        for (event, drop_reason) in DROPPED_EVENTS {
            let record = record(5, event);
            let entries = http_drain_entries(&to_response(&record));
            assert_eq!(
                entries,
                [HttpTraceEntry {
                    signature: record.info.signature,
                    send_at_slot: record.info.send_at_slot,
                    x_request_id: record.info.x_request_id,
                    x_subscription_id: record.info.x_subscription_id,
                    signer: record.info.signer,
                    state: "drop",
                    error_msg: None,
                    remote_peer_identity: record.leader,
                    remote_peer_addr: None,
                    drop_reason: Some(drop_reason.as_str()),
                }],
                "{event:?}"
            );
            assert_eq!(
                entries,
                http_drain_entries(&jet_drop(&record, drop_reason)),
                "{event:?}"
            );
        }
    }

    #[test]
    fn lewis_records_a_drop_as_jet_s_drop() {
        for (event, drop_reason) in DROPPED_EVENTS {
            let record = record(5, event);
            let events = lewis_events(&to_response(&record));
            assert_eq!(
                events,
                [LewisEvent {
                    signature: record.info.signature,
                    validator: record.leader,
                    tpu_addr: None,
                    slot: record.info.send_at_slot,
                    error: Some(drop_reason.to_string()),
                }],
                "{event:?}"
            );
            assert_eq!(
                events,
                lewis_events(&jet_drop(&record, drop_reason)),
                "{event:?}"
            );
        }
    }

    #[test]
    fn the_drains_record_a_lost_send_as_failed_with_the_leader_address() {
        for event in FAILED_EVENTS {
            let record = record(6, event);
            let response = to_response(&record);
            let TpuSenderResponse::TxFailed(failed) = &response else {
                panic!("expected TxFailed for {event:?}, got {response:?}");
            };
            let entries = http_drain_entries(&response);
            assert_eq!(entries.len(), 1, "{event:?}");
            assert_eq!(entries[0].state, "failed", "{event:?}");
            assert_eq!(entries[0].error_msg.as_ref(), Some(&failed.failure_reason));
            assert_eq!(entries[0].remote_peer_addr, Some(record.leader_addr));
            assert_eq!(entries[0].drop_reason, None, "{event:?}");
            assert_eq!(
                lewis_events(&response),
                [LewisEvent {
                    signature: record.info.signature,
                    validator: record.leader,
                    tpu_addr: Some(record.leader_addr),
                    slot: record.info.send_at_slot,
                    error: Some(failed.failure_reason.clone()),
                }],
                "{event:?}"
            );
        }
    }

    #[test]
    fn the_drains_record_an_ack_as_sent_with_the_leader_address() {
        let record = record(7, TraceEvent::Acked);
        let response = to_response(&record);
        let entries = http_drain_entries(&response);
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].state, "sent");
        assert_eq!(entries[0].error_msg, None);
        assert_eq!(entries[0].remote_peer_addr, Some(record.leader_addr));
        assert_eq!(
            lewis_events(&response),
            [LewisEvent {
                signature: record.info.signature,
                validator: record.leader,
                tpu_addr: Some(record.leader_addr),
                slot: record.info.send_at_slot,
                error: None,
            }]
        );
    }

    #[test]
    fn drain_moves_at_most_the_limit_and_keeps_the_rest() {
        let (mut producer, mut consumer) = trace_ring(8);
        for send_at_slot in 0..5 {
            producer
                .push(record(send_at_slot, TraceEvent::Acked))
                .unwrap();
        }
        let (sink, mut receiver) = unbounded_channel();
        assert!(drain(&mut consumer, &sink, 3).is_continue());
        for send_at_slot in 0..3 {
            assert_eq!(
                jet_info(&receiver.try_recv().unwrap()).send_at_slot,
                send_at_slot
            );
        }
        assert!(receiver.try_recv().is_err());
        assert!(drain(&mut consumer, &sink, 3).is_continue());
        for send_at_slot in 3..5 {
            assert_eq!(
                jet_info(&receiver.try_recv().unwrap()).send_at_slot,
                send_at_slot
            );
        }
        assert!(consumer.pop().is_none());
    }

    #[test]
    fn drain_of_an_empty_ring_sends_nothing() {
        let (_producer, mut consumer) = trace_ring(4);
        let (sink, mut receiver) = unbounded_channel();
        assert!(drain(&mut consumer, &sink, usize::MAX).is_continue());
        assert!(receiver.try_recv().is_err());
    }

    #[test]
    fn drain_breaks_when_the_receiver_is_gone() {
        let (mut producer, mut consumer) = trace_ring(4);
        producer.push(record(0, TraceEvent::Acked)).unwrap();
        producer.push(record(1, TraceEvent::Acked)).unwrap();
        let (sink, receiver) = unbounded_channel();
        drop(receiver);
        assert!(drain(&mut consumer, &sink, usize::MAX).is_break());
        // It stops at the first failed send: the second record stays in the ring.
        assert_eq!(
            consumer.pop().map(|record| record.info.send_at_slot),
            Some(1)
        );
    }

    #[tokio::test]
    async fn forward_delivers_records_in_order_as_they_arrive() {
        let (mut producer, consumer) = trace_ring(8);
        let (sink, mut receiver) = unbounded_channel();
        let cancel = CancellationToken::new();
        let forwarder = tokio::spawn(forward(consumer, sink, cancel.clone()));

        // Two rounds, each one full ring: the second is pushed only after the first was
        // forwarded, so it exercises the ring's wrap-around through the forwarder.
        for round in 0..2u64 {
            for offset in 0..8 {
                producer
                    .push(record(round * 8 + offset, TraceEvent::NotReady))
                    .unwrap();
            }
            for offset in 0..8 {
                let response = recv(&mut receiver).await.unwrap();
                assert_eq!(jet_info(&response).send_at_slot, round * 8 + offset);
            }
        }

        cancel.cancel();
        time::timeout(WAIT, forwarder).await.unwrap().unwrap();
        // The forwarder dropped its sink when it returned.
        assert!(recv(&mut receiver).await.is_none());
    }

    #[tokio::test]
    async fn forward_cancelled_empties_the_ring_then_returns() {
        let (mut producer, consumer) = trace_ring(8);
        for send_at_slot in 0..8 {
            producer
                .push(record(send_at_slot, TraceEvent::Acked))
                .unwrap();
        }
        let (sink, mut receiver) = unbounded_channel();
        let cancel = CancellationToken::new();
        cancel.cancel();

        time::timeout(WAIT, forward(consumer, sink, cancel))
            .await
            .unwrap();

        for send_at_slot in 0..8 {
            let response = receiver.try_recv().unwrap();
            assert_eq!(jet_info(&response).send_at_slot, send_at_slot);
        }
        // Every record went out and the sink was dropped: the channel is closed and empty.
        assert!(receiver.recv().await.is_none());
    }

    #[tokio::test]
    async fn forward_returns_when_the_receiver_is_dropped_with_an_empty_ring() {
        let (_producer, consumer) = trace_ring(4);
        let (sink, receiver) = unbounded_channel();
        drop(receiver);
        time::timeout(WAIT, forward(consumer, sink, CancellationToken::new()))
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn forward_returns_when_the_receiver_is_dropped_while_running() {
        let (mut producer, consumer) = trace_ring(4);
        let (sink, mut receiver) = unbounded_channel();
        let forwarder = tokio::spawn(forward(consumer, sink, CancellationToken::new()));
        producer.push(record(0, TraceEvent::Acked)).unwrap();
        assert!(recv(&mut receiver).await.is_some());

        drop(receiver);
        time::timeout(WAIT, forwarder).await.unwrap().unwrap();
    }

    #[test]
    fn drain_with_the_limit_exactly_the_ring_length_moves_everything() {
        let (mut producer, mut consumer) = trace_ring(4);
        for send_at_slot in 0..4 {
            producer
                .push(record(send_at_slot, TraceEvent::Acked))
                .unwrap();
        }
        let (sink, mut receiver) = unbounded_channel();
        assert!(drain(&mut consumer, &sink, 4).is_continue());
        for send_at_slot in 0..4 {
            assert_eq!(
                jet_info(&receiver.try_recv().unwrap()).send_at_slot,
                send_at_slot
            );
        }
        assert!(consumer.pop().is_none());
    }

    #[test]
    fn drain_with_a_zero_limit_moves_nothing() {
        let (mut producer, mut consumer) = trace_ring(4);
        producer.push(record(0, TraceEvent::Acked)).unwrap();
        let (sink, mut receiver) = unbounded_channel();
        assert!(drain(&mut consumer, &sink, 0).is_continue());
        assert!(receiver.try_recv().is_err());
        assert_eq!(
            consumer.pop().map(|record| record.info.send_at_slot),
            Some(0)
        );
    }

    #[tokio::test]
    async fn forward_keeps_draining_past_one_tick_s_limit() {
        // One record more than a tick moves: the last one must go out on a later tick.
        let record_count = MAX_RECORDS_PER_TICK as u64 + 1;
        let (mut producer, consumer) = trace_ring(8192);
        for send_at_slot in 0..record_count {
            producer
                .push(record(send_at_slot, TraceEvent::Acked))
                .unwrap();
        }
        let (sink, mut receiver) = unbounded_channel();
        let cancel = CancellationToken::new();
        let forwarder = tokio::spawn(forward(consumer, sink, cancel.clone()));

        // Not cancelled: only the ticks can deliver the record past the limit.
        for send_at_slot in 0..record_count {
            let response = recv(&mut receiver).await.unwrap();
            assert_eq!(jet_info(&response).send_at_slot, send_at_slot);
        }

        cancel.cancel();
        time::timeout(WAIT, forwarder).await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn forward_cancelled_while_running_forwards_what_is_left() {
        let (mut producer, consumer) = trace_ring(8);
        let (sink, mut receiver) = unbounded_channel();
        let cancel = CancellationToken::new();
        let forwarder = tokio::spawn(forward(consumer, sink, cancel.clone()));
        producer.push(record(0, TraceEvent::Acked)).unwrap();
        assert_eq!(
            jet_info(&recv(&mut receiver).await.unwrap()).send_at_slot,
            0
        );

        // Pushed, then cancelled before the test yields: whether a tick or the cancel
        // drain moves them, every one arrives, in order.
        for send_at_slot in 1..9 {
            producer
                .push(record(send_at_slot, TraceEvent::ConnLost))
                .unwrap();
        }
        cancel.cancel();
        time::timeout(WAIT, forwarder).await.unwrap().unwrap();

        for send_at_slot in 1..9 {
            assert_eq!(
                jet_info(&receiver.try_recv().unwrap()).send_at_slot,
                send_at_slot
            );
        }
        assert!(receiver.recv().await.is_none());
    }

    #[tokio::test]
    async fn forward_returns_when_the_receiver_is_dropped_with_records_in_the_ring() {
        let (mut producer, consumer) = trace_ring(4);
        producer.push(record(0, TraceEvent::Acked)).unwrap();
        producer.push(record(1, TraceEvent::Acked)).unwrap();
        let (sink, receiver) = unbounded_channel();
        drop(receiver);
        // Never cancelled: only the closed sink can end it.
        time::timeout(WAIT, forward(consumer, sink, CancellationToken::new()))
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn forward_cancelled_with_the_receiver_dropped_returns() {
        let (mut producer, consumer) = trace_ring(4);
        producer.push(record(0, TraceEvent::Acked)).unwrap();
        let (sink, receiver) = unbounded_channel();
        drop(receiver);
        let cancel = CancellationToken::new();
        cancel.cancel();
        time::timeout(WAIT, forward(consumer, sink, cancel))
            .await
            .unwrap();
    }
}
