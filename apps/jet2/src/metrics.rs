//! jet2's own metrics, registered in jet's [`REGISTRY`] so `/metrics` serves both.
//!
//! Every counter a hot thread touches is resolved once, at [`init`], into a plain
//! [`IntCounter`] indexed by an enum: recording is one atomic add, with no label lookup and
//! no allocation.
//!
//! Names follow OpenTelemetry's rules as the Prometheus exporter writes them: the `jet2`
//! prefix, no unit, `_total` on counters, `error_type` for a failure's class.
//!
//! | Metric | Meaning |
//! |---|---|
//! | `jet2_ingress_requests_total{jet2_ingress_endpoint, error_type}` | Transaction requests answered; `error_type` is empty on success |
//! | `jet2_sender_transactions_dropped_total{error_type}` | Transactions (per leader) the sender did not hand to jetz |
//! | `jet2_sender_payloads_sent_total` | Payloads handed to jetz |
//! | `jet2_sender_payloads_completed_total{jet2_payload_outcome}` | jetz completions |
//! | `jet2_sender_connections_opened_total` | Connection opens requested |
//! | `jet2_sender_connections_reconnected_total` | Reconnects after an identity change |
//! | `jet2_sender_connections_ended_total{jet2_connection_end_phase, error_type}` | Connections that failed to open or closed |
//! | `jet2_sender_connection_count` | Ready connections now |
//! | `jet2_sender_window_leaders_skipped_total` | Upcoming leaders left out of the window: no TPU QUIC address |
//! | `jet2_sender_identity_changes_total` | Identity changes applied to jetz |
//! | `jet2_trace_records_dropped_total` | Trace records lost: the trace ring was full |

use {
    lazy_static::lazy_static,
    prometheus::{IntCounter, IntCounterVec, IntGauge, Opts},
    std::sync::Once,
    yellowstone_jet::metrics::REGISTRY,
};

/// Which transaction endpoint answered.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Endpoint {
    /// JSON-RPC `sendTransaction` on the solana-like port.
    JsonRpc,
    /// `POST /api/v1/transactions`.
    ApiTransactions,
    /// JSON-RPC on `/api/v1/send-via-tip`.
    SendViaTip,
}

/// How a transaction request ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RequestResult {
    /// Accepted and handed to the sender.
    Ok,
    /// The client's fault: malformed, invalid, preflight, missing tip.
    ClientError,
    /// The request link was full: the sender has not caught up.
    Busy,
    /// Anything else on our side (a response that did not fit, ...).
    ServerError,
}

/// Why the sender did not hand a transaction to jetz for one leader.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DropReason {
    /// Its blockhash is too old.
    Expired,
    /// Already sent in this slot.
    Duplicate,
    /// A shield policy forbids this leader.
    PolicyDenied,
    /// The policy store could not answer.
    PolicyError,
    /// No ready connection to the leader.
    NotReady,
    /// Every jetz payload slot was in flight.
    NoPayloadSlot,
}

/// What jetz reported for a payload.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PayloadOutcome {
    /// The leader's QUIC stack has every byte.
    Acked,
    /// The leader stopped the stream.
    Stopped,
    /// The connection closed first.
    ConnLost,
    /// Never sent: the connection was not ready.
    Rejected,
    /// Never sent: the connection already held its share of jetz's payload slots.
    ConnBusy,
}

/// When a connection ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EndPhase {
    /// It never became ready.
    Open,
    /// It was ready.
    Established,
}

/// Why a connection ended, as jetz reports it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EndReason {
    SetupFailed,
    HandshakeTimeout,
    IdleTimeout,
    PeerClosed,
    PeerError,
    ProtocolError,
    Local,
}

const ENDPOINTS: [(Endpoint, &str); 3] = [
    (Endpoint::JsonRpc, "jsonrpc"),
    (Endpoint::ApiTransactions, "api_transactions"),
    (Endpoint::SendViaTip, "send_via_tip"),
];
const RESULTS: [(RequestResult, &str); 4] = [
    (RequestResult::Ok, ""),
    (RequestResult::ClientError, "client_error"),
    (RequestResult::Busy, "busy"),
    (RequestResult::ServerError, "server_error"),
];
const DROP_REASONS: [(DropReason, &str); 6] = [
    (DropReason::Expired, "expired"),
    (DropReason::Duplicate, "duplicate"),
    (DropReason::PolicyDenied, "policy_denied"),
    (DropReason::PolicyError, "policy_error"),
    (DropReason::NotReady, "not_ready"),
    (DropReason::NoPayloadSlot, "no_payload_slot"),
];
const OUTCOMES: [(PayloadOutcome, &str); 5] = [
    (PayloadOutcome::Acked, "acked"),
    (PayloadOutcome::Stopped, "stopped"),
    (PayloadOutcome::ConnLost, "conn_lost"),
    (PayloadOutcome::Rejected, "rejected"),
    (PayloadOutcome::ConnBusy, "conn_busy"),
];
const PHASES: [(EndPhase, &str); 2] = [
    (EndPhase::Open, "open"),
    (EndPhase::Established, "established"),
];
const END_REASONS: [(EndReason, &str); 7] = [
    (EndReason::SetupFailed, "setup_failed"),
    (EndReason::HandshakeTimeout, "handshake_timeout"),
    (EndReason::IdleTimeout, "idle_timeout"),
    (EndReason::PeerClosed, "peer_closed"),
    (EndReason::PeerError, "peer_error"),
    (EndReason::ProtocolError, "protocol_error"),
    (EndReason::Local, "local"),
];

/// Index of `value` in a `(value, label)` table.
fn index_of<T: PartialEq + Copy>(table: &[(T, &str)], value: T) -> usize {
    table
        .iter()
        .position(|(entry, _)| *entry == value)
        .expect("every variant is in its table")
}

lazy_static! {
    static ref INGRESS_REQUESTS_VEC: IntCounterVec = IntCounterVec::new(
        Opts::new(
            "jet2_ingress_requests_total",
            "Transaction requests answered, by endpoint and error type (empty on success)"
        ),
        &["jet2_ingress_endpoint", "error_type"]
    )
    .expect("valid metric");
    static ref INGRESS_REQUESTS: Vec<IntCounter> = ENDPOINTS
        .iter()
        .flat_map(|(_, endpoint)| RESULTS
            .iter()
            .map(move |(_, result)| INGRESS_REQUESTS_VEC.with_label_values(&[*endpoint, *result])))
        .collect();
    static ref DROPPED_VEC: IntCounterVec = IntCounterVec::new(
        Opts::new(
            "jet2_sender_transactions_dropped_total",
            "Transactions, per leader, the sender did not hand to jetz"
        ),
        &["error_type"]
    )
    .expect("valid metric");
    static ref DROPPED: Vec<IntCounter> = DROP_REASONS
        .iter()
        .map(|(_, reason)| DROPPED_VEC.with_label_values(&[*reason]))
        .collect();
    static ref PAYLOADS_SENT: IntCounter =
        IntCounter::new("jet2_sender_payloads_sent_total", "Payloads handed to jetz")
            .expect("valid metric");
    static ref COMPLETED_VEC: IntCounterVec = IntCounterVec::new(
        Opts::new(
            "jet2_sender_payloads_completed_total",
            "jetz completions, by outcome"
        ),
        &["jet2_payload_outcome"]
    )
    .expect("valid metric");
    static ref COMPLETED: Vec<IntCounter> = OUTCOMES
        .iter()
        .map(|(_, outcome)| COMPLETED_VEC.with_label_values(&[*outcome]))
        .collect();
    static ref CONNECTIONS_OPENED: IntCounter = IntCounter::new(
        "jet2_sender_connections_opened_total",
        "Connection opens requested"
    )
    .expect("valid metric");
    static ref CONNECTIONS_RECONNECTED: IntCounter = IntCounter::new(
        "jet2_sender_connections_reconnected_total",
        "Connections reopened for a new identity"
    )
    .expect("valid metric");
    static ref ENDED_VEC: IntCounterVec = IntCounterVec::new(
        Opts::new(
            "jet2_sender_connections_ended_total",
            "Connections that failed to open or closed"
        ),
        &["jet2_connection_end_phase", "error_type"]
    )
    .expect("valid metric");
    static ref ENDED: Vec<IntCounter> = PHASES
        .iter()
        .flat_map(|(_, phase)| END_REASONS
            .iter()
            .map(move |(_, reason)| ENDED_VEC.with_label_values(&[*phase, *reason])))
        .collect();
    static ref CONNECTION_COUNT: IntGauge =
        IntGauge::new("jet2_sender_connection_count", "Ready connections").expect("valid metric");
    static ref LEADERS_SKIPPED: IntCounter = IntCounter::new(
        "jet2_sender_window_leaders_skipped_total",
        "Upcoming leaders left out of the connection window: no TPU QUIC address"
    )
    .expect("valid metric");
    static ref IDENTITY_CHANGES: IntCounter = IntCounter::new(
        "jet2_sender_identity_changes_total",
        "Identity changes applied to jetz"
    )
    .expect("valid metric");
    static ref TRACE_DROPPED: IntCounter = IntCounter::new(
        "jet2_trace_records_dropped_total",
        "Trace records lost because the trace ring was full"
    )
    .expect("valid metric");
}

/// Registers jet2's metrics in jet's registry and resolves every labelled counter. Call
/// once at startup, before any thread records; later calls do nothing.
pub fn init() {
    static REGISTER: Once = Once::new();
    REGISTER.call_once(|| {
        let collectors: [Box<dyn prometheus::core::Collector>; 11] = [
            Box::new(INGRESS_REQUESTS_VEC.clone()),
            Box::new(DROPPED_VEC.clone()),
            Box::new(PAYLOADS_SENT.clone()),
            Box::new(COMPLETED_VEC.clone()),
            Box::new(CONNECTIONS_OPENED.clone()),
            Box::new(CONNECTIONS_RECONNECTED.clone()),
            Box::new(ENDED_VEC.clone()),
            Box::new(CONNECTION_COUNT.clone()),
            Box::new(LEADERS_SKIPPED.clone()),
            Box::new(IDENTITY_CHANGES.clone()),
            Box::new(TRACE_DROPPED.clone()),
        ];
        for collector in collectors {
            REGISTRY
                .register(collector)
                .expect("jet2 metric registered once");
        }
        // Resolve the label combinations now, so recording never allocates.
        lazy_static::initialize(&INGRESS_REQUESTS);
        lazy_static::initialize(&DROPPED);
        lazy_static::initialize(&COMPLETED);
        lazy_static::initialize(&ENDED);
    });
}

/// Counts one answered transaction request.
pub fn ingress_request(endpoint: Endpoint, result: RequestResult) {
    INGRESS_REQUESTS[index_of(&ENDPOINTS, endpoint) * RESULTS.len() + index_of(&RESULTS, result)]
        .inc();
}

/// Counts one transaction not handed to jetz for one leader.
pub fn transaction_dropped(reason: DropReason) {
    DROPPED[index_of(&DROP_REASONS, reason)].inc();
}

/// Counts one payload handed to jetz.
pub fn payload_sent() {
    PAYLOADS_SENT.inc();
}

/// Counts one jetz completion.
pub fn payload_completed(outcome: PayloadOutcome) {
    COMPLETED[index_of(&OUTCOMES, outcome)].inc();
}

/// Counts one connection open requested.
pub fn connection_opened() {
    CONNECTIONS_OPENED.inc();
}

/// Counts one reconnect after an identity change.
pub fn connection_reconnected() {
    CONNECTIONS_RECONNECTED.inc();
}

/// Counts one connection that failed to open or closed.
pub fn connection_ended(phase: EndPhase, reason: EndReason) {
    ENDED[index_of(&PHASES, phase) * END_REASONS.len() + index_of(&END_REASONS, reason)].inc();
}

/// Sets the number of ready connections.
pub fn connection_count_set(count: usize) {
    CONNECTION_COUNT.set(count as i64);
}

/// Counts one upcoming leader left out of the window.
pub fn window_leader_skipped() {
    LEADERS_SKIPPED.inc();
}

/// Counts one identity change applied to jetz.
pub fn identity_changed() {
    IDENTITY_CHANGES.inc();
}

/// Counts one trace record lost to a full trace ring.
pub fn trace_record_dropped() {
    TRACE_DROPPED.inc();
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn recording_shows_up_in_the_registry_with_its_labels() {
        init();
        init(); // a second call does nothing
        ingress_request(Endpoint::SendViaTip, RequestResult::Busy);
        transaction_dropped(DropReason::NoPayloadSlot);
        payload_completed(PayloadOutcome::ConnLost);
        connection_ended(EndPhase::Established, EndReason::IdleTimeout);
        connection_count_set(3);
        let text = yellowstone_jet::metrics::collect_to_text();
        assert!(text.contains(
            "jet2_ingress_requests_total{error_type=\"busy\",jet2_ingress_endpoint=\"send_via_tip\"}"
        ));
        assert!(
            text.contains("jet2_sender_transactions_dropped_total{error_type=\"no_payload_slot\"}")
        );
        assert!(
            text.contains(
                "jet2_sender_payloads_completed_total{jet2_payload_outcome=\"conn_lost\"}"
            )
        );
        assert!(text.contains(
            "jet2_sender_connections_ended_total{error_type=\"idle_timeout\",jet2_connection_end_phase=\"established\"}"
        ));
        assert!(text.contains("jet2_sender_connection_count 3"));
    }

    #[test]
    fn every_variant_has_its_own_counter() {
        init();
        for (endpoint, _) in ENDPOINTS {
            for (result, _) in RESULTS {
                ingress_request(endpoint, result);
            }
        }
        for (phase, _) in PHASES {
            for (reason, _) in END_REASONS {
                connection_ended(phase, reason);
            }
        }
        assert_eq!(INGRESS_REQUESTS.len(), ENDPOINTS.len() * RESULTS.len());
        assert_eq!(ENDED.len(), PHASES.len() * END_REASONS.len());
    }
}
