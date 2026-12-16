use {
    crate::{cluster_tpu_info::ClusterTpuInfo, transactions::JetTxnInfo},
    bytes::{BufMut, Bytes, BytesMut},
    futures::{Stream, StreamExt},
    hyper::{Method, header::CONTENT_TYPE},
    serde::{Deserialize, Serialize},
    solana_pubkey::Pubkey,
    std::{
        borrow::Cow,
        collections::VecDeque,
        net::SocketAddr,
        pin::Pin,
        sync::Arc,
        time::{Duration, Instant},
    },
    tokio::task::JoinSet,
    url::Url,
    uuid::Uuid,
    yellowstone_jet_tpu_client::core::TpuSenderResponse,
};

pub trait SolanaClientResolver {
    fn get_solana_client(&self, peer_pubkey: &Pubkey) -> Option<String>;
}

impl SolanaClientResolver for ClusterTpuInfo {
    fn get_solana_client(&self, peer_pubkey: &Pubkey) -> Option<String> {
        self.get_solana_client_for_peer(peer_pubkey)
    }
}

#[derive(Debug, Clone, Deserialize)]
pub struct XHeaderEntry {
    pub name: String,
    pub value: String,
}

#[derive(Debug, Clone)]
pub enum Credentials {
    XHeaders(Vec<XHeaderEntry>),
}

impl<'de> Deserialize<'de> for Credentials {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        struct CredentialsVisitor;

        impl<'de> serde::de::Visitor<'de> for CredentialsVisitor {
            type Value = Credentials;

            fn expecting(&self, formatter: &mut std::fmt::Formatter) -> std::fmt::Result {
                formatter.write_str("a map with a single key `x-headers`")
            }

            fn visit_map<A>(self, mut map: A) -> Result<Self::Value, A::Error>
            where
                A: serde::de::MapAccess<'de>,
            {
                let key: String = map
                    .next_key()?
                    .ok_or_else(|| serde::de::Error::custom("expected a single key"))?;

                if key == "x-headers" {
                    Ok(Credentials::XHeaders(map.next_value()?))
                } else {
                    Err(serde::de::Error::unknown_variant(&key, &["x-headers"]))
                }
            }
        }

        deserializer.deserialize_map(CredentialsVisitor)
    }
}

struct NdjsonPayload {
    data: Bytes,
    len: usize,
}

/// A payload the endpoint accepted, with the time its request took.
struct SentPayload {
    latency: Duration,
    lines: usize,
}

/// A send that failed, with the number of lines its dropped payload held.
struct FailedSend {
    error: reqwest::Error,
    lines: usize,
}

type SendResult = Result<SentPayload, FailedSend>;

/// A reconnect probe: the HTTP status the endpoint answered with, or the transport error.
type BoxedProbe = Pin<Box<dyn Future<Output = Result<reqwest::StatusCode, reqwest::Error>> + Send>>;

/// Builds and sends the NDJSON POST requests of an [`HttpTxnTraceDrain`].
struct PayloadSender {
    url: Url,
    credentials: Option<Credentials>,
    client: reqwest::Client,
}

impl PayloadSender {
    /// Builds the NDJSON POST, with the credential headers, that carries `body`.
    fn request(&self, body: Bytes) -> Result<reqwest::Request, reqwest::Error> {
        let request_builder = self.client.request(Method::POST, self.url.as_str());
        let request_builder = match &self.credentials {
            Some(Credentials::XHeaders(headers)) => {
                headers.iter().fold(request_builder, |builder, header| {
                    builder.header(&header.name, &header.value)
                })
            }
            None => request_builder,
        };
        request_builder
            .body(body)
            .header(CONTENT_TYPE, "application/x-ndjson")
            .build()
    }

    /// Builds the POST for `payload` and returns the future that sends it. The future measures
    /// the latency from its first poll. A failed payload is dropped, never sent again.
    ///
    /// # Errors
    ///
    /// Returns the [`reqwest::Error`] when the request cannot be built, e.g. an invalid header.
    fn send(
        &self,
        payload: NdjsonPayload,
    ) -> Result<impl Future<Output = SendResult> + Send + 'static, reqwest::Error> {
        let lines = payload.len;
        let response = self.client.execute(self.request(payload.data)?);
        Ok(async move {
            prom::inc_total_requests();
            let started_at = Instant::now();
            match response.await.and_then(reqwest::Response::error_for_status) {
                Ok(_response) => Ok(SentPayload {
                    latency: started_at.elapsed(),
                    lines,
                }),
                Err(error) => Err(FailedSend { error, lines }),
            }
        })
    }

    /// Waits `delay`, then POSTs an empty body to test the connection. Any HTTP response,
    /// whatever its status, means the endpoint is reachable again.
    ///
    /// # Errors
    ///
    /// Same as [`PayloadSender::send`].
    fn probe_after(&self, delay: Duration) -> Result<BoxedProbe, reqwest::Error> {
        let request = self.request(Bytes::new())?;
        let client = self.client.clone();
        Ok(Box::pin(async move {
            tokio::time::sleep(delay).await;
            Ok(client.execute(request).await?.status())
        }))
    }
}

/// Delay before each reconnect attempt: `initial`, multiplied by 10 after every failed
/// attempt, at most `max`.
#[derive(Debug, Clone, Copy)]
struct ReconnectBackoff {
    initial: Duration,
    max: Duration,
}

impl ReconnectBackoff {
    const DEFAULT: Self = Self {
        initial: Duration::from_millis(100),
        max: Duration::from_secs(10),
    };

    /// Delay before attempt `attempt_number` (counted from 1):
    /// `min(initial * 10^(attempt_number - 1), max)`.
    fn delay(&self, attempt_number: u64) -> Duration {
        // 10^9 is the largest power of 10 in a u32, and 10^9 times any non-zero `initial`
        // already passes any sane `max`.
        let exponent = u32::try_from(attempt_number.saturating_sub(1))
            .unwrap_or(u32::MAX)
            .min(9);
        self.initial
            .saturating_mul(10u32.pow(exponent))
            .min(self.max)
    }
}

/// Probes the endpoint after a transport error until it answers or the attempts run out, and
/// counts the traces the drain drops in the meantime. It never resends a payload.
///
/// # Examples
///
/// ```ignore
/// let mut reconnect = Reconnect::start(error, failed.lines, 3, ReconnectBackoff::DEFAULT, &sender)?;
/// // While `poll_reconnect` is pending, drop new traces and count them.
/// reconnect.dropped_traces += trace_count(&response);
/// match reconnect.poll_reconnect(&sender, cx) {
///     Poll::Ready(Ok(reconnected)) => { /* send the backlog again */ }
///     Poll::Ready(Err(e)) => return Poll::Ready(Err(e)),
///     Poll::Pending => {}
/// }
/// ```
struct Reconnect {
    probe: BoxedProbe,
    attempt_number: u64,
    max_attempts: u64,
    backoff: ReconnectBackoff,
    dropped_traces: u64,
}

/// The end of a [`Reconnect`]: the endpoint answered a probe.
struct Reconnected {
    attempts: u64,
    dropped_traces: u64,
    /// The status the endpoint answered the probe with.
    status: reqwest::StatusCode,
}

impl Reconnect {
    /// Starts reconnecting after `error`, the transport error that dropped a payload of
    /// `dropped_lines` traces. The first probe goes out after `backoff.delay(1)`.
    ///
    /// # Errors
    ///
    /// Returns `error` when `max_attempts` is 0, or the error that prevents building the probe.
    fn start(
        error: reqwest::Error,
        dropped_lines: usize,
        max_attempts: u64,
        backoff: ReconnectBackoff,
        sender: &PayloadSender,
    ) -> Result<Self, HttpTxnTraceDrainError> {
        if max_attempts == 0 {
            return Err(error.into());
        }
        let delay = backoff.delay(1);
        tracing::warn!(
            max_attempts,
            ?delay,
            "txn trace drain lost its endpoint, reconnecting and dropping new traces: {}",
            error.without_url()
        );
        Ok(Self {
            probe: sender.probe_after(delay)?,
            attempt_number: 1,
            max_attempts,
            backoff,
            dropped_traces: dropped_lines as u64,
        })
    }

    /// Drives the current probe. A transport error schedules the next probe; an HTTP response
    /// of any status ends the reconnection.
    ///
    /// # Errors
    ///
    /// Returns the last transport error once `max_attempts` probes failed.
    fn poll_reconnect(
        &mut self,
        sender: &PayloadSender,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<Reconnected, HttpTxnTraceDrainError>> {
        loop {
            let error = match std::task::ready!(self.probe.as_mut().poll(cx)) {
                Ok(status) => {
                    return std::task::Poll::Ready(Ok(Reconnected {
                        attempts: self.attempt_number,
                        dropped_traces: self.dropped_traces,
                        status,
                    }));
                }
                Err(error) => error.without_url(),
            };
            if self.attempt_number >= self.max_attempts {
                tracing::error!(
                    attempts = self.attempt_number,
                    dropped_traces = self.dropped_traces,
                    "txn trace drain gave up reconnecting: {error}"
                );
                return std::task::Poll::Ready(Err(error.into()));
            }
            self.attempt_number += 1;
            let delay = self.backoff.delay(self.attempt_number);
            tracing::warn!(
                attempt = self.attempt_number,
                max_attempts = self.max_attempts,
                ?delay,
                "txn trace drain reconnect attempt failed: {error}"
            );
            self.probe = sender.probe_after(delay)?;
        }
    }
}

/// Number of trace entries `response` would produce.
fn trace_count(response: &TpuSenderResponse) -> u64 {
    get_txn_info(response).map_or(0, |infos| infos.iter().count() as u64)
}

///
/// Accumulates send outcomes (lines sent, latency, failures) between periodic log lines instead
/// of logging one line per send -- a busy drain sends many small payloads per second, and a log
/// line per send drowns out everything else. [`SendMetricsSummary::maybe_report`] flushes (and
/// resets) the accumulated counters as one summary line once `REPORT_INTERVAL` has elapsed,
/// leaving genuine errors logged immediately (see the call site) since those are rare and worth
/// seeing as they happen, not batched.
///
struct SendMetricsSummary {
    lines_sent: u64,
    successful_sends: u64,
    failed_sends: u64,
    total_latency: Duration,
    last_report: Instant,
}

impl SendMetricsSummary {
    const REPORT_INTERVAL: Duration = Duration::from_secs(5);

    fn new() -> Self {
        Self {
            lines_sent: 0,
            successful_sends: 0,
            failed_sends: 0,
            total_latency: Duration::ZERO,
            last_report: Instant::now(),
        }
    }

    fn record_success(&mut self, latency: Duration, lines_sent: usize) {
        self.lines_sent += lines_sent as u64;
        self.successful_sends += 1;
        self.total_latency += latency;
    }

    const fn record_failure(&mut self) {
        self.failed_sends += 1;
    }

    /// `total_latency` divided by however many *successful* sends contributed to it (failures
    /// don't have a latency to average in), or `Duration::ZERO` if there haven't been any yet --
    /// avoids a division by zero rather than producing a nonsensical average.
    fn avg_latency(&self) -> Duration {
        self.successful_sends
            .try_into()
            .ok()
            .filter(|&n| n > 0)
            .map_or(Duration::ZERO, |n: u32| self.total_latency / n)
    }

    /// Logs and resets the accumulated counters once `REPORT_INTERVAL` has elapsed since the
    /// last report; a no-op (and does *not* reset anything) otherwise, so a burst of activity
    /// within one interval isn't split across multiple partial reports.
    fn maybe_report(&mut self) {
        if self.last_report.elapsed() < Self::REPORT_INTERVAL {
            return;
        }
        let avg_latency = self.avg_latency();
        tracing::info!(
            lines_sent = self.lines_sent,
            successful_sends = self.successful_sends,
            failed_sends = self.failed_sends,
            avg_latency_ms = avg_latency.as_secs_f64() * 1_000.0,
            "txn trace drain send summary (last {:?})",
            Self::REPORT_INTERVAL,
        );
        *self = Self::new();
    }
}

pub struct HttpTxnTraceDrain<St, SolanaClientResolverT> {
    sender: PayloadSender,
    source: St,
    solana_client_resolver: SolanaClientResolverT,
    ndjson_buffer: BytesMut,
    ndjson_len: usize,
    max_ndjson_len: usize,
    pending_ndjson_payloads: VecDeque<NdjsonPayload>,
    send_joinset: JoinSet<SendResult>,
    max_inflight_sends: usize,
    drain_id: Option<Arc<str>>,
    stop: bool,
    send_metrics: SendMetricsSummary,
    reconnect_attempts: u64,
    reconnect_backoff: ReconnectBackoff,
    reconnect: Option<Reconnect>,
}

#[derive(Debug, thiserror::Error)]
pub enum HttpTxnTraceDrainError {
    #[error(transparent)]
    ReqwestError(#[from] reqwest::Error),
    #[error(transparent)]
    SendTaskFailed(#[from] tokio::task::JoinError),
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum TxnState {
    Sent,
    Failed,
    Drop,
}

#[derive(Debug, Serialize)]
pub struct TxnTraceEntry<'a> {
    pub signature: Cow<'a, str>,
    pub send_at_slot: u64,
    pub x_request_id: Option<Uuid>,
    pub x_subscription_id: Option<Uuid>,
    pub state: TxnState,
    pub error_msg: Option<&'a str>,
    pub remote_peer_solana_client_id: Option<Cow<'a, str>>,
    pub remote_peer_identity: Option<Cow<'a, str>>,
    pub remote_peer_addr: Option<SocketAddr>,
    pub drop_reason: Option<&'a str>,
    pub drain_id: Option<Cow<'a, str>>,
    pub signer: Option<Cow<'a, str>>,
}

enum OneOrMany<T> {
    One(T),
    Many(Vec<T>),
}

struct OneOrManyIter<'a, T> {
    inner: &'a OneOrMany<T>,
    index: usize,
}

impl<'a, T> Iterator for OneOrManyIter<'a, T> {
    type Item = &'a T;

    fn next(&mut self) -> Option<Self::Item> {
        match &self.inner {
            OneOrMany::One(item) => {
                if self.index == 0 {
                    self.index += 1;
                    Some(item)
                } else {
                    None
                }
            }
            OneOrMany::Many(items) => {
                if self.index < items.len() {
                    let item = &items[self.index];
                    self.index += 1;
                    Some(item)
                } else {
                    None
                }
            }
        }
    }
}

impl<T> OneOrMany<T> {
    const fn iter(&self) -> OneOrManyIter<'_, T> {
        OneOrManyIter {
            inner: self,
            index: 0,
        }
    }

    fn map<A>(self, f: impl Fn(T) -> A) -> OneOrMany<A> {
        match self {
            OneOrMany::One(item) => OneOrMany::One(f(item)),
            OneOrMany::Many(items) => OneOrMany::Many(items.into_iter().map(f).collect()),
        }
    }
}

impl<'a, T> IntoIterator for &'a OneOrMany<T> {
    type Item = &'a T;
    type IntoIter = OneOrManyIter<'a, T>;

    fn into_iter(self) -> Self::IntoIter {
        self.iter()
    }
}

enum OneOrManyIterator<T> {
    One(Option<T>),
    Many(std::vec::IntoIter<T>),
}

impl<T> IntoIterator for OneOrMany<T> {
    type Item = T;
    type IntoIter = OneOrManyIterator<T>;

    fn into_iter(self) -> Self::IntoIter {
        match self {
            OneOrMany::One(item) => OneOrManyIterator::One(Some(item)),
            OneOrMany::Many(items) => OneOrManyIterator::Many(items.into_iter()),
        }
    }
}

impl<T> Iterator for OneOrManyIterator<T> {
    type Item = T;

    fn next(&mut self) -> Option<Self::Item> {
        match self {
            OneOrManyIterator::One(opt) => opt.take(),
            OneOrManyIterator::Many(iter) => iter.next(),
        }
    }
}

fn get_txn_info(txn_response: &TpuSenderResponse) -> Option<OneOrMany<&JetTxnInfo>> {
    match txn_response {
        TpuSenderResponse::TxSent(tx_sent) => tx_sent
            .info
            .as_ref()
            .and_then(|info| info.downcast_ref::<JetTxnInfo>())
            .map(OneOrMany::One),
        TpuSenderResponse::TxFailed(tx_failed) => tx_failed
            .info
            .as_ref()
            .and_then(|info| info.downcast_ref::<JetTxnInfo>())
            .map(OneOrMany::One),
        TpuSenderResponse::TxDrop(tx_drop) => {
            let many = tx_drop
                .dropped_tx_vec
                .iter()
                .filter_map(|(dropped_tx, _attempt)| {
                    dropped_tx
                        .info
                        .as_ref()
                        .and_then(|info| info.downcast_ref::<JetTxnInfo>())
                })
                .collect();
            Some(OneOrMany::Many(many))
        }
    }
}

fn into_txn_trace_entry<'callsite, 'resp, 'info>(
    txn_response: &'resp TpuSenderResponse,
    one_or_many: OneOrMany<&'info JetTxnInfo>,
    solana_client_resolver: &dyn SolanaClientResolver,
    drain_id: Option<&'callsite str>,
) -> OneOrMany<TxnTraceEntry<'info>>
where
    'resp: 'info,
    'callsite: 'info,
{
    match txn_response {
        TpuSenderResponse::TxSent(tx_sent) => one_or_many.map(|info| TxnTraceEntry {
            signature: Cow::Owned(info.signature.to_string()),
            send_at_slot: info.send_at_slot,
            x_request_id: info.x_request_id,
            state: TxnState::Sent,
            error_msg: None,
            remote_peer_solana_client_id: solana_client_resolver
                .get_solana_client(&tx_sent.remote_peer_identity)
                .map(Cow::Owned),
            remote_peer_identity: Some(Cow::Owned(tx_sent.remote_peer_identity.to_string())),
            remote_peer_addr: Some(tx_sent.remote_peer_addr),
            drop_reason: None,
            drain_id: drain_id.map(Cow::Borrowed),
            x_subscription_id: info.x_subscription_id,
            signer: Some(Cow::Owned(info.signer.to_string())),
        }),
        TpuSenderResponse::TxFailed(tx_failed) => one_or_many.map(|info| TxnTraceEntry {
            signature: Cow::Owned(info.signature.to_string()),
            send_at_slot: info.send_at_slot,
            x_request_id: info.x_request_id,
            state: TxnState::Failed,
            error_msg: Some(&tx_failed.failure_reason),
            remote_peer_solana_client_id: solana_client_resolver
                .get_solana_client(&tx_failed.remote_peer_identity)
                .map(Cow::Owned),
            remote_peer_identity: Some(Cow::Owned(tx_failed.remote_peer_identity.to_string())),
            remote_peer_addr: Some(tx_failed.remote_peer_addr),
            drop_reason: None,
            drain_id: drain_id.map(Cow::Borrowed),
            x_subscription_id: info.x_subscription_id,
            signer: Some(Cow::Owned(info.signer.to_string())),
        }),
        TpuSenderResponse::TxDrop(tx_drop) => {
            let many = tx_drop
                .dropped_tx_vec
                .iter()
                .zip(one_or_many)
                .map(|((_dropped_tx, _attempt), info)| TxnTraceEntry {
                    signature: Cow::Owned(info.signature.to_string()),
                    send_at_slot: info.send_at_slot,
                    x_request_id: info.x_request_id,
                    state: TxnState::Drop,
                    error_msg: None,
                    remote_peer_solana_client_id: solana_client_resolver
                        .get_solana_client(&tx_drop.remote_peer_identity)
                        .map(Cow::Owned),
                    remote_peer_identity: Some(Cow::Owned(
                        tx_drop.remote_peer_identity.to_string(),
                    )),
                    remote_peer_addr: None,
                    drop_reason: Some(tx_drop.drop_reason.as_str()),
                    drain_id: drain_id.map(Cow::Borrowed),
                    x_subscription_id: info.x_subscription_id,
                    signer: Some(Cow::Owned(info.signer.to_string())),
                })
                .collect::<Vec<_>>();
            OneOrMany::Many(many)
        }
    }
}

struct BytesMutWriter<'buf> {
    bufmut: &'buf mut BytesMut,
}

impl std::io::Write for BytesMutWriter<'_> {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.bufmut.put_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

enum PollDrain {
    Pending,
    NeedFlush,
    ///
    /// A payload was already queued from a previous round; the source was not polled this call,
    /// so no new progress was made (unlike `NeedFlush`, which means the source just produced
    /// data that filled the buffer).
    ///
    AlreadyFlushable,
    Done,
}

#[derive(Debug, Clone, Deserialize)]
pub struct HttpTxnTraceDrainConfig {
    ///
    /// The URL of the HTTP endpoint to which transaction trace data will be sent. This should be a an HTTP endpoint that accepts POST request with NDJSON body payload.
    pub url: Url,
    pub credentials: Option<Credentials>,
    ///
    /// Identifier of the current Jet instance to use for events. This is used to identify the source of the events in the downstream system.
    #[serde(default)]
    pub drain_id: Option<String>,
    ///
    /// The maximum number of NDJSON lines to buffer before sending a request.
    /// Once this limit is reached, the buffered data will be sent to the configured HTTP endpoint.
    ///
    /// # Note
    ///
    /// This is a soft limit. If the buffer is not full but the source stream is pending, the buffered data will be sent to avoid excessive latency.
    #[serde(default = "default_max_ndjson_len")]
    pub max_ndjson_len: usize,
    ///
    /// The maximum number of concurrent POST requests that can be in-flight at any given time. default to 10
    #[serde(default = "default_max_inflight_sends")]
    pub max_inflight_sends: usize,
    ///
    /// How many times to try reconnecting after a transport error (no HTTP response). The
    /// payload that failed is dropped, never resent. Each attempt POSTs an empty body after
    /// waiting 100ms, 1s, then 10s for every later attempt. Traces that arrive while reconnecting
    /// are dropped and counted in the log. After the last failed attempt the drain stops with
    /// the error. 0 stops the drain on the first transport error. Default: 3.
    #[serde(default = "default_reconnect_attempts")]
    pub reconnect_attempts: u64,
}

pub const DEFAULT_MAX_NDJSON_LEN: usize = 1000;
pub const DEFAULT_MAX_INFLIGHT_SENDS: usize = 10;
pub const DEFAULT_RECONNECT_ATTEMPTS: u64 = 3;

const fn default_reconnect_attempts() -> u64 {
    DEFAULT_RECONNECT_ATTEMPTS
}

const fn default_max_ndjson_len() -> usize {
    DEFAULT_MAX_NDJSON_LEN
}

const fn default_max_inflight_sends() -> usize {
    DEFAULT_MAX_INFLIGHT_SENDS
}

impl Default for HttpTxnTraceDrainConfig {
    fn default() -> Self {
        Self {
            url: Url::parse("http://127.0.0.1:8123").unwrap(),
            drain_id: None,
            credentials: None,
            max_ndjson_len: DEFAULT_MAX_NDJSON_LEN,
            max_inflight_sends: DEFAULT_MAX_INFLIGHT_SENDS,
            reconnect_attempts: DEFAULT_RECONNECT_ATTEMPTS,
        }
    }
}

impl<St, SolanaClientResolverT> HttpTxnTraceDrain<St, SolanaClientResolverT>
where
    SolanaClientResolverT: SolanaClientResolver,
{
    pub fn with_config(
        source: St,
        solana_client_resolver: SolanaClientResolverT,
        config: HttpTxnTraceDrainConfig,
    ) -> Self {
        Self {
            sender: PayloadSender {
                url: config.url,
                credentials: config.credentials,
                client: reqwest::Client::new(),
            },
            source,
            solana_client_resolver,
            ndjson_buffer: BytesMut::new(),
            ndjson_len: 0,
            max_ndjson_len: config.max_ndjson_len,
            pending_ndjson_payloads: VecDeque::new(),
            send_joinset: JoinSet::new(),
            max_inflight_sends: config.max_inflight_sends,
            drain_id: config.drain_id.map(|id| Arc::from(id.into_boxed_str())),
            stop: false,
            send_metrics: SendMetricsSummary::new(),
            reconnect_attempts: config.reconnect_attempts,
            reconnect_backoff: ReconnectBackoff::DEFAULT,
            reconnect: None,
        }
    }

    fn buffer_txn_response(&mut self, txn_response: TpuSenderResponse) {
        let Some(infos) = get_txn_info(&txn_response) else {
            return;
        };
        let drain_id = self.drain_id.clone();
        let txn_trace_entries = into_txn_trace_entry(
            &txn_response,
            infos,
            &self.solana_client_resolver,
            drain_id.as_deref(),
        );

        for entry in txn_trace_entries {
            // Serialize the entry to JSON
            let mut writer = BytesMutWriter {
                bufmut: &mut self.ndjson_buffer,
            };
            match serde_json::to_writer(&mut writer, &entry) {
                Ok(_) => {
                    // Write a newline to separate JSON objects
                    self.ndjson_buffer.put_u8(b'\n');
                    self.ndjson_len += 1;
                    if self.ndjson_len >= self.max_ndjson_len {
                        self.queue_for_sending_if_any();
                    }
                }
                Err(e) => {
                    tracing::error!("Failed to serialize TxnTraceEntry: {}", e);
                }
            }
        }
    }

    fn queue_for_sending_if_any(&mut self) {
        if self.ndjson_len > 0 {
            let payload = self.ndjson_buffer.split().freeze();
            self.pending_ndjson_payloads.push_back(NdjsonPayload {
                data: payload,
                len: self.ndjson_len,
            });
            self.ndjson_len = 0;
        }
    }

    ///
    /// Spawns a task to send the next payload in the queue, if any, and if the number of inflight sends is below the maximum.
    /// Spawns nothing while reconnecting: the endpoint is unreachable.
    ///
    fn spawn_send_payload(&mut self) -> Result<(), HttpTxnTraceDrainError> {
        if self.reconnect.is_some() || self.send_joinset.len() >= self.max_inflight_sends {
            return Ok(());
        }

        if let Some(payload) = self.pending_ndjson_payloads.pop_front() {
            self.send_joinset.spawn(self.sender.send(payload)?);
        }
        Ok(())
    }

    /// Records a finished send. A failed payload is dropped. The first transport error starts a
    /// [`Reconnect`]; a payload failed by a transport error during it counts as dropped traces.
    ///
    /// # Errors
    ///
    /// Same as [`Reconnect::start`].
    fn on_send_finished(&mut self, outcome: SendResult) -> Result<(), HttpTxnTraceDrainError> {
        let FailedSend { error, lines } = match outcome {
            Ok(sent) => {
                // Accumulated into the periodic summary (see `SendMetricsSummary`) rather than
                // logged here, one line per send.
                self.send_metrics.record_success(sent.latency, sent.lines);
                return Ok(());
            }
            Err(failed) => failed,
        };
        self.send_metrics.record_failure();
        if let Some(status) = error.status() {
            tracing::error!("Failed to send txn trace payload: HTTP status {}", status);
        } else if let Some(reconnect) = &mut self.reconnect {
            reconnect.dropped_traces += lines as u64;
        } else {
            self.reconnect = Some(Reconnect::start(
                error,
                lines,
                self.reconnect_attempts,
                self.reconnect_backoff,
                &self.sender,
            )?);
        }
        Ok(())
    }
}

impl<St, SolanaClientResolverT> HttpTxnTraceDrain<St, SolanaClientResolverT>
where
    St: Stream<Item = TpuSenderResponse> + Unpin,
    SolanaClientResolverT: SolanaClientResolver,
{
    fn poll_drain_source(&mut self, cx: &mut std::task::Context<'_>) -> PollDrain {
        // While reconnecting, keep reading the source so it doesn't pile up, even with a backlog.
        if self.reconnect.is_none() && !self.pending_ndjson_payloads.is_empty() {
            return PollDrain::AlreadyFlushable;
        }
        // Once the source has signaled completion, never poll it again: many `Stream`
        // implementations (e.g. `futures::stream::unfold`) panic if polled after returning
        // `None`, and there is nothing more to read regardless.
        if self.stop {
            return PollDrain::Done;
        }
        loop {
            match self.source.poll_next_unpin(cx) {
                std::task::Poll::Ready(Some(item)) => {
                    if let Some(reconnect) = &mut self.reconnect {
                        reconnect.dropped_traces += trace_count(&item);
                        continue;
                    }
                    self.buffer_txn_response(item);
                    if !self.pending_ndjson_payloads.is_empty() {
                        return PollDrain::NeedFlush;
                    }
                }
                std::task::Poll::Ready(None) => {
                    self.stop = true;
                    return PollDrain::Done;
                }
                std::task::Poll::Pending => return PollDrain::Pending,
            }
        }
    }
}

impl<St, SolanaClientResolverT> Future for HttpTxnTraceDrain<St, SolanaClientResolverT>
where
    St: Stream<Item = TpuSenderResponse> + Unpin,
    SolanaClientResolverT: SolanaClientResolver + Unpin,
{
    type Output = Result<(), HttpTxnTraceDrainError>;

    fn poll(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Self::Output> {
        let this = self.get_mut();
        loop {
            this.send_metrics.maybe_report();
            prom::set_inflight_requests(this.send_joinset.len());
            let mut is_drainable = false;
            match this.poll_drain_source(cx) {
                PollDrain::NeedFlush => {
                    // The source was just polled and produced data that filled the buffer:
                    // genuine new progress, so no waker was registered for it and it's worth
                    // looping to see if more is synchronously available.
                    is_drainable = true;
                }
                PollDrain::AlreadyFlushable => {
                    // A payload was already queued from a previous round and the source was not
                    // touched this call -- no new progress here. Whether to keep looping is
                    // entirely up to the JoinSet outcome below.
                }
                PollDrain::Done => {
                    this.queue_for_sending_if_any();
                    // Mark the drain as stopped, but continue to flush any remaining payloads.
                }
                PollDrain::Pending => {
                    // When pending is returned, the waker has been registered.
                    // Note: we don't actually wait to build the biggest payload possible,
                    // we just flush when the buffer is full or when the source is pending.
                    // This make data available to the consumer faster.
                    this.queue_for_sending_if_any();
                }
            }

            if let Some(reconnect) = this.reconnect.as_mut() {
                match reconnect.poll_reconnect(&this.sender, cx) {
                    std::task::Poll::Ready(Ok(reconnected)) => {
                        this.reconnect = None;
                        tracing::warn!(
                            attempts = reconnected.attempts,
                            dropped_traces = reconnected.dropped_traces,
                            probe_status = %reconnected.status,
                            "txn trace drain reconnected, dropped {} traces while reconnecting",
                            reconnected.dropped_traces
                        );
                        // The backlog can be sent again.
                        is_drainable = true;
                    }
                    std::task::Poll::Ready(Err(e)) => return std::task::Poll::Ready(Err(e)),
                    // The probe registered a waker.
                    std::task::Poll::Pending => {}
                }
            }

            this.spawn_send_payload()?;

            match this.send_joinset.poll_join_next(cx) {
                std::task::Poll::Ready(Some(Ok(outcome))) => {
                    // No waker registered.
                    this.on_send_finished(outcome)?;
                }
                std::task::Poll::Ready(Some(Err(e))) => {
                    return std::task::Poll::Ready(Err(HttpTxnTraceDrainError::SendTaskFailed(e)));
                }
                std::task::Poll::Ready(None) => {
                    // The JoinSet is empty, so `poll_join_next` did NOT register a waker
                    // (there is nothing in flight to wait on).
                    if this.stop
                        && this.pending_ndjson_payloads.is_empty()
                        && this.reconnect.is_none()
                    {
                        return std::task::Poll::Ready(Ok(()));
                    }
                    if !is_drainable {
                        // Nothing in flight and nothing new happened this round: we're
                        // purely waiting on the source, whose waker was already registered
                        // by `poll_drain_source` (we only get here via its `Done` or
                        // `Pending` case), or on the reconnect probe, which registered its own.
                        return std::task::Poll::Pending;
                    }
                }
                std::task::Poll::Pending => {
                    // The JoinSet is non-empty and registered a waker for the next task
                    // completion.
                    if !is_drainable {
                        return std::task::Poll::Pending;
                    }
                }
            }
        }
    }
}

pub mod prom {
    use prometheus::{IntCounter, IntGauge};

    lazy_static::lazy_static! {
        static ref INFLIGHT_REQUESTS: IntGauge = IntGauge::new(
            "yellowstone_jet_http_txn_trace_drain_inflight_requests",
            "Total number of inflight requests for the HTTP txn trace drain"
        ).unwrap();

        static ref TOTAL_REQUESTS: IntCounter = IntCounter::new(
            "yellowstone_jet_http_txn_trace_drain_total_requests",
            "Total number of requests sent by the HTTP txn trace drain"
        ).unwrap();
    }

    pub(crate) fn set_inflight_requests(len: usize) {
        INFLIGHT_REQUESTS.set(len as i64);
    }

    pub(crate) fn inc_total_requests() {
        TOTAL_REQUESTS.inc();
    }

    pub fn register_metrics(reg: &prometheus::Registry) {
        reg.register(Box::new(INFLIGHT_REQUESTS.clone())).unwrap();
        reg.register(Box::new(TOTAL_REQUESTS.clone())).unwrap();
    }
}

#[cfg(test)]
mod tests {
    use {
        super::*,
        futures::stream,
        solana_keypair::Signature,
        solana_pubkey::Pubkey,
        std::{
            collections::HashMap,
            task::{Context, Waker},
        },
        yellowstone_jet_tpu_client::core::{
            TpuSenderTxn, TpuSenderTxnInfo, TxDrop, TxDropReason, TxFailed, TxSent,
        },
    };

    #[derive(Default)]
    struct MockSolanaClientResolver {
        peer_to_client: HashMap<Pubkey, String>,
    }

    impl SolanaClientResolver for MockSolanaClientResolver {
        fn get_solana_client(&self, peer_pubkey: &Pubkey) -> Option<String> {
            self.peer_to_client.get(peer_pubkey).cloned()
        }
    }

    fn addr() -> SocketAddr {
        "127.0.0.1:8001".parse().unwrap()
    }

    fn info(
        signature: Signature,
        x_request_id: Option<Uuid>,
        x_subscription_id: Option<Uuid>,
        signer: Pubkey,
    ) -> TpuSenderTxnInfo {
        TpuSenderTxnInfo::new(JetTxnInfo {
            signature,
            send_at_slot: 1,
            x_request_id,
            x_subscription_id,
            signer,
        })
    }

    fn tx_sent(with_info: bool) -> (TpuSenderResponse, Signature) {
        let sig = Signature::new_unique();
        let signer = Pubkey::new_unique();
        let response = TpuSenderResponse::TxSent(TxSent {
            remote_peer_identity: Pubkey::new_unique(),
            remote_peer_addr: addr(),
            info: with_info.then(|| info(sig, Some(Uuid::new_v4()), Some(Uuid::new_v4()), signer)),
        });
        (response, sig)
    }

    fn tx_failed(with_info: bool) -> (TpuSenderResponse, Signature) {
        let sig = Signature::new_unique();
        let signer = Pubkey::new_unique();
        let response = TpuSenderResponse::TxFailed(TxFailed {
            remote_peer_identity: Pubkey::new_unique(),
            remote_peer_addr: addr(),
            failure_reason: "connection reset".to_string(),
            info: with_info.then(|| info(sig, None, None, signer)),
        });
        (response, sig)
    }

    /// Builds a `TxDrop` response whose `dropped_tx_vec` carries one entry per element of
    /// `infos`: `Some(sig)` attaches trace info to that entry, `None` leaves it untraceable.
    fn tx_drop(infos: Vec<Option<Signature>>) -> TpuSenderResponse {
        let signer = Pubkey::new_unique();
        let dropped_tx_vec = infos
            .into_iter()
            .map(|maybe_sig| {
                let txn_info = maybe_sig.map(|sig| info(sig, None, None, signer));
                (
                    TpuSenderTxn::from_bytes(
                        Pubkey::new_unique(),
                        Bytes::from_static(b"wire"),
                        txn_info,
                    ),
                    0usize,
                )
            })
            .collect();
        TpuSenderResponse::TxDrop(TxDrop {
            remote_peer_identity: Pubkey::new_unique(),
            drop_reason: TxDropReason::RateLimited,
            dropped_tx_vec,
        })
    }

    fn collect_signatures(one_or_many: &OneOrMany<&JetTxnInfo>) -> Vec<Signature> {
        one_or_many.iter().map(|info| info.signature).collect()
    }

    #[test]
    fn get_txn_info_extracts_info_from_tx_sent() {
        let (response, sig) = tx_sent(true);
        let extracted = get_txn_info(&response).expect("info should be present");
        assert_eq!(collect_signatures(&extracted), vec![sig]);
    }

    #[test]
    fn get_txn_info_returns_none_when_tx_sent_has_no_info() {
        let (response, _sig) = tx_sent(false);
        assert!(get_txn_info(&response).is_none());
    }

    #[test]
    fn get_txn_info_extracts_info_from_tx_failed() {
        let (response, sig) = tx_failed(true);
        let extracted = get_txn_info(&response).expect("info should be present");
        assert_eq!(collect_signatures(&extracted), vec![sig]);
    }

    #[test]
    fn get_txn_info_filters_dropped_entries_without_info() {
        let sig = Signature::new_unique();
        let response = tx_drop(vec![Some(sig), None]);
        let extracted = get_txn_info(&response).expect("TxDrop always returns Some(..)");
        assert_eq!(collect_signatures(&extracted), vec![sig]);
    }

    #[test]
    fn get_txn_info_returns_empty_many_when_all_dropped_entries_lack_info() {
        let response = tx_drop(vec![None, None]);
        let extracted = get_txn_info(&response).expect("TxDrop always returns Some(..)");
        assert!(collect_signatures(&extracted).is_empty());
    }

    #[test]
    fn into_txn_trace_entry_maps_tx_sent() {
        let (response, sig) = tx_sent(true);
        let infos = get_txn_info(&response).unwrap();
        let resolver = MockSolanaClientResolver::default();
        let result = into_txn_trace_entry(&response, infos, &resolver, None);
        let entries: Vec<_> = result.iter().collect();

        assert_eq!(entries.len(), 1);
        let entry = entries[0];
        assert_eq!(entry.signature, sig.to_string());
        assert!(matches!(entry.state, TxnState::Sent));
        assert!(entry.error_msg.is_none());
        assert!(entry.remote_peer_identity.is_some());
        assert!(entry.remote_peer_addr.is_some());
        assert!(entry.drop_reason.is_none());
    }

    #[test]
    fn into_txn_trace_entry_maps_tx_failed() {
        let (response, sig) = tx_failed(true);
        let infos = get_txn_info(&response).unwrap();
        let resolver = MockSolanaClientResolver::default();
        let result = into_txn_trace_entry(&response, infos, &resolver, None);
        let entries: Vec<_> = result.iter().collect();

        assert_eq!(entries.len(), 1);
        let entry = entries[0];
        assert_eq!(entry.signature, sig.to_string());
        assert!(matches!(entry.state, TxnState::Failed));
        assert_eq!(entry.error_msg, Some("connection reset"));
        assert!(entry.remote_peer_addr.is_some());
    }

    // Note: `into_txn_trace_entry`'s `TxDrop` branch currently ends in `todo!()`, so it isn't
    // exercised here -- doing so would panic the test. Add coverage once that branch is implemented.

    fn test_drain<St>(
        source: St,
        max_ndjson_buffer_size: usize,
    ) -> HttpTxnTraceDrain<St, MockSolanaClientResolver> {
        HttpTxnTraceDrain {
            sender: PayloadSender {
                url: Url::parse("http://127.0.0.1:1").unwrap(),
                credentials: None,
                client: reqwest::Client::new(),
            },
            source,
            solana_client_resolver: MockSolanaClientResolver::default(),
            ndjson_buffer: BytesMut::new(),
            ndjson_len: 0,
            max_ndjson_len: max_ndjson_buffer_size,
            pending_ndjson_payloads: VecDeque::new(),
            send_joinset: JoinSet::new(),
            max_inflight_sends: 1,
            drain_id: None,
            stop: false,
            send_metrics: SendMetricsSummary::new(),
            reconnect_attempts: DEFAULT_RECONNECT_ATTEMPTS,
            reconnect_backoff: TEST_BACKOFF,
            reconnect: None,
        }
    }

    const TEST_BACKOFF: ReconnectBackoff = ReconnectBackoff {
        initial: Duration::from_millis(1),
        max: Duration::from_millis(10),
    };

    #[tokio::test]
    async fn buffer_txn_response_appends_one_ndjson_line() {
        let mut drain = test_drain(stream::empty::<TpuSenderResponse>(), 100);
        let (response, sig) = tx_sent(true);

        drain.buffer_txn_response(response);

        assert_eq!(drain.ndjson_len, 1);
        assert!(drain.pending_ndjson_payloads.is_empty());
        let line = String::from_utf8(drain.ndjson_buffer.to_vec()).unwrap();
        let parsed: serde_json::Value = serde_json::from_str(line.trim_end()).unwrap();
        assert_eq!(
            parsed["signature"],
            serde_json::Value::String(sig.to_string())
        );
        assert_eq!(parsed["state"], "sent");
    }

    #[tokio::test]
    async fn buffer_txn_response_skips_response_without_info() {
        let mut drain = test_drain(stream::empty::<TpuSenderResponse>(), 100);
        let (response, _sig) = tx_sent(false);

        drain.buffer_txn_response(response);

        assert_eq!(drain.ndjson_len, 0);
        assert!(drain.ndjson_buffer.is_empty());
    }

    #[tokio::test]
    async fn buffer_txn_response_flushes_once_buffer_reaches_max_size() {
        let mut drain = test_drain(stream::empty::<TpuSenderResponse>(), 1);
        let (response, _sig) = tx_sent(true);

        drain.buffer_txn_response(response);

        assert_eq!(
            drain.ndjson_len, 0,
            "buffer should have been queued and reset"
        );
        assert_eq!(drain.pending_ndjson_payloads.len(), 1);
        assert_eq!(drain.pending_ndjson_payloads[0].len, 1);
    }

    #[tokio::test]
    async fn queue_for_sending_if_any_moves_buffered_lines_into_a_payload() {
        let mut drain = test_drain(stream::empty::<TpuSenderResponse>(), 100);
        drain.ndjson_buffer.extend_from_slice(b"{}\n");
        drain.ndjson_len = 1;

        drain.queue_for_sending_if_any();

        assert_eq!(drain.ndjson_len, 0);
        assert!(drain.ndjson_buffer.is_empty());
        assert_eq!(drain.pending_ndjson_payloads.len(), 1);
        assert_eq!(drain.pending_ndjson_payloads[0].len, 1);
    }

    #[tokio::test]
    async fn queue_for_sending_if_any_is_noop_on_empty_buffer() {
        let mut drain = test_drain(stream::empty::<TpuSenderResponse>(), 100);

        drain.queue_for_sending_if_any();

        assert!(drain.pending_ndjson_payloads.is_empty());
    }

    fn poll_cx() -> Context<'static> {
        Context::from_waker(Waker::noop())
    }

    #[tokio::test]
    async fn poll_drain_source_reports_already_flushable_without_polling_when_already_pending() {
        struct PanicsIfPolled;
        impl Stream for PanicsIfPolled {
            type Item = TpuSenderResponse;
            fn poll_next(
                self: std::pin::Pin<&mut Self>,
                _cx: &mut Context<'_>,
            ) -> std::task::Poll<Option<Self::Item>> {
                panic!("source should not be polled while a payload is already pending");
            }
        }

        let mut drain = test_drain(PanicsIfPolled, 100);
        drain.pending_ndjson_payloads.push_back(NdjsonPayload {
            data: Bytes::from_static(b"{}\n"),
            len: 1,
        });

        let mut cx = poll_cx();
        assert!(matches!(
            drain.poll_drain_source(&mut cx),
            PollDrain::AlreadyFlushable
        ));
    }

    #[tokio::test]
    async fn poll_drain_source_drains_the_stream_and_reports_done() {
        // No info attached, so `buffer_txn_response` never queues a payload and the loop must
        // run the stream to exhaustion instead of bailing out early to flush.
        let (response, _sig) = tx_sent(false);
        let mut drain = test_drain(stream::iter(vec![response]), 100);

        let mut cx = poll_cx();
        assert!(matches!(drain.poll_drain_source(&mut cx), PollDrain::Done));
        assert!(drain.stop);
    }

    #[tokio::test]
    async fn poll_drain_source_stops_early_once_a_response_fills_the_buffer() {
        let (first, _) = tx_sent(true);
        let (second, _) = tx_sent(true);
        let mut drain = test_drain(stream::iter(vec![first, second]), 1);

        let mut cx = poll_cx();
        assert!(matches!(
            drain.poll_drain_source(&mut cx),
            PollDrain::NeedFlush
        ));
        // Only the first item should have been consumed before bailing out to flush.
        assert_eq!(drain.pending_ndjson_payloads.len(), 1);
    }

    /// Runs `poll()` on a separate thread and waits (with a bound) for it to return, instead of
    /// `.await`-ing it directly: if `poll()` regresses into a busy-loop, it never yields, so an
    /// `.await` on the same thread would hang the test runner forever. A background thread lets
    /// the timeout actually fire.
    fn assert_poll_returns_pending_within(
        build: impl FnOnce() -> HttpTxnTraceDrain<
            futures::stream::Pending<TpuSenderResponse>,
            MockSolanaClientResolver,
        > + Send
        + 'static,
    ) {
        let handle = tokio::runtime::Handle::current();
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let _guard = handle.enter();
            let mut drain = build();
            let mut cx = poll_cx();
            let result = std::pin::Pin::new(&mut drain).poll(&mut cx);
            let _ = tx.send(matches!(result, std::task::Poll::Pending));
        });

        match rx.recv_timeout(std::time::Duration::from_secs(2)) {
            Ok(returned_pending) => assert!(
                returned_pending,
                "poll() should have returned Poll::Pending"
            ),
            Err(_) => panic!(
                "poll() did not return within 2s -- it is spinning in a tight loop instead of \
                 yielding, without having registered a waker"
            ),
        }
    }

    #[tokio::test]
    async fn poll_returns_pending_instead_of_spinning_when_idle() {
        // Nothing queued, nothing in flight, source not ready: the JoinSet is empty so polling
        // it registers no waker -- `poll()` must still return `Pending` rather than looping.
        assert_poll_returns_pending_within(|| {
            test_drain(stream::pending::<TpuSenderResponse>(), 100)
        });
    }

    #[tokio::test]
    async fn poll_returns_pending_instead_of_spinning_while_a_send_is_in_flight() {
        assert_poll_returns_pending_within(|| {
            let mut drain = test_drain(stream::pending::<TpuSenderResponse>(), 100);
            // A send is in flight but hasn't completed, and nothing else is queued: the JoinSet
            // poll genuinely registers a waker here, but `poll()` must still return `Pending`
            // instead of looping forever waiting for it to fire.
            drain
                .send_joinset
                .spawn(std::future::pending::<SendResult>());
            drain
        });
    }

    #[tokio::test]
    async fn poll_returns_pending_instead_of_spinning_with_backlog_and_a_send_in_flight() {
        assert_poll_returns_pending_within(|| {
            let mut drain = test_drain(stream::pending::<TpuSenderResponse>(), 100);
            // A payload is already queued (e.g. capacity was exhausted) *and* a send is in
            // flight: `poll_drain_source`'s fast path returns `AlreadyFlushable` (no new
            // progress), which must not be mistaken for a reason to keep looping.
            drain.pending_ndjson_payloads.push_back(NdjsonPayload {
                data: Bytes::from_static(b"{}\n"),
                len: 1,
            });
            drain
                .send_joinset
                .spawn(std::future::pending::<SendResult>());
            drain
        });
    }

    /// How [`serve`] answers one connection.
    enum Reply {
        /// Close the connection after reading the request: a transport error for the client.
        Hangup,
        Status(u16),
    }

    /// Answers one connection per entry of `replies`, in order, and returns each request body.
    async fn serve(listener: &tokio::net::TcpListener, replies: &[Reply]) -> Vec<Vec<u8>> {
        use tokio::io::AsyncWriteExt as _;

        let mut bodies = Vec::new();
        for reply in replies {
            let (mut socket, _) = listener.accept().await.unwrap();
            bodies.push(read_http_request_body(&mut socket).await);
            if let Reply::Status(code) = reply {
                let response =
                    format!("HTTP/1.1 {code} X\r\ncontent-length: 0\r\nconnection: close\r\n\r\n");
                socket.write_all(response.as_bytes()).await.unwrap();
                let _ = socket.shutdown().await;
            }
        }
        bodies
    }

    fn body_signatures(bodies: &[Vec<u8>]) -> Vec<String> {
        bodies
            .iter()
            .map(|body| {
                serde_json::from_slice::<serde_json::Value>(body).unwrap()["signature"]
                    .as_str()
                    .unwrap()
                    .to_owned()
            })
            .collect()
    }

    /// Runs `drain` against [`serve`] with `replies` and returns the drain result and bodies.
    async fn run_against<St>(
        mut drain: HttpTxnTraceDrain<St, MockSolanaClientResolver>,
        replies: &[Reply],
    ) -> (
        HttpTxnTraceDrain<St, MockSolanaClientResolver>,
        Result<(), HttpTxnTraceDrainError>,
        Vec<Vec<u8>>,
    )
    where
        St: Stream<Item = TpuSenderResponse> + Unpin,
    {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        drain.sender.url =
            Url::parse(&format!("http://{}", listener.local_addr().unwrap())).unwrap();
        let (result, bodies) = tokio::time::timeout(Duration::from_secs(5), async {
            tokio::join!(&mut drain, serve(&listener, replies))
        })
        .await
        .expect("drain or server hung");
        // Nothing more may reach the server once the drain is done.
        assert!(
            tokio::time::timeout(Duration::from_millis(50), listener.accept())
                .await
                .is_err(),
            "unexpected request after the drain finished"
        );
        (drain, result, bodies)
    }

    /// A transport error (no HTTP status), taken from a connection to a closed port.
    async fn transport_error() -> reqwest::Error {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        drop(listener);
        let error = reqwest::get(format!("http://{addr}")).await.unwrap_err();
        assert!(error.status().is_none());
        error
    }

    fn payload(line: &'static [u8]) -> NdjsonPayload {
        NdjsonPayload {
            data: Bytes::from_static(line),
            len: 1,
        }
    }

    /// A reconnection whose probe never finishes.
    fn stalled_reconnect() -> Reconnect {
        Reconnect {
            probe: Box::pin(std::future::pending()),
            attempt_number: 1,
            max_attempts: DEFAULT_RECONNECT_ATTEMPTS,
            backoff: TEST_BACKOFF,
            dropped_traces: 0,
        }
    }

    /// Splits `bodies` into the payload signatures and the number of empty bodies (probes).
    fn payloads_and_probes(bodies: &[Vec<u8>]) -> (Vec<String>, usize) {
        let (probes, payloads): (Vec<_>, Vec<_>) =
            bodies.iter().cloned().partition(|body| body.is_empty());
        (body_signatures(&payloads), probes.len())
    }

    #[tokio::test]
    async fn drain_reconnects_without_resending_the_failed_payload() {
        let (first, first_signature) = tx_sent(true);
        let (second, second_signature) = tx_sent(true);
        let drain = test_drain(stream::iter([first, second]), 1);

        let (drain, result, bodies) = run_against(
            drain,
            &[Reply::Hangup, Reply::Status(200), Reply::Status(200)],
        )
        .await;

        result.unwrap();
        // The failed payload, an empty probe, then the payload queued before the error.
        assert!(!bodies[0].is_empty());
        assert!(bodies[1].is_empty());
        assert_eq!(
            payloads_and_probes(&bodies),
            (
                vec![first_signature.to_string(), second_signature.to_string()],
                1
            )
        );
        assert!(drain.reconnect.is_none());
        assert_eq!(drain.send_metrics.failed_sends, 1);
        assert_eq!(drain.send_metrics.successful_sends, 1);
    }

    #[tokio::test]
    async fn drain_reconnects_when_the_last_probe_gets_an_answer() {
        let (first, first_signature) = tx_sent(true);
        let mut drain = test_drain(stream::iter([first]), 1);
        drain.reconnect_attempts = 2;

        let (drain, result, bodies) =
            run_against(drain, &[Reply::Hangup, Reply::Hangup, Reply::Status(200)]).await;

        result.unwrap();
        assert_eq!(
            payloads_and_probes(&bodies),
            (vec![first_signature.to_string()], 2)
        );
        assert!(drain.reconnect.is_none());
        assert_eq!(drain.send_metrics.failed_sends, 1);
        assert_eq!(drain.send_metrics.successful_sends, 0);
    }

    #[tokio::test]
    async fn an_http_status_answer_to_the_probe_ends_the_reconnection() {
        // A 500 still proves the endpoint is reachable: the drain goes back to normal sending.
        let (first, first_signature) = tx_sent(true);
        let (second, second_signature) = tx_sent(true);
        let drain = test_drain(stream::iter([first, second]), 1);

        let (drain, result, bodies) = run_against(
            drain,
            &[Reply::Hangup, Reply::Status(500), Reply::Status(200)],
        )
        .await;

        result.unwrap();
        assert_eq!(
            payloads_and_probes(&bodies),
            (
                vec![first_signature.to_string(), second_signature.to_string()],
                1
            )
        );
        // The probe is not a payload send: only the first payload counts as failed.
        assert_eq!(drain.send_metrics.failed_sends, 1);
        assert_eq!(drain.send_metrics.successful_sends, 1);
    }

    #[tokio::test]
    async fn drain_fails_once_every_probe_failed() {
        let (first, first_signature) = tx_sent(true);
        let mut drain = test_drain(stream::iter([first]), 1);
        drain.reconnect_attempts = 2;

        // The first send, then exactly `reconnect_attempts` probes.
        let (_drain, result, bodies) =
            run_against(drain, &[Reply::Hangup, Reply::Hangup, Reply::Hangup]).await;

        assert!(matches!(
            result,
            Err(HttpTxnTraceDrainError::ReqwestError(e)) if e.status().is_none()
        ));
        assert_eq!(
            payloads_and_probes(&bodies),
            (vec![first_signature.to_string()], 2)
        );
    }

    #[tokio::test]
    async fn zero_reconnect_attempts_fails_on_the_first_transport_error() {
        let (first, _) = tx_sent(true);
        let mut drain = test_drain(stream::iter([first]), 1);
        drain.reconnect_attempts = 0;

        let (_drain, result, bodies) = run_against(drain, &[Reply::Hangup]).await;

        assert!(matches!(
            result,
            Err(HttpTxnTraceDrainError::ReqwestError(_))
        ));
        assert_eq!(bodies.len(), 1);
    }

    #[tokio::test]
    async fn an_http_status_error_does_not_start_a_reconnection() {
        let (first, _) = tx_sent(true);
        let (second, second_signature) = tx_sent(true);
        let drain = test_drain(stream::iter([first, second]), 1);

        let (drain, result, bodies) =
            run_against(drain, &[Reply::Status(503), Reply::Status(200)]).await;

        result.unwrap();
        // The refused payload is not resent, and no probe goes out.
        assert_eq!(body_signatures(&bodies)[1], second_signature.to_string());
        assert_eq!(drain.send_metrics.failed_sends, 1);
        assert_eq!(drain.send_metrics.successful_sends, 1);
    }

    #[tokio::test]
    async fn poll_drain_source_drops_and_counts_traces_while_reconnecting() {
        let (sent, _) = tx_sent(true);
        let (untraced, _) = tx_sent(false);
        let dropped = tx_drop(vec![
            Some(Signature::new_unique()),
            None,
            Some(Signature::new_unique()),
        ]);
        let mut drain = test_drain(stream::iter([sent, untraced, dropped]), 1);
        drain.reconnect = Some(stalled_reconnect());
        // A backlog must not stop the drain from reading the source while reconnecting.
        drain.pending_ndjson_payloads.push_back(payload(b"{}\n"));

        let mut cx = poll_cx();
        assert!(matches!(drain.poll_drain_source(&mut cx), PollDrain::Done));

        assert_eq!(drain.reconnect.as_ref().unwrap().dropped_traces, 3);
        assert_eq!(drain.ndjson_len, 0);
        assert!(drain.ndjson_buffer.is_empty());
        assert_eq!(drain.pending_ndjson_payloads.len(), 1);
    }

    #[tokio::test]
    async fn spawn_send_payload_sends_nothing_while_reconnecting() {
        let mut drain = test_drain(stream::empty::<TpuSenderResponse>(), 1);
        drain.reconnect = Some(stalled_reconnect());
        drain.pending_ndjson_payloads.push_back(payload(b"{}\n"));

        drain.spawn_send_payload().unwrap();

        assert!(drain.send_joinset.is_empty());
        assert_eq!(drain.pending_ndjson_payloads.len(), 1);
    }

    #[tokio::test]
    async fn a_transport_error_starts_a_reconnection_that_counts_the_dropped_payload() {
        let mut drain = test_drain(stream::empty::<TpuSenderResponse>(), 1);
        drain
            .pending_ndjson_payloads
            .push_back(payload(b"queued\n"));

        drain
            .on_send_finished(Err(FailedSend {
                error: transport_error().await,
                lines: 2,
            }))
            .unwrap();

        let reconnect = drain.reconnect.as_ref().unwrap();
        assert_eq!(reconnect.attempt_number, 1);
        assert_eq!(reconnect.dropped_traces, 2);
        // The failed payload is not queued again; the backlog is untouched.
        assert_eq!(drain.pending_ndjson_payloads.len(), 1);
        assert_eq!(drain.send_metrics.failed_sends, 1);
    }

    #[tokio::test]
    async fn a_transport_error_while_reconnecting_drops_and_counts_the_payload() {
        let mut drain = test_drain(stream::empty::<TpuSenderResponse>(), 1);
        drain.reconnect = Some(stalled_reconnect());
        drain
            .pending_ndjson_payloads
            .push_back(payload(b"queued\n"));

        drain
            .on_send_finished(Err(FailedSend {
                error: transport_error().await,
                lines: 4,
            }))
            .unwrap();

        let reconnect = drain.reconnect.as_ref().unwrap();
        // Still the first reconnection, not a new one.
        assert_eq!(reconnect.attempt_number, 1);
        assert_eq!(reconnect.dropped_traces, 4);
        assert_eq!(drain.pending_ndjson_payloads.len(), 1);
        assert_eq!(drain.send_metrics.failed_sends, 1);
    }

    #[tokio::test]
    async fn poll_reconnect_reports_attempts_dropped_traces_and_status() {
        let sender = test_drain(stream::empty::<TpuSenderResponse>(), 1).sender;
        let mut reconnect = Reconnect {
            probe: Box::pin(std::future::ready(Ok(reqwest::StatusCode::NOT_FOUND))),
            attempt_number: 2,
            max_attempts: 3,
            backoff: TEST_BACKOFF,
            dropped_traces: 5,
        };

        let mut cx = poll_cx();
        let std::task::Poll::Ready(Ok(reconnected)) = reconnect.poll_reconnect(&sender, &mut cx)
        else {
            panic!("the probe got an answer, the reconnection must end");
        };
        assert_eq!(reconnected.attempts, 2);
        assert_eq!(reconnected.dropped_traces, 5);
        assert_eq!(reconnected.status, reqwest::StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn poll_reconnect_schedules_the_next_probe_after_a_transport_error() {
        let sender = test_drain(stream::empty::<TpuSenderResponse>(), 1).sender;
        let error = transport_error().await;
        let mut reconnect = Reconnect {
            probe: Box::pin(std::future::ready(Err(error))),
            attempt_number: 1,
            max_attempts: 2,
            // Long enough that the next probe is still waiting when polled.
            backoff: ReconnectBackoff {
                initial: Duration::from_secs(60),
                max: Duration::from_secs(60),
            },
            dropped_traces: 0,
        };

        let mut cx = poll_cx();
        assert!(reconnect.poll_reconnect(&sender, &mut cx).is_pending());
        assert_eq!(reconnect.attempt_number, 2);
    }

    #[tokio::test]
    async fn poll_reconnect_fails_when_the_last_probe_fails() {
        let sender = test_drain(stream::empty::<TpuSenderResponse>(), 1).sender;
        let mut reconnect = Reconnect {
            probe: Box::pin(std::future::ready(Err(transport_error().await))),
            attempt_number: 2,
            max_attempts: 2,
            backoff: TEST_BACKOFF,
            dropped_traces: 0,
        };

        let mut cx = poll_cx();
        assert!(matches!(
            reconnect.poll_reconnect(&sender, &mut cx),
            std::task::Poll::Ready(Err(HttpTxnTraceDrainError::ReqwestError(e)))
                if e.status().is_none()
        ));
    }

    #[tokio::test]
    async fn reconnect_start_with_zero_attempts_returns_the_error() {
        let sender = test_drain(stream::empty::<TpuSenderResponse>(), 1).sender;
        let result = Reconnect::start(transport_error().await, 1, 0, TEST_BACKOFF, &sender);
        assert!(matches!(
            result,
            Err(HttpTxnTraceDrainError::ReqwestError(_))
        ));
    }

    /// Reads a minimal HTTP/1.1 request off `socket` and returns its body. Good enough for a
    /// single-purpose local test server -- not a general-purpose HTTP parser.
    async fn read_http_request_body(socket: &mut tokio::net::TcpStream) -> Vec<u8> {
        use tokio::io::AsyncReadExt as _;

        let mut buf = Vec::new();
        let mut chunk = [0u8; 4096];
        let header_end = loop {
            let n = socket.read(&mut chunk).await.expect("read request headers");
            assert!(n > 0, "connection closed before headers were fully read");
            buf.extend_from_slice(&chunk[..n]);
            if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                break pos + 4;
            }
        };

        let headers = String::from_utf8_lossy(&buf[..header_end]);
        let content_length: usize = headers
            .lines()
            .find_map(|line| {
                let (name, value) = line.split_once(':')?;
                name.trim()
                    .eq_ignore_ascii_case("content-length")
                    .then(|| value.trim().parse().ok())
                    .flatten()
            })
            .unwrap_or(0);

        while buf.len() < header_end + content_length {
            let n = socket.read(&mut chunk).await.expect("read request body");
            assert!(n > 0, "connection closed before body was fully read");
            buf.extend_from_slice(&chunk[..n]);
        }

        buf[header_end..header_end + content_length].to_vec()
    }

    /// End-to-end test: a real `reqwest::Client` sending real HTTP requests over a real TCP
    /// socket to a small in-process server, which just records whatever body it receives. This
    /// exercises the whole pipeline (buffering -> queueing -> spawning -> HTTP send -> the fixed
    /// `poll()` loop) rather than any single internal method in isolation.
    ///
    /// Runs on its own dedicated runtime on a background thread, bounded by `recv_timeout`: if
    /// the drain (or the server) ever hangs, this fails fast instead of hanging the test suite.
    #[test]
    fn future_poll_sends_buffered_entries_to_a_real_http_server() {
        let (result_tx, result_rx) = std::sync::mpsc::channel();

        std::thread::spawn(move || {
            let runtime = tokio::runtime::Runtime::new().expect("build dedicated runtime");
            let outcome = runtime.block_on(async {
                use tokio::io::AsyncWriteExt as _;

                let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
                    .await
                    .expect("bind mock http server");
                let addr = listener.local_addr().expect("local_addr");
                let (body_tx, mut body_rx) = tokio::sync::mpsc::unbounded_channel::<Vec<u8>>();

                let server = tokio::spawn(async move {
                    loop {
                        let Ok((mut socket, _)) = listener.accept().await else {
                            break;
                        };
                        let body_tx = body_tx.clone();
                        tokio::spawn(async move {
                            let body = read_http_request_body(&mut socket).await;
                            let _ = body_tx.send(body);
                            let _ = socket
                                .write_all(
                                    b"HTTP/1.1 200 OK\r\ncontent-length: 0\r\nconnection: close\r\n\r\n",
                                )
                                .await;
                            let _ = socket.shutdown().await;
                        });
                    }
                });

                let (first, sig1) = tx_sent(true);
                let (second, sig2) = tx_sent(true);
                // max_ndjson_buffer_size = 1 so each response is flushed (and sent) as its own
                // request, and max_inflight_sends = 1 (from `test_drain`) forces them to be sent
                // one after another rather than concurrently.
                let mut drain = test_drain(stream::iter(vec![first, second]), 1);
                drain.sender.url = Url::parse(&format!("http://{addr}")).expect("mock server url");

                drain.await.expect("drain future should complete successfully");
                server.abort();

                let mut received = Vec::new();
                while let Ok(body) = body_rx.try_recv() {
                    for line in body.split(|&b| b == b'\n').filter(|l| !l.is_empty()) {
                        received.push(
                            serde_json::from_slice::<serde_json::Value>(line)
                                .expect("valid ndjson line")["signature"]
                                .clone(),
                        );
                    }
                }

                (sig1, sig2, received)
            });
            let _ = result_tx.send(outcome);
        });

        match result_rx.recv_timeout(std::time::Duration::from_secs(5)) {
            Ok((sig1, sig2, received)) => {
                assert_eq!(received.len(), 2, "expected one ndjson line per response");
                assert!(received.contains(&serde_json::Value::String(sig1.to_string())));
                assert!(received.contains(&serde_json::Value::String(sig2.to_string())));
            }
            Err(_) => panic!(
                "drain future (or the mock http server) did not complete within 5s -- likely hung"
            ),
        }
    }

    #[test]
    fn deser_config() {
        let config_str = r#"
url: http://localhost:8123
credentials:
  x-headers:
    - name: X-Api-Key
      value: secret
    - name: X-Other-Header
      value: other-secret
"#;

        let config: HttpTxnTraceDrainConfig =
            serde_yaml::from_str(config_str).expect("deserialization should succeed");
        assert_eq!(config.url.as_str(), "http://localhost:8123/");
        assert!(matches!(config.credentials, Some(Credentials::XHeaders(_))));
        let Credentials::XHeaders(credentials) = config.credentials.as_ref().unwrap();
        assert_eq!(credentials[0].name, "X-Api-Key");
        assert_eq!(credentials[0].value, "secret");
        assert_eq!(credentials[1].name, "X-Other-Header");
        assert_eq!(credentials[1].value, "other-secret");
        assert_eq!(config.reconnect_attempts, DEFAULT_RECONNECT_ATTEMPTS);
    }

    #[test]
    fn deser_config_reads_reconnect_attempts() {
        let config: HttpTxnTraceDrainConfig =
            serde_yaml::from_str("url: http://localhost:8123\nreconnect_attempts: 7\n")
                .expect("deserialization should succeed");
        assert_eq!(config.reconnect_attempts, 7);
    }

    #[test]
    fn reconnect_backoff_waits_100ms_then_1s_then_10s() {
        let backoff = ReconnectBackoff::DEFAULT;
        assert_eq!(backoff.delay(1), Duration::from_millis(100));
        assert_eq!(backoff.delay(2), Duration::from_secs(1));
        assert_eq!(backoff.delay(3), Duration::from_secs(10));
    }

    #[test]
    fn reconnect_backoff_never_exceeds_max() {
        let backoff = ReconnectBackoff::DEFAULT;
        assert_eq!(backoff.delay(4), Duration::from_secs(10));
        assert_eq!(backoff.delay(10), Duration::from_secs(10));
        assert_eq!(backoff.delay(11), Duration::from_secs(10));
        assert_eq!(backoff.delay(u64::MAX), Duration::from_secs(10));
    }

    #[test]
    fn reconnect_backoff_treats_attempt_zero_as_the_first() {
        assert_eq!(
            ReconnectBackoff::DEFAULT.delay(0),
            Duration::from_millis(100)
        );
    }

    #[test]
    fn send_metrics_summary_does_not_report_before_the_interval_elapses() {
        let mut metrics = SendMetricsSummary::new();
        metrics.record_success(Duration::from_millis(10), 5);
        metrics.record_failure();

        // Nowhere near `REPORT_INTERVAL` (5s) yet.
        metrics.maybe_report();

        assert_eq!(
            metrics.lines_sent, 5,
            "a no-op report must not reset counters"
        );
        assert_eq!(metrics.successful_sends, 1);
        assert_eq!(metrics.failed_sends, 1);
    }

    #[test]
    fn send_metrics_summary_reports_and_resets_once_the_interval_elapses() {
        let mut metrics = SendMetricsSummary::new();
        metrics.record_success(Duration::from_millis(10), 5);
        metrics.record_success(Duration::from_millis(30), 7);
        metrics.record_failure();
        // Backdate the last report instead of sleeping -- same module, so `last_report` (a
        // private field) is directly visible here.
        metrics.last_report = Instant::now() - SendMetricsSummary::REPORT_INTERVAL;

        metrics.maybe_report();

        assert_eq!(
            metrics.lines_sent, 0,
            "reporting resets the accumulated counters"
        );
        assert_eq!(metrics.successful_sends, 0);
        assert_eq!(metrics.failed_sends, 0);
    }

    #[test]
    fn send_metrics_summary_average_latency_divides_by_successful_sends_only() {
        let mut metrics = SendMetricsSummary::new();
        metrics.record_success(Duration::from_millis(10), 1);
        metrics.record_success(Duration::from_millis(30), 1);
        // A failure contributes no latency and must not dilute the average.
        metrics.record_failure();

        assert_eq!(metrics.avg_latency(), Duration::from_millis(20));
    }

    #[test]
    fn send_metrics_summary_average_latency_is_zero_with_no_successes_yet() {
        let mut metrics = SendMetricsSummary::new();
        metrics.record_failure();

        assert_eq!(metrics.avg_latency(), Duration::ZERO);
    }
}
