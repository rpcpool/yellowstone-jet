//! Turns jet's [`TpuSenderResponse`] callbacks into [`TxnTraceEntry`] rows, and sends them
//! through an [`HttpNdjsonDrain`]. Everything about transactions and Solana peers lives here;
//! the drain only serializes and sends.
use {
    crate::{
        cluster_tpu_info::ClusterTpuInfo,
        http_ndjson_drain::{HttpNdjsonDrain, HttpNdjsonDrainConfig, HttpNdjsonDrainError},
        transactions::JetTxnInfo,
    },
    futures::{Stream, StreamExt},
    serde::{Deserialize, Serialize},
    solana_pubkey::Pubkey,
    std::{
        net::SocketAddr,
        pin::Pin,
        sync::Arc,
        task::{Context, Poll},
    },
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

#[derive(Debug, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum TxnState {
    Sent,
    Failed,
    Drop,
}

/// One row of the txn trace table: what happened to one transaction sent to one peer.
#[derive(Debug, Serialize)]
pub struct TxnTraceEntry {
    pub signature: String,
    pub send_at_slot: u64,
    pub x_request_id: Option<Uuid>,
    pub x_subscription_id: Option<Uuid>,
    pub state: TxnState,
    pub error_msg: Option<String>,
    pub remote_peer_solana_client_id: Option<String>,
    pub remote_peer_identity: Option<String>,
    pub remote_peer_addr: Option<SocketAddr>,
    pub drop_reason: Option<&'static str>,
    pub drain_id: Option<Arc<str>>,
    pub signer: Option<String>,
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

fn into_txn_trace_entry(
    txn_response: &TpuSenderResponse,
    one_or_many: OneOrMany<&JetTxnInfo>,
    solana_client_resolver: &dyn SolanaClientResolver,
    drain_id: Option<&Arc<str>>,
) -> OneOrMany<TxnTraceEntry> {
    match txn_response {
        TpuSenderResponse::TxSent(tx_sent) => one_or_many.map(|info| TxnTraceEntry {
            signature: info.signature.to_string(),
            send_at_slot: info.send_at_slot,
            x_request_id: info.x_request_id,
            state: TxnState::Sent,
            error_msg: None,
            remote_peer_solana_client_id: solana_client_resolver
                .get_solana_client(&tx_sent.remote_peer_identity),
            remote_peer_identity: Some(tx_sent.remote_peer_identity.to_string()),
            remote_peer_addr: Some(tx_sent.remote_peer_addr),
            drop_reason: None,
            drain_id: drain_id.cloned(),
            x_subscription_id: info.x_subscription_id,
            signer: Some(info.signer.to_string()),
        }),
        TpuSenderResponse::TxFailed(tx_failed) => one_or_many.map(|info| TxnTraceEntry {
            signature: info.signature.to_string(),
            send_at_slot: info.send_at_slot,
            x_request_id: info.x_request_id,
            state: TxnState::Failed,
            error_msg: Some(tx_failed.failure_reason.clone()),
            remote_peer_solana_client_id: solana_client_resolver
                .get_solana_client(&tx_failed.remote_peer_identity),
            remote_peer_identity: Some(tx_failed.remote_peer_identity.to_string()),
            remote_peer_addr: Some(tx_failed.remote_peer_addr),
            drop_reason: None,
            drain_id: drain_id.cloned(),
            x_subscription_id: info.x_subscription_id,
            signer: Some(info.signer.to_string()),
        }),
        TpuSenderResponse::TxDrop(tx_drop) => {
            let many = tx_drop
                .dropped_tx_vec
                .iter()
                .zip(one_or_many)
                .map(|((_dropped_tx, _attempt), info)| TxnTraceEntry {
                    signature: info.signature.to_string(),
                    send_at_slot: info.send_at_slot,
                    x_request_id: info.x_request_id,
                    state: TxnState::Drop,
                    error_msg: None,
                    remote_peer_solana_client_id: solana_client_resolver
                        .get_solana_client(&tx_drop.remote_peer_identity),
                    remote_peer_identity: Some(tx_drop.remote_peer_identity.to_string()),
                    remote_peer_addr: None,
                    drop_reason: Some(tx_drop.drop_reason.as_str()),
                    drain_id: drain_id.cloned(),
                    x_subscription_id: info.x_subscription_id,
                    signer: Some(info.signer.to_string()),
                })
                .collect::<Vec<_>>();
            OneOrMany::Many(many)
        }
    }
}

/// Configuration of [`HttpTxnTraceDrain`]: the NDJSON drain settings, plus the id stamped on
/// every row.
#[derive(Debug, Clone, Default, Deserialize)]
pub struct HttpTxnTraceDrainConfig {
    ///
    /// Identifier of the current Jet instance to use for events. This is used to identify the source of the events in the downstream system.
    #[serde(default)]
    pub drain_id: Option<String>,
    /// Where and how the rows are sent.
    #[serde(flatten)]
    pub ndjson: HttpNdjsonDrainConfig,
}

/// A [`Stream`] of the [`TxnTraceEntry`] rows of each [`TpuSenderResponse`] from `source`, one
/// item per row. A response without trace info yields no row.
///
/// # Examples
///
/// ```ignore
/// let entries = TxnTraceEntries::new(responses, cluster_tpu_info, Some("jet-1".to_owned()));
/// HttpNdjsonDrain::with_config(entries, ndjson_config).await?;
/// ```
pub struct TxnTraceEntries<St, SolanaClientResolverT> {
    source: St,
    solana_client_resolver: SolanaClientResolverT,
    drain_id: Option<Arc<str>>,
    /// The rows of the last response not yet yielded.
    pending: Option<OneOrManyIterator<TxnTraceEntry>>,
}

impl<St, SolanaClientResolverT> TxnTraceEntries<St, SolanaClientResolverT> {
    pub fn new(
        source: St,
        solana_client_resolver: SolanaClientResolverT,
        drain_id: Option<String>,
    ) -> Self {
        Self {
            source,
            solana_client_resolver,
            drain_id: drain_id.map(Arc::from),
            pending: None,
        }
    }
}

impl<St, SolanaClientResolverT> Stream for TxnTraceEntries<St, SolanaClientResolverT>
where
    St: Stream<Item = TpuSenderResponse> + Unpin,
    SolanaClientResolverT: SolanaClientResolver + Unpin,
{
    type Item = TxnTraceEntry;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<TxnTraceEntry>> {
        let this = self.get_mut();
        loop {
            if let Some(entry) = this.pending.as_mut().and_then(Iterator::next) {
                return Poll::Ready(Some(entry));
            }
            let Some(response) = std::task::ready!(this.source.poll_next_unpin(cx)) else {
                return Poll::Ready(None);
            };
            this.pending = get_txn_info(&response).map(|infos| {
                into_txn_trace_entry(
                    &response,
                    infos,
                    &this.solana_client_resolver,
                    this.drain_id.as_ref(),
                )
                .into_iter()
            });
        }
    }
}

/// Sends the [`TxnTraceEntry`] rows of every [`TpuSenderResponse`] from `source` to an HTTP
/// endpoint as NDJSON, until `source` ends. See [`HttpNdjsonDrain`] for batching and
/// reconnection.
///
/// # Examples
///
/// ```ignore
/// let drain = HttpTxnTraceDrain::with_config(responses, cluster_tpu_info, config);
/// drain.await?;
/// ```
pub struct HttpTxnTraceDrain<St, SolanaClientResolverT> {
    ndjson_drain: HttpNdjsonDrain<TxnTraceEntries<St, SolanaClientResolverT>>,
}

impl<St, SolanaClientResolverT> HttpTxnTraceDrain<St, SolanaClientResolverT> {
    pub fn with_config(
        source: St,
        solana_client_resolver: SolanaClientResolverT,
        config: HttpTxnTraceDrainConfig,
    ) -> Self {
        let entries = TxnTraceEntries::new(source, solana_client_resolver, config.drain_id);
        Self {
            ndjson_drain: HttpNdjsonDrain::with_config(entries, config.ndjson),
        }
    }
}

impl<St, SolanaClientResolverT> Future for HttpTxnTraceDrain<St, SolanaClientResolverT>
where
    St: Stream<Item = TpuSenderResponse> + Unpin,
    SolanaClientResolverT: SolanaClientResolver + Unpin,
{
    type Output = Result<(), HttpNdjsonDrainError>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        Pin::new(&mut self.get_mut().ndjson_drain).poll(cx)
    }
}

#[cfg(test)]
mod tests {
    use {
        super::*,
        bytes::Bytes,
        futures::stream,
        solana_keypair::Signature,
        solana_pubkey::Pubkey,
        std::collections::HashMap,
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
        assert_eq!(entry.error_msg.as_deref(), Some("connection reset"));
        assert!(entry.remote_peer_addr.is_some());
    }

    #[test]
    fn into_txn_trace_entry_maps_tx_drop() {
        let first = Signature::new_unique();
        let second = Signature::new_unique();
        let response = tx_drop(vec![Some(first), None, Some(second)]);
        let infos = get_txn_info(&response).unwrap();
        let resolver = MockSolanaClientResolver::default();
        let entries: Vec<_> = into_txn_trace_entry(&response, infos, &resolver, None)
            .into_iter()
            .collect();

        let signatures: Vec<_> = entries
            .iter()
            .map(|entry| entry.signature.clone())
            .collect();
        assert_eq!(signatures, [first.to_string(), second.to_string()]);
        for entry in &entries {
            assert!(matches!(entry.state, TxnState::Drop));
            assert_eq!(entry.drop_reason, Some("rate-limited"));
            assert!(entry.remote_peer_addr.is_none());
            assert!(entry.error_msg.is_none());
        }
    }

    async fn collect_entries(responses: Vec<TpuSenderResponse>) -> Vec<TxnTraceEntry> {
        TxnTraceEntries::new(
            stream::iter(responses),
            MockSolanaClientResolver::default(),
            None,
        )
        .collect()
        .await
    }

    #[tokio::test]
    async fn txn_trace_entries_yields_one_row_per_traced_txn_in_order() {
        let (sent, sent_signature) = tx_sent(true);
        let (untraced, _) = tx_sent(false);
        let first_dropped = Signature::new_unique();
        let second_dropped = Signature::new_unique();
        let dropped = tx_drop(vec![Some(first_dropped), None, Some(second_dropped)]);
        let (failed, failed_signature) = tx_failed(true);

        let entries = collect_entries(vec![sent, untraced, dropped, failed]).await;

        let signatures: Vec<_> = entries
            .iter()
            .map(|entry| entry.signature.clone())
            .collect();
        assert_eq!(
            signatures,
            [
                sent_signature.to_string(),
                first_dropped.to_string(),
                second_dropped.to_string(),
                failed_signature.to_string(),
            ]
        );
    }

    #[tokio::test]
    async fn txn_trace_entries_ends_with_its_source() {
        assert!(collect_entries(Vec::new()).await.is_empty());
        let (untraced, _) = tx_sent(false);
        assert!(collect_entries(vec![untraced]).await.is_empty());
    }

    #[tokio::test]
    async fn txn_trace_entries_stamps_the_drain_id_and_resolves_the_solana_client() {
        let (response, _) = tx_sent(true);
        let TpuSenderResponse::TxSent(tx_sent) = &response else {
            unreachable!("tx_sent builds a TxSent");
        };
        let resolver = MockSolanaClientResolver {
            peer_to_client: HashMap::from([(tx_sent.remote_peer_identity, "agave".to_owned())]),
        };

        let entries: Vec<_> =
            TxnTraceEntries::new(stream::iter([response]), resolver, Some("jet-1".to_owned()))
                .collect()
                .await;

        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].drain_id.as_deref(), Some("jet-1"));
        assert_eq!(
            entries[0].remote_peer_solana_client_id.as_deref(),
            Some("agave")
        );
    }

    #[test]
    fn txn_trace_entry_serializes_the_trace_table_columns() {
        let (response, signature) = tx_failed(true);
        let infos = get_txn_info(&response).unwrap();
        let drain_id = Arc::from("jet-1");
        let entry = into_txn_trace_entry(
            &response,
            infos,
            &MockSolanaClientResolver::default(),
            Some(&drain_id),
        )
        .into_iter()
        .next()
        .unwrap();

        let json = serde_json::to_value(&entry).unwrap();

        let mut columns: Vec<_> = json.as_object().unwrap().keys().cloned().collect();
        columns.sort();
        assert_eq!(
            columns,
            [
                "drain_id",
                "drop_reason",
                "error_msg",
                "remote_peer_addr",
                "remote_peer_identity",
                "remote_peer_solana_client_id",
                "send_at_slot",
                "signature",
                "signer",
                "state",
                "x_request_id",
                "x_subscription_id",
            ]
        );
        assert_eq!(json["signature"], signature.to_string());
        assert_eq!(json["state"], "failed");
        assert_eq!(json["error_msg"], "connection reset");
        assert_eq!(json["drain_id"], "jet-1");
        assert_eq!(json["remote_peer_addr"], "127.0.0.1:8001");
    }

    #[test]
    fn deser_config_reads_the_drain_id_and_the_ndjson_settings() {
        let config: HttpTxnTraceDrainConfig = serde_yaml::from_str(
            "url: http://localhost:8123\ndrain_id: jet-1\nmax_ndjson_len: 7\nreconnect_attempts: 5\n",
        )
        .expect("deserialization should succeed");

        assert_eq!(config.drain_id.as_deref(), Some("jet-1"));
        assert_eq!(config.ndjson.url.as_str(), "http://localhost:8123/");
        assert_eq!(config.ndjson.max_ndjson_len, 7);
        assert_eq!(config.ndjson.reconnect_attempts, 5);
    }

    #[test]
    fn deser_config_without_a_drain_id_keeps_the_ndjson_defaults() {
        let config: HttpTxnTraceDrainConfig =
            serde_yaml::from_str("url: http://localhost:8123\n").expect("deserialization");

        assert!(config.drain_id.is_none());
        assert_eq!(
            config.ndjson.max_ndjson_len,
            crate::http_ndjson_drain::DEFAULT_MAX_NDJSON_LEN
        );
        assert_eq!(
            config.ndjson.reconnect_attempts,
            crate::http_ndjson_drain::DEFAULT_RECONNECT_ATTEMPTS
        );
    }

    #[tokio::test]
    async fn http_txn_trace_drain_posts_one_line_per_traced_txn() {
        use tokio::io::AsyncWriteExt as _;

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut config = HttpTxnTraceDrainConfig {
            drain_id: Some("jet-1".to_owned()),
            ..Default::default()
        };
        config.ndjson.url =
            url::Url::parse(&format!("http://{}", listener.local_addr().unwrap())).unwrap();
        let (sent, sent_signature) = tx_sent(true);
        let (untraced, _) = tx_sent(false);
        let (failed, failed_signature) = tx_failed(true);
        let drain = HttpTxnTraceDrain::with_config(
            stream::iter([sent, untraced, failed]),
            MockSolanaClientResolver::default(),
            config,
        );
        // Every response is ready at once and fits one payload, so the drain sends one POST.
        let server = async {
            let (mut socket, _) = listener.accept().await.unwrap();
            let body = crate::http_ndjson_drain::tests::read_http_request_body(&mut socket).await;
            socket
                .write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 0\r\nconnection: close\r\n\r\n")
                .await
                .unwrap();
            body
        };

        let (result, body) = tokio::time::timeout(std::time::Duration::from_secs(5), async {
            tokio::join!(drain, server)
        })
        .await
        .expect("drain or server hung");

        result.unwrap();
        let rows: Vec<serde_json::Value> = body
            .split(|&byte| byte == b'\n')
            .filter(|line| !line.is_empty())
            .map(|line| serde_json::from_slice(line).unwrap())
            .collect();
        let signatures: Vec<_> = rows.iter().map(|row| row["signature"].clone()).collect();
        assert_eq!(
            signatures,
            [sent_signature.to_string(), failed_signature.to_string()]
        );
        assert!(rows.iter().all(|row| row["drain_id"] == "jet-1"));
    }
}
