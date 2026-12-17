use {
    crate::{
        config::ConfigUpstreamGrpc,
        metrics::jet as metrics,
        util::{BlockHeight, CommitmentLevel, IncrementalBackoff, SlotStatus},
    },
    futures::{
        FutureExt,
        stream::{Stream, StreamExt},
    },
    maplit::hashmap,
    semver::{Version, VersionReq},
    serde::Deserialize,
    solana_clock::Slot,
    solana_hash::{Hash, ParseHashError},
    solana_signature::Signature,
    std::{
        collections::{BTreeMap, HashSet},
        future::Future,
        time::{Duration, Instant},
    },
    tokio::{
        sync::broadcast,
        task::{JoinError, JoinHandle},
        time,
    },
    tokio_util::sync::CancellationToken,
    tonic::transport::channel::ClientTlsConfig,
    tracing::{debug, error, info, warn},
    yellowstone_grpc_client::{GeyserGrpcBuilder, GeyserGrpcClient},
    yellowstone_grpc_proto::{
        prelude::{
            BlockHeight as GrpcBlockHeight, CommitmentLevel as GrpcCommitmentLevel,
            SubscribeRequest, SubscribeRequestFilterBlocksMeta, SubscribeRequestFilterSlots,
            SubscribeUpdate, SubscribeUpdateBlockMeta, SubscribeUpdateSlot,
            subscribe_update::UpdateOneof,
        },
        tonic::Status,
    },
};

const QUEUE_SIZE_SLOT_UPDATE: usize = 10_000;
const QUEUE_SIZE_BLOCKMETA_UPDATE: usize = 1_000;

/// HTTP/2 keepalive finds a peer that vanished without closing the connection.
const HTTP2_KEEP_ALIVE_INTERVAL: Duration = Duration::from_secs(2);
const HTTP2_KEEP_ALIVE_TIMEOUT: Duration = Duration::from_secs(3);
/// Consecutive failed connection attempts before `grpc_subscribe` gives up.
const MAX_CONNECT_ATTEMPTS: usize = 5;

#[derive(Debug, thiserror::Error)]
pub enum GeyserError {
    #[error("gRPC connection failed: {0}")]
    ConnectionFailed(String),

    #[error("gRPC stream error: {0}")]
    StreamError(#[from] Status),

    #[error("gRPC stream ended unexpectedly")]
    StreamEnded,

    #[error("gRPC stream received no slot update for {0:?}")]
    SlotIdle(Duration),

    #[error("gRPC stream sent no new processed block for {0:?}")]
    BlockIdle(Duration),

    #[error("Channel send failed: {channel}")]
    ChannelSendFailed { channel: &'static str },

    #[error("Invalid blockhash: {0}")]
    InvalidBlockhash(#[from] ParseHashError),

    #[error("Invalid signature: {0}")]
    InvalidSignature(String),

    #[error("Block metadata missing block height")]
    MissingBlockHeight,

    #[error("Unexpected gRPC message: {0}")]
    UnexpectedMessage(String),

    #[error("Version validation failed: {0}")]
    VersionValidation(String),

    #[error("Version parse error: {0}")]
    VersionParse(String),

    #[error("JSON parse error: {0}")]
    JsonParse(#[from] serde_json::Error),

    #[error("Semver parse error: {0}")]
    SemverParse(#[from] semver::Error),

    #[error("gRPC client error: {0}")]
    GrpcClient(String),
}

pub type Result<T> = std::result::Result<T, GeyserError>;

#[derive(Default)]
struct SlotTracker {
    slots: BTreeMap<Slot, SlotTrackingInfo>,
    highest_finalized: Slot,
}

/*
 * SlotTrackingInfo coordinates between slot status updates and block metadata.
 * These can arrive in any order, so we track what we've seen and emit
 * block metadata only when we have both the metadata AND a commitment status.
 */
#[derive(Debug, Default, Clone)]
struct SlotTrackingInfo {
    statuses_seen: HashSet<SlotStatus>,
    block_height: BlockHeight,
    block_hash: Hash,
    has_block_meta: bool,
    processed_sent: bool,
}

impl SlotTrackingInfo {
    fn mark_status_seen(&mut self, status: SlotStatus) {
        self.statuses_seen.insert(status);
    }

    fn has_seen_status(&self, status: SlotStatus) -> bool {
        self.statuses_seen.contains(&status)
    }

    /// Broadcasts the metadata and returns true if the send resets the block idle timer.
    fn send_block_meta(
        &mut self,
        slot: Slot,
        commitment: CommitmentLevel,
        highest_finalized: Slot,
        block_meta_tx: &broadcast::Sender<BlockMetaWithCommitment>,
    ) -> bool {
        let block_meta = BlockMetaWithCommitment {
            slot,
            block_height: self.block_height,
            block_hash: self.block_hash,
            commitment,
        };
        let send_start = Instant::now();
        if block_meta_tx.send(block_meta).is_err() {
            metrics::incr_grpc_channel_send_failures("block_meta");
            return false;
        }
        metrics::observe_grpc_channel_send_time("block_meta", send_start.elapsed());

        // Cleanup discards the send history of slots below the highest finalized slot.
        if commitment != CommitmentLevel::Processed || slot < highest_finalized {
            return false;
        }
        !std::mem::replace(&mut self.processed_sent, true)
    }
}

#[derive(Debug, Clone, Copy)]
pub struct BlockMetaWithCommitment {
    pub slot: Slot,
    pub block_height: BlockHeight,
    pub block_hash: Hash,
    pub commitment: CommitmentLevel,
}

#[derive(Debug, Clone, Copy)]
pub struct SlotUpdateWithStatus {
    pub slot: Slot,
    pub slot_status: SlotStatus,
}

#[derive(Debug, Clone, Copy)]
pub struct TransactionReceived {
    pub slot: Slot,
    pub signature: Signature,
}

#[derive(Debug, Clone, Copy)]
pub enum GrpcUpdateMessage {
    BlockMeta(BlockMetaWithCommitment),
    Slot(SlotUpdateWithStatus),
    Transaction(TransactionReceived),
}

pub struct GeyserHandle {
    inner: JoinHandle<Result<()>>,
}

impl Future for GeyserHandle {
    type Output = std::result::Result<Result<()>, JoinError>;

    fn poll(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Self::Output> {
        self.inner.poll_unpin(cx)
    }
}

#[derive(Debug)]
pub struct GeyserSubscriber {
    block_meta_rx: broadcast::Receiver<BlockMetaWithCommitment>,
    slots_rx: broadcast::Receiver<SlotUpdateWithStatus>,
}

impl GeyserSubscriber {
    fn is_supported_geyser_version(version: &Version, required: &VersionReq) -> bool {
        if required.matches(version) {
            return true;
        }

        // semver excludes prereleases from broad ranges (e.g. ">=1.14.1").
        // Treat prereleases as supported when their stable counterpart matches.
        if !version.pre.is_empty() {
            let stable = Version::new(version.major, version.minor, version.patch);
            return required.matches(&stable);
        }

        false
    }

    pub fn new(
        primary_grpc: ConfigUpstreamGrpc,
        cancellation_token: CancellationToken,
    ) -> (Self, GeyserHandle) {
        let (slots_tx, slots_rx) = broadcast::channel(QUEUE_SIZE_SLOT_UPDATE);
        let (block_meta_tx, block_meta_rx) = broadcast::channel(QUEUE_SIZE_BLOCKMETA_UPDATE);

        let geyser_handle = tokio::spawn(Self::grpc_subscribe(
            primary_grpc,
            slots_tx.clone(),
            block_meta_tx.clone(),
            cancellation_token,
        ));
        let geyser_handle = GeyserHandle {
            inner: geyser_handle,
        };

        let geyser = Self {
            slots_rx,
            block_meta_rx,
        };

        (geyser, geyser_handle)
    }

    async fn grpc_subscribe(
        primary_grpc: ConfigUpstreamGrpc,
        slots_tx: broadcast::Sender<SlotUpdateWithStatus>,
        block_meta_tx: broadcast::Sender<BlockMetaWithCommitment>,
        cancellation_token: CancellationToken,
    ) -> Result<()> {
        let endpoint = primary_grpc.endpoint;
        let x_token = primary_grpc.x_token;
        let slot_idle_timeout = primary_grpc.slot_idle_timeout;
        let block_idle_timeout = primary_grpc.block_idle_timeout;
        let mut failed_attempts = 0;

        loop {
            Self::reset_slot_metrics();

            // Check for shutdown before attempting connection
            if cancellation_token.is_cancelled() {
                return Ok(());
            }

            if failed_attempts >= MAX_CONNECT_ATTEMPTS {
                error!(
                    "Giving up on gRPC connection ({endpoint}) after {failed_attempts} attempts"
                );
                return Err(GeyserError::ConnectionFailed(format!(
                    "{endpoint}: gave up after {failed_attempts} attempts"
                )));
            }

            let stream = tokio::select! {
                _ = cancellation_token.cancelled() => {
                    info!("gRPC subscriber: cancellation token triggered, shutting down...");
                    return Ok(());
                },
                result = Self::grpc_open(endpoint.as_str(), x_token.as_deref(), true) => {
                    result
                }
                _ = time::sleep(Duration::from_secs(30)) => {
                    failed_attempts += 1;
                    warn!("Timeout opening gRPC connection ({endpoint}), attempt {failed_attempts}/{MAX_CONNECT_ATTEMPTS}");
                    continue;
                }
            };

            let stream = match stream {
                Ok(stream) => {
                    failed_attempts = 0;
                    stream
                }
                Err(e) => {
                    failed_attempts += 1;
                    error!(
                        "Failed to open gRPC connection ({endpoint}), attempt {failed_attempts}/{MAX_CONNECT_ATTEMPTS}: {e:?}"
                    );
                    // TODO: we probably need to backoff here
                    time::sleep(Duration::from_secs(1)).await;
                    continue;
                }
            };

            // Process stream until it ends or errors
            if let Err(e) = Self::process_grpc_stream(
                stream,
                &slots_tx,
                &block_meta_tx,
                slot_idle_timeout,
                block_idle_timeout,
                cancellation_token.clone(),
            )
            .await
            {
                if matches!(e, GeyserError::SlotIdle(_)) {
                    error!(
                        "Slot idle timeout reached ({endpoint}), will abort geyser stream, most likely an issue in the RPC node"
                    );
                    return Err(e);
                }
                if matches!(e, GeyserError::BlockIdle(_)) {
                    error!(
                        "Block idle timeout reached ({endpoint}): no new processed block, will abort geyser stream, most likely the RPC node stopped replay"
                    );
                    return Err(e);
                }
                error!("gRPC stream processing error ({endpoint}): {e:?}");
            }

            // Small delay before reconnecting
            time::sleep(Duration::from_millis(100)).await;
        }
    }

    /*
     * Core stream processing logic - processes until stream ends.
     * Shutdown is handled in the outer loop between reconnections.
     * Returns `SlotIdle` if no slot update arrives within `slot_idle_timeout`,
     * even if server pings still arrive (slots normally arrive every ~400ms).
     */
    pub async fn process_grpc_stream<S>(
        mut stream: S,
        slots_tx: &broadcast::Sender<SlotUpdateWithStatus>,
        block_meta_tx: &broadcast::Sender<BlockMetaWithCommitment>,
        slot_idle_timeout: Duration,
        block_idle_timeout: Duration,
        cancellation_token: CancellationToken,
    ) -> Result<()>
    where
        S: Stream<Item = std::result::Result<SubscribeUpdate, Status>> + Unpin,
    {
        let mut slot_tracking = SlotTracker::default();
        let slot_idle = time::sleep(slot_idle_timeout);
        let block_idle = time::sleep(block_idle_timeout);
        tokio::pin!(slot_idle, block_idle);

        loop {
            tokio::select! {
                _ = cancellation_token.cancelled() => {
                    info!("gRPC stream processing: cancellation token triggered, shutting down...");
                    return Ok(());
                }

                // Prioritize stream processing
                message = stream.next() => {
                    match message {
                        Some(Ok(msg)) => {
                            if matches!(msg.update_oneof, Some(UpdateOneof::Slot(_))) {
                                slot_idle.as_mut().reset(time::Instant::now() + slot_idle_timeout);
                            }
                            let new_processed_block = Self::handle_grpc_message(
                                msg,
                                &mut slot_tracking,
                                slots_tx,
                                block_meta_tx,
                            )
                            .await?;
                            if new_processed_block {
                                block_idle.as_mut().reset(time::Instant::now() + block_idle_timeout);
                            }
                        }
                        Some(Err(error)) => {
                            return Err(GeyserError::StreamError(error));
                        }
                        None => {
                            return Err(GeyserError::StreamEnded);
                        }
                    }
                }

                () = &mut slot_idle => {
                    return Err(GeyserError::SlotIdle(slot_idle_timeout));
                }

                () = &mut block_idle => {
                    return Err(GeyserError::BlockIdle(block_idle_timeout));
                }
            }
        }
    }

    /// Returns true when the message resets the block idle timer.
    async fn handle_grpc_message(
        msg: SubscribeUpdate,
        slot_tracking: &mut SlotTracker,
        slots_tx: &broadcast::Sender<SlotUpdateWithStatus>,
        block_meta_tx: &broadcast::Sender<BlockMetaWithCommitment>,
    ) -> Result<bool> {
        let msg_start = Instant::now();
        let msg_type = match &msg.update_oneof {
            Some(UpdateOneof::Slot(_)) => "slot",
            Some(UpdateOneof::BlockMeta(_)) => "block_meta",
            Some(UpdateOneof::Ping(_)) => "ping",
            Some(UpdateOneof::TransactionStatus(_)) => "transaction",
            Some(UpdateOneof::Account(_)) => "account",
            Some(UpdateOneof::Block(_)) => "block",
            Some(UpdateOneof::Transaction(_)) => "transaction",
            Some(UpdateOneof::Pong(_)) => "pong",
            None => return Ok(false),
            _ => "unknown",
        };

        let result = match msg.update_oneof {
            Some(UpdateOneof::Slot(slot_update)) => {
                Self::handle_slot_update(slot_update, slot_tracking, slots_tx, block_meta_tx).await
            }
            Some(UpdateOneof::BlockMeta(block_meta)) => {
                Self::handle_block_meta(block_meta, slot_tracking, block_meta_tx).await
            }
            Some(UpdateOneof::Ping(_)) => {
                debug!("ping received");
                Ok(false)
            }
            _ => {
                warn!("unsupported message received: {:?}", msg);
                Ok(false)
            }
        };

        metrics::observe_grpc_message_handle_time(msg_type, msg_start.elapsed());
        metrics::incr_grpc_messages_processed(msg_type);

        result
    }

    async fn handle_slot_update(
        slot_update: SubscribeUpdateSlot,
        slot_tracking: &mut SlotTracker,
        slots_tx: &broadcast::Sender<SlotUpdateWithStatus>,
        block_meta_tx: &broadcast::Sender<BlockMetaWithCommitment>,
    ) -> Result<bool> {
        let handle_start = Instant::now();
        let SubscribeUpdateSlot { slot, status, .. } = slot_update;
        let slot_status = SlotStatus::from(status);

        let entry = slot_tracking.slots.entry(slot).or_default();
        entry.mark_status_seen(slot_status);

        // Send slot update immediately
        let slot_update = SlotUpdateWithStatus { slot, slot_status };
        let send_start = Instant::now();
        match slots_tx.send(slot_update) {
            Ok(_) => {
                metrics::observe_grpc_channel_send_time("slots", send_start.elapsed());
            }
            Err(_) => {
                metrics::incr_grpc_channel_send_failures("slots");
            }
        }

        // Check if we should emit block meta
        let mut emissions = 0;
        let mut new_processed_block = false;
        if entry.has_block_meta {
            if let Some(commitment) = slot_status_to_commitment(slot_status) {
                emissions += 1;
                new_processed_block = entry.send_block_meta(
                    slot,
                    commitment,
                    slot_tracking.highest_finalized,
                    block_meta_tx,
                );
            }
        }

        // Track block meta emissions
        metrics::observe_block_meta_emissions_count(emissions);

        metrics::grpc_slot_set(slot_status, slot);

        // Cleanup on finalized
        if slot_status == SlotStatus::SlotFinalized {
            slot_tracking.highest_finalized = slot_tracking.highest_finalized.max(slot);
            let before_size = slot_tracking.slots.len();
            slot_tracking.slots = slot_tracking.slots.split_off(&slot);
            let after_size = slot_tracking.slots.len();

            debug!(
                "Cleaned up {} slots on finalized slot {}",
                before_size - after_size,
                slot
            );
        }

        metrics::observe_grpc_slot_update_handle_time(handle_start.elapsed());
        Ok(new_processed_block)
    }

    async fn handle_block_meta(
        block_meta_update: SubscribeUpdateBlockMeta,
        slot_tracking: &mut SlotTracker,
        block_meta_tx: &broadcast::Sender<BlockMetaWithCommitment>,
    ) -> Result<bool> {
        let SubscribeUpdateBlockMeta {
            slot,
            blockhash,
            block_height: Some(GrpcBlockHeight { block_height }),
            ..
        } = block_meta_update
        else {
            return Err(GeyserError::MissingBlockHeight);
        };

        let block_hash = blockhash.parse()?;

        let entry = slot_tracking.slots.entry(slot).or_default();
        entry.block_height = block_height;
        entry.block_hash = block_hash;
        entry.has_block_meta = true;

        // Emit block meta for any commitment statuses we've already seen
        let mut emissions = 0;
        let mut new_processed_block = false;
        for status in [
            SlotStatus::SlotProcessed,
            SlotStatus::SlotConfirmed,
            SlotStatus::SlotFinalized,
        ] {
            if entry.has_seen_status(status) {
                if let Some(commitment) = slot_status_to_commitment(status) {
                    emissions += 1;
                    new_processed_block |= entry.send_block_meta(
                        slot,
                        commitment,
                        slot_tracking.highest_finalized,
                        block_meta_tx,
                    );
                }
            }
        }

        // Track block meta emissions
        metrics::observe_block_meta_emissions_count(emissions);

        Ok(new_processed_block)
    }

    fn reset_slot_metrics() {
        metrics::grpc_slot_set(SlotStatus::SlotProcessed, 0);
        metrics::grpc_slot_set(SlotStatus::SlotConfirmed, 0);
        metrics::grpc_slot_set(SlotStatus::SlotFinalized, 0);
        metrics::grpc_slot_set(SlotStatus::SlotFirstShredReceived, 0);
        metrics::grpc_slot_set(SlotStatus::SlotCompleted, 0);
        metrics::grpc_slot_set(SlotStatus::SlotCreatedBank, 0);
        metrics::grpc_slot_set(SlotStatus::SlotDead, 0);
    }

    async fn grpc_open(
        endpoint: &str,
        x_token: Option<&str>,
        full: bool,
    ) -> Result<impl Stream<Item = std::result::Result<SubscribeUpdate, Status>> + use<>> {
        let mut backoff = IncrementalBackoff::default();
        loop {
            backoff.maybe_tick().await;

            let builder = GeyserGrpcBuilder::from_shared(endpoint.to_string())
                .expect("endpoint") // if endpoint is invalid, fail fast
                .x_token(x_token)
                .expect("x_token"); // if x_token is invalid, fail fast

            let builder = builder
                .max_decoding_message_size(128 * 1024 * 1024) // 128MiB
                .connect_timeout(Duration::from_secs(3))
                .timeout(Duration::from_secs(3))
                .http2_keep_alive_interval(HTTP2_KEEP_ALIVE_INTERVAL)
                .keep_alive_timeout(HTTP2_KEEP_ALIVE_TIMEOUT)
                .keep_alive_while_idle(true)
                .tls_config(ClientTlsConfig::new().with_native_roots())
                .expect("tls_config"); // if tls_config is invalid, fail fast

            let result = builder.connect().await;
            let mut client = match result {
                Ok(client) => {
                    backoff.reset();
                    client
                }
                Err(error) => {
                    // TODO: we should probably limit the number of retries here + dig into the error to see if it's retryable
                    warn!("failed to connect ({endpoint}): {error:?}");
                    backoff.init();
                    continue;
                }
            };

            Self::validate_version(&mut client).await?;

            let (slots, blocks_meta) = if full {
                (
                    hashmap! { "".to_owned() => SubscribeRequestFilterSlots {
                        filter_by_commitment: Some(false),
                        interslot_updates: Some(true), // Get all slot updates
                    } },
                    hashmap! { "".to_owned() => SubscribeRequestFilterBlocksMeta::default() },
                )
            } else {
                (hashmap! {}, hashmap! {})
            };

            let request = SubscribeRequest {
                slots,
                blocks_meta,
                commitment: Some(GrpcCommitmentLevel::Processed as i32),
                ..SubscribeRequest::default()
            };

            match client.subscribe_once(request).await {
                Ok(stream) => {
                    if full {
                        info!("subscribed on slot (all statuses) and blocks meta ({endpoint})",);
                    } else {
                        info!("subscribed ({endpoint})",);
                    }
                    return Ok(stream);
                }
                Err(error) => warn!("failed to subscribe ({endpoint}): {error:?}"),
            }
        }
    }

    async fn validate_version(geyser: &mut GeyserGrpcClient) -> Result<()> {
        #[derive(Debug, Deserialize)]
        struct GrpcVersionOld {
            version: String,
        }

        #[derive(Debug, Deserialize)]
        struct GrpcVersionNew {
            version: GrpcVersionOld,
        }

        #[derive(Debug, Deserialize)]
        #[serde(untagged)]
        enum GrpcVersion {
            Old(GrpcVersionOld),
            New(GrpcVersionNew),
        }

        let response = geyser
            .get_version()
            .await
            .map_err(|e| GeyserError::GrpcClient(format!("failed to get version: {e}")))?;

        let version = match serde_json::from_str::<GrpcVersion>(&response.version)? {
            GrpcVersion::Old(s) => s.version,
            GrpcVersion::New(s) => s.version.version,
        };

        let version = Version::parse(&version)?;
        let required = VersionReq::parse(">=1.14.1").map_err(|e| {
            GeyserError::VersionParse(format!("failed to parse required version: {e}"))
        })?;

        if !Self::is_supported_geyser_version(&version, &required) {
            return Err(GeyserError::VersionValidation(format!(
                "gRPC version {version} doesn't match required {required}"
            )));
        }

        Ok(())
    }
}

const fn slot_status_to_commitment(status: SlotStatus) -> Option<CommitmentLevel> {
    match status {
        SlotStatus::SlotProcessed => Some(CommitmentLevel::Processed),
        SlotStatus::SlotConfirmed => Some(CommitmentLevel::Confirmed),
        SlotStatus::SlotFinalized => Some(CommitmentLevel::Finalized),
        _ => None,
    }
}

#[async_trait::async_trait]
pub trait GeyserStreams {
    fn subscribe_slots(&self) -> broadcast::Receiver<SlotUpdateWithStatus>;
    fn subscribe_block_meta(&self) -> broadcast::Receiver<BlockMetaWithCommitment>;
}

#[async_trait::async_trait]
impl GeyserStreams for GeyserSubscriber {
    fn subscribe_slots(&self) -> broadcast::Receiver<SlotUpdateWithStatus> {
        self.slots_rx.resubscribe()
    }

    fn subscribe_block_meta(&self) -> broadcast::Receiver<BlockMetaWithCommitment> {
        self.block_meta_rx.resubscribe()
    }
}

#[cfg(test)]
mod tests {
    use {
        crate::grpc_geyser::GeyserSubscriber,
        semver::{Version, VersionReq},
    };

    #[test]
    fn it_should_parse_rc_version() {
        let version_str = "2.0.0-rc1";
        let version = Version::parse(version_str).unwrap();
        let required = VersionReq::parse(">=1.14.1").unwrap();

        assert!(GeyserSubscriber::is_supported_geyser_version(
            &version, &required
        ));

        let version_str = "1.14.0-rc1";
        let version = Version::parse(version_str).unwrap();
        assert!(!GeyserSubscriber::is_supported_geyser_version(
            &version, &required
        ));

        let version_str = "1.14.0";
        let version = Version::parse(version_str).unwrap();
        assert!(!GeyserSubscriber::is_supported_geyser_version(
            &version, &required
        ));
    }
}
