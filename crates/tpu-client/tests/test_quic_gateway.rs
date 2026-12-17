mod testkit;

use {
    crate::testkit::{build_validator_quic_tpu_endpoint, find_available_port},
    bytes::Bytes,
    quinn::{ConnectionError, VarInt},
    solana_keypair::Keypair,
    solana_pubkey::Pubkey,
    solana_signature::Signature,
    solana_signer::Signer,
    std::{
        array,
        collections::{HashMap, HashSet},
        net::SocketAddr,
        num::{NonZero, NonZeroUsize},
        str::FromStr,
        sync::{Arc, Mutex, RwLock},
        time::{Duration, Instant},
    },
    testkit::{build_random_endpoint, generate_random_local_addr, tpu_identity},
    tokio::{
        sync::mpsc,
        task::{self, JoinHandle, JoinSet},
    },
    tokio_stream::{StreamExt, StreamMap, wrappers::ReceiverStream},
    x509_parser::{asn1_rs::FromDer, certificate::X509Certificate, public_key::PublicKey},
    yellowstone_jet_tpu_client::{
        config::TpuSenderConfig,
        core::{
            ConnectionEvictionStrategy, IgnorantLeaderPredictor, LeaderTpuInfoService, Nothing,
            PACKET_DATA_SIZE, StakeBasedEvictionStrategy, StakeSortedPeerSet,
            TpuSenderDriverSpawner, TpuSenderResponse, TpuSenderSessionContext, TpuSenderTxn,
            TpuSenderTxnInfo, TxDropReason, UpcomingLeaderPredictor, ValidatorStakeInfoService,
        },
    },
};

#[derive(Clone)]
pub struct MockStakeInfoMap {
    stake_map: Arc<Mutex<HashMap<Pubkey, u64>>>,
}

impl MockStakeInfoMap {
    pub fn constant<I>(iter: I) -> Self
    where
        I: IntoIterator<Item = (Pubkey, u64)>,
    {
        let stake_map = Arc::new(Mutex::new(HashMap::from_iter(iter)));
        Self { stake_map }
    }
}

impl ValidatorStakeInfoService for MockStakeInfoMap {
    fn get_stake_info(&self, validator_pubkey: &Pubkey) -> Option<u64> {
        self.stake_map
            .lock()
            .unwrap()
            .get(validator_pubkey)
            .cloned()
    }
}

#[derive(Clone)]
pub struct FakeLeaderTpuInfoService {
    shared: Arc<RwLock<HashMap<Pubkey, SocketAddr>>>,
}

impl FakeLeaderTpuInfoService {
    fn from_iter<IT>(it: IT) -> Self
    where
        IT: IntoIterator<Item = (Pubkey, SocketAddr)>,
    {
        let shared = Arc::new(RwLock::new(HashMap::from_iter(it)));
        Self { shared }
    }

    fn update_addr(&self, leader_pubkey: Pubkey, addr: SocketAddr) {
        let mut shared = self.shared.write().expect("write lock");
        shared.insert(leader_pubkey, addr);
    }
}

impl LeaderTpuInfoService for FakeLeaderTpuInfoService {
    fn get_quic_tpu_socket_addr(&self, leader_pubkey: &Pubkey) -> Option<SocketAddr> {
        let shared = self.shared.read().expect("read lock");
        shared.get(leader_pubkey).cloned()
    }

    fn get_quic_tpu_fwd_socket_addr(&self, leader_pubkey: &Pubkey) -> Option<SocketAddr> {
        let shared = self.shared.read().expect("read lock");
        shared.get(leader_pubkey).cloned()
    }
}

struct MockedRemoteValidator;

struct InterceptedTxn {
    from: Pubkey,
    connection_id: usize,
    data: Vec<u8>,
}

#[derive(Debug, thiserror::Error)]
pub enum MockConnectionError {
    #[error(transparent)]
    ConnectionError(#[from] ConnectionError),
    #[error(transparent)]
    ReadError(#[from] std::io::Error),
}

struct MockConnectionEstablished {
    remote_pubkey: Pubkey,
    connection_id: usize,
}

struct MockConnectionEnd {
    remote_pubkey: Pubkey,
    result: Result<(), ConnectionError>,
}

#[derive(Default)]
struct MockValidatorNotifiers {
    connection_end_notify: Option<mpsc::Sender<MockConnectionEnd>>,
    connection_established_notify: Option<mpsc::Sender<MockConnectionEstablished>>,
}

fn get_remote_pubkey_from_quic_connection(conn: &quinn::Connection) -> Option<Pubkey> {
    conn.peer_identity()?
        .downcast::<Vec<rustls::pki_types::CertificateDer>>()
        .ok()
        .filter(|certs| certs.len() == 1)?
        .first()
        .and_then(get_pubkey_from_tls_certificate)
}

pub fn get_pubkey_from_tls_certificate(
    der_cert: &rustls::pki_types::CertificateDer,
) -> Option<Pubkey> {
    let (_, cert) = X509Certificate::from_der(der_cert.as_ref()).ok()?;
    match cert.public_key().parsed().ok()? {
        PublicKey::Unknown(key) => Pubkey::try_from(key).ok(),
        _ => None,
    }
}

fn signature_from_txn_info(info: Option<TpuSenderTxnInfo>) -> Signature {
    info.as_ref()
        .and_then(|i| i.downcast_ref::<Signature>())
        .copied()
        .expect("downcast_ref::<Signature>")
}

///
/// MockedRemoteValidator is a mock implementation of a remote validator that
///
/// spawns a QUIC endpoint that accepts connections and reads data from them.
/// Tis used to test the TokioQuicGatewaySpawner and its ability to handle
///
impl MockedRemoteValidator {
    fn spawn(
        kp: Keypair,
        addr: SocketAddr,
        notifiers: MockValidatorNotifiers,
    ) -> (mpsc::Receiver<InterceptedTxn>, JoinHandle<()>) {
        let endpoint = build_validator_quic_tpu_endpoint(&kp, addr);
        let (client_tx, client_rx) = mpsc::channel(100);
        let client_tx2 = client_tx.clone();
        struct ConnectionDetail {
            remote_pubkey: Pubkey,
        }
        let rx_server_handle = tokio::spawn(async move {
            let mut connection_set: JoinSet<Result<(), ConnectionError>> = JoinSet::new();
            let mut connection_set_meta: HashMap<task::Id, ConnectionDetail> = HashMap::new();
            let mut connection_id: usize = 0;
            loop {
                let connecting = tokio::select! {
                    result = endpoint.accept() => {
                        result.expect("accept connection")
                    }
                    Some(result) = connection_set.join_next_with_id() => {
                        let (id, result) = result.expect("join next");
                        let connection_detail = connection_set_meta.remove(&id)
                            .expect("connection detail");
                        if let Some(tx) = notifiers.connection_end_notify.as_ref() {
                            let _ = tx.send(MockConnectionEnd {
                                remote_pubkey: connection_detail.remote_pubkey,
                                result: result.clone(),
                            }).await;
                        }
                        continue;
                    }
                };
                let new_connection_id = connection_id;
                let conn = connecting.await.expect("quinn connection");
                connection_id += 1;
                let remote_key =
                    get_remote_pubkey_from_quic_connection(&conn).expect("get remote pubkey");
                if let Some(tx) = notifiers.connection_established_notify.as_ref() {
                    let _ = tx
                        .send(MockConnectionEstablished {
                            remote_pubkey: remote_key,
                            connection_id: new_connection_id,
                        })
                        .await;
                }
                let client_tx = client_tx2.clone();
                let ah = connection_set.spawn(async move {
                    loop {
                        let mut rx = conn.accept_uni().await?;
                        // This code as been partially copied from agave source code:
                        let mut chunks: [Bytes; 4] = array::from_fn(|_| Bytes::new());
                        let mut total_chunks_read = 0;

                        while let Some(n_chunk) =
                            rx.read_chunks(&mut chunks).await.expect("read chunks")
                        {
                            total_chunks_read += n_chunk;
                            if total_chunks_read > 4 {
                                panic!("total_chunks_read > 4");
                            }
                        }
                        let combined = chunks.iter().fold(vec![], |mut acc, chunk| {
                            acc.extend_from_slice(chunk);
                            acc
                        });
                        drop(rx);
                        let req = InterceptedTxn {
                            from: remote_key,
                            connection_id: new_connection_id,
                            data: combined,
                        };
                        client_tx.send(req).await.expect("send");
                    }
                });
                connection_set_meta.insert(
                    ah.id(),
                    ConnectionDetail {
                        remote_pubkey: remote_key,
                    },
                );
            }
        });
        (client_rx, rx_server_handle)
    }
}

#[tokio::test]
async fn send_buffer_should_land_properly() {
    let rx_server_addr = generate_random_local_addr();
    let rx_server_identity = Keypair::new();

    let gateway_kp = Keypair::new();
    let stake_info_map = MockStakeInfoMap::constant([(gateway_kp.pubkey(), 1000)]);
    let fake_tpu_info_service =
        FakeLeaderTpuInfoService::from_iter([(rx_server_identity.pubkey(), rx_server_addr)]);

    let gateway_spawner = TpuSenderDriverSpawner {
        stake_info_map: Arc::new(stake_info_map.clone()),
        leader_tpu_info_service: Arc::new(fake_tpu_info_service.clone()),
        driver_tx_channel_capacity: 100,
    };
    let (callback_tx, mut callback_rx) = mpsc::unbounded_channel();
    let TpuSenderSessionContext {
        identity_updater: _,
        driver_tx_sink: transaction_sink,
        driver_join_handle: _,
    } = gateway_spawner.spawn_default_with_callback(tpu_identity(&gateway_kp), callback_tx);

    let (mut client_rx, _rx_server_handle) = MockedRemoteValidator::spawn(
        rx_server_identity.insecure_clone(),
        rx_server_addr,
        Default::default(),
    );
    let tx_sig = Signature::new_unique();
    let txn = TpuSenderTxn::from_owned(
        rx_server_identity.pubkey(),
        "helloworld".as_bytes().to_vec(),
        Some(TpuSenderTxnInfo::new(tx_sig)),
    );
    transaction_sink.send(txn).await.expect("send tx");

    let spy_req = client_rx.recv().await.expect("recv");

    let TpuSenderResponse::TxSent(actual_resp) = callback_rx.recv().await.expect("recv response")
    else {
        panic!("Expected TpuSenderResponse::TxSent, got something else");
    };

    assert_eq!(signature_from_txn_info(actual_resp.info), tx_sig);
    assert_eq!(
        actual_resp.remote_peer_identity,
        rx_server_identity.pubkey()
    );

    let msg = String::from_utf8(spy_req.data).expect("utf8");
    assert_eq!(msg, "helloworld");
    assert_eq!(spy_req.from, gateway_kp.pubkey());
}

#[tokio::test]
async fn sending_multiple_tx_to_the_same_peer_should_reuse_the_same_connection() {
    let rx_server_addr = generate_random_local_addr();
    let rx_server_identity = Keypair::new();

    let gateway_kp = Keypair::new();
    let stake_info_map = MockStakeInfoMap::constant([(gateway_kp.pubkey(), 1000)]);
    let fake_tpu_info_service =
        FakeLeaderTpuInfoService::from_iter([(rx_server_identity.pubkey(), rx_server_addr)]);

    let gateway_spawner = TpuSenderDriverSpawner {
        stake_info_map: Arc::new(stake_info_map.clone()),
        leader_tpu_info_service: Arc::new(fake_tpu_info_service.clone()),
        driver_tx_channel_capacity: 100,
    };

    let (callback_tx, mut callback_rx) = mpsc::unbounded_channel();

    let TpuSenderSessionContext {
        identity_updater: _,
        driver_tx_sink: transaction_sink,
        driver_join_handle: _,
    } = gateway_spawner.spawn_default_with_callback(tpu_identity(&gateway_kp), callback_tx);
    const MAX_TX: u64 = 5;

    let (mut client_rx, _rx_server_handle) = MockedRemoteValidator::spawn(
        rx_server_identity.insecure_clone(),
        rx_server_addr,
        Default::default(),
    );

    let tx_sig_vec = (0..MAX_TX)
        .map(|_| Signature::new_unique())
        .collect::<Vec<_>>();
    for (i, tx_sig) in tx_sig_vec.iter().enumerate() {
        let txn = TpuSenderTxn::from_owned(
            rx_server_identity.pubkey(),
            format!("helloworld{i}").as_bytes().to_vec(),
            Some(TpuSenderTxnInfo::new(*tx_sig)),
        );
        transaction_sink.send(txn).await.expect("send tx");
    }

    let mut connection_id_spy = vec![];
    for i in 0..MAX_TX {
        tracing::trace!("Waiting for tx response {i}");
        let TpuSenderResponse::TxSent(actual_resp) =
            callback_rx.recv().await.expect("recv response")
        else {
            panic!("Expected TpuSenderResponse::TxSent, got something else");
        };
        assert_eq!(
            signature_from_txn_info(actual_resp.info),
            tx_sig_vec[i as usize]
        );
        let spy_request = client_rx.recv().await.expect("recv");

        connection_id_spy.push(spy_request.connection_id);
        let msg = String::from_utf8(spy_request.data).expect("utf8");
        assert_eq!(msg, format!("helloworld{i}"));
        assert_eq!(
            actual_resp.remote_peer_identity,
            rx_server_identity.pubkey()
        );
        tracing::info!(
            "received tx: {} from remote peer: {} with connection id: {}",
            signature_from_txn_info(actual_resp.info),
            rx_server_identity.pubkey(),
            spy_request.connection_id
        );
    }
}

#[tokio::test]
async fn gateway_should_handle_connection_refused_by_peer() {
    let rx_server_addr = generate_random_local_addr();
    let rx_server_identity = Keypair::new();

    let gateway_kp = Keypair::new();
    let stake_info_map = MockStakeInfoMap::constant([(gateway_kp.pubkey(), 1000)]);
    let fake_tpu_info_service =
        FakeLeaderTpuInfoService::from_iter([(rx_server_identity.pubkey(), rx_server_addr)]);

    let gateway_spawner = TpuSenderDriverSpawner {
        stake_info_map: Arc::new(stake_info_map.clone()),
        leader_tpu_info_service: Arc::new(fake_tpu_info_service.clone()),
        driver_tx_channel_capacity: 100,
    };
    let gateway_config = TpuSenderConfig {
        max_connection_attempts: 1,
        ..Default::default()
    };
    let (rx_server_endpoint, _) = build_random_endpoint(rx_server_addr);
    let (callback_tx, mut callback_rx) = mpsc::unbounded_channel();
    let TpuSenderSessionContext {
        identity_updater: _,
        driver_tx_sink: transaction_sink,
        driver_join_handle: _,
    } = gateway_spawner.spawn(
        tpu_identity(&gateway_kp),
        gateway_config,
        Arc::new(StakeBasedEvictionStrategy::default()),
        Arc::new(IgnorantLeaderPredictor),
        Some(callback_tx),
    );

    let rx_server_handle = tokio::spawn(async move {
        let connecting = rx_server_endpoint.accept().await.expect("accept");
        drop(connecting);
    });

    let tx_sig = Signature::new_unique();
    let txn_info = TpuSenderTxnInfo::new(tx_sig);
    let txn = TpuSenderTxn::from_owned(
        rx_server_identity.pubkey(),
        "helloworld".as_bytes().to_vec(),
        Some(txn_info),
    );
    transaction_sink.send(txn).await.expect("send tx");

    rx_server_handle.await.expect("h2");

    let resp = callback_rx.recv().await.expect("recv response");

    let TpuSenderResponse::TxDrop(mut actual_resp) = resp else {
        panic!("Expected TpuSenderResponse::TxSent, got something {resp:?}");
    };
    let (actual_txn, _curr_attempt) = actual_resp.dropped_tx_vec.pop_front().unwrap();
    let actual_sig = actual_txn
        .info
        .as_ref()
        .unwrap()
        .downcast_ref::<Signature>()
        .copied()
        .expect("downcast_ref::<Signature>");
    assert_eq!(actual_sig, tx_sig);
    assert!(matches!(
        actual_resp.drop_reason,
        TxDropReason::RemotePeerUnreachable
    ));
    assert_eq!(
        actual_resp.remote_peer_identity,
        rx_server_identity.pubkey()
    );
}

#[tokio::test]
async fn gateway_should_stop_retrying_when_disallowed_by_peer() {
    // Mirrors the QUIC application close solana-streamer's QUIC server sends when it
    // throttles connections from our IP address. See
    // `solana_streamer::nonblocking::quic::{CONNECTION_CLOSE_CODE_DISALLOWED, CONNECTION_CLOSE_REASON_DISALLOWED}`.
    const CONNECTION_CLOSE_CODE_DISALLOWED: u32 = 2;
    const CONNECTION_CLOSE_REASON_DISALLOWED: &[u8] = b"disallowed";

    let rx_server_addr = generate_random_local_addr();
    let rx_server_identity = Keypair::new();

    let gateway_kp = Keypair::new();
    let stake_info_map = MockStakeInfoMap::constant([(gateway_kp.pubkey(), 1000)]);
    let fake_tpu_info_service =
        FakeLeaderTpuInfoService::from_iter([(rx_server_identity.pubkey(), rx_server_addr)]);

    let gateway_spawner = TpuSenderDriverSpawner {
        stake_info_map: Arc::new(stake_info_map.clone()),
        leader_tpu_info_service: Arc::new(fake_tpu_info_service.clone()),
        driver_tx_channel_capacity: 100,
    };
    let gateway_config = TpuSenderConfig {
        max_connection_attempts: 1,
        // Evict the connection from the active connection map quickly once it has no more
        // workers attached, so that the second transaction below is forced through a fresh
        // connection attempt instead of reusing the (already dead) connection object. That's
        // the only way to prove the gateway doesn't just attempt to reconnect.
        orphan_connection_ttl: Duration::from_millis(20),
        ..Default::default()
    };
    let (rx_server_endpoint, _) = build_random_endpoint(rx_server_addr);
    let (callback_tx, mut callback_rx) = mpsc::unbounded_channel();
    let TpuSenderSessionContext {
        identity_updater: _,
        driver_tx_sink: transaction_sink,
        driver_join_handle: _,
    } = gateway_spawner.spawn(
        tpu_identity(&gateway_kp),
        gateway_config,
        Arc::new(StakeBasedEvictionStrategy::default()),
        Arc::new(IgnorantLeaderPredictor),
        Some(callback_tx),
    );

    // Accept the connection fully, then immediately close it with the "disallowed" reason,
    // simulating a remote peer throttling connections from our IP address. Only one accept
    // is expected: a second connection attempt during the throttle window would mean the
    // gateway didn't suppress the retry.
    let rx_server_handle = tokio::spawn(async move {
        let incoming = rx_server_endpoint.accept().await.expect("accept");
        let conn = incoming.await.expect("handshake");
        conn.close(
            VarInt::from_u32(CONNECTION_CLOSE_CODE_DISALLOWED),
            CONNECTION_CLOSE_REASON_DISALLOWED,
        );
        rx_server_endpoint
    });

    let tx_sig = Signature::new_unique();
    let txn_info = TpuSenderTxnInfo::new(tx_sig);
    let txn = TpuSenderTxn::from_owned(
        rx_server_identity.pubkey(),
        "helloworld".as_bytes().to_vec(),
        Some(txn_info),
    );
    transaction_sink.send(txn).await.expect("send tx");

    // The transaction itself is written to the QUIC stream buffer successfully (the local
    // write doesn't need to wait for the peer), so it is reported as sent even though the
    // connection is about to be closed by the peer.
    let resp = callback_rx.recv().await.expect("recv response");
    let TpuSenderResponse::TxSent(actual_sent) = resp else {
        panic!("Expected TpuSenderResponse::TxSent, got something {resp:?}");
    };
    assert_eq!(
        actual_sent.remote_peer_identity,
        rx_server_identity.pubkey()
    );

    // The worker then observes the connection closing with the "disallowed" reason and
    // reports it via TxDropReason::DisallowedByPeer.
    let resp = callback_rx.recv().await.expect("recv response");
    let TpuSenderResponse::TxDrop(actual_resp) = resp else {
        panic!("Expected TpuSenderResponse::TxDrop, got something {resp:?}");
    };
    assert!(matches!(
        actual_resp.drop_reason,
        TxDropReason::DisallowedByPeer
    ));
    assert_eq!(
        actual_resp.remote_peer_identity,
        rx_server_identity.pubkey()
    );

    // Give the driver loop a chance to evict the now-workerless connection from its active
    // connection map (see `orphan_connection_ttl` above), so the next transaction is forced
    // through a brand new connection attempt rather than reusing the dead connection object.
    tokio::time::sleep(Duration::from_millis(200)).await;

    // The gateway should still remember the remote peer address is throttled: a second
    // transaction should be dropped immediately with the same reason, without attempting a
    // new connection (which the test server above is not listening for anymore, and which
    // would otherwise take up to `connecting_timeout` to time out).
    let tx_sig_2 = Signature::new_unique();
    let txn_info_2 = TpuSenderTxnInfo::new(tx_sig_2);
    let txn_2 = TpuSenderTxn::from_owned(
        rx_server_identity.pubkey(),
        "helloworld2".as_bytes().to_vec(),
        Some(txn_info_2),
    );
    transaction_sink.send(txn_2).await.expect("send tx 2");

    let resp_2 = tokio::time::timeout(Duration::from_secs(1), callback_rx.recv())
        .await
        .expect("second tx should be dropped immediately, not retried")
        .expect("recv response");
    let TpuSenderResponse::TxDrop(mut actual_resp_2) = resp_2 else {
        panic!("Expected TpuSenderResponse::TxDrop, got something {resp_2:?}");
    };
    assert!(matches!(
        actual_resp_2.drop_reason,
        TxDropReason::DisallowedByPeer
    ));
    let (actual_txn_2, _curr_attempt) = actual_resp_2.dropped_tx_vec.pop_front().unwrap();
    let actual_sig_2 = actual_txn_2
        .info
        .as_ref()
        .unwrap()
        .downcast_ref::<Signature>()
        .copied()
        .expect("downcast_ref::<Signature>");
    assert_eq!(actual_sig_2, tx_sig_2);

    let _rx_server_endpoint = rx_server_handle.await.expect("server task");
}

#[tokio::test]
async fn it_should_update_gatway_identity() {
    let rx_server_addr = generate_random_local_addr();
    let rx_server_identity = Keypair::new();
    let gateway_config = TpuSenderConfig {
        max_connection_attempts: 1,
        ..Default::default()
    };
    let gateway_kp = Keypair::new();
    let stake_info_map = MockStakeInfoMap::constant([(gateway_kp.pubkey(), 1000)]);
    let fake_tpu_info_service =
        FakeLeaderTpuInfoService::from_iter([(rx_server_identity.pubkey(), rx_server_addr)]);

    let gateway_spawner = TpuSenderDriverSpawner {
        stake_info_map: Arc::new(stake_info_map.clone()),
        leader_tpu_info_service: Arc::new(fake_tpu_info_service.clone()),
        driver_tx_channel_capacity: 100,
    };

    let TpuSenderSessionContext {
        mut identity_updater,
        driver_tx_sink: transaction_sink,
        driver_join_handle: _,
    } = gateway_spawner.spawn(
        tpu_identity(&gateway_kp),
        gateway_config,
        Arc::new(StakeBasedEvictionStrategy::default()),
        Arc::new(IgnorantLeaderPredictor),
        Some(Nothing),
    );

    let (mut client_rx, _rx_server_handle) = MockedRemoteValidator::spawn(
        rx_server_identity.insecure_clone(),
        rx_server_addr,
        Default::default(),
    );

    let txn = TpuSenderTxn::from_owned(
        rx_server_identity.pubkey(),
        "helloworld".as_bytes().to_vec(),
        Some(TpuSenderTxnInfo::new(Signature::new_unique())),
    );
    transaction_sink.send(txn).await.expect("send tx");

    let spy_request1 = client_rx.recv().await.expect("recv");
    let actual_remote_key1 = spy_request1.from;
    assert_eq!(actual_remote_key1, gateway_kp.pubkey());

    let gateway_identity2 = Keypair::new();

    identity_updater
        .update_identity(tpu_identity(&gateway_identity2))
        .await
        .unwrap();

    let txn = TpuSenderTxn::from_owned(
        rx_server_identity.pubkey(),
        "helloworld".as_bytes().to_vec(),
        Some(TpuSenderTxnInfo::new(Signature::new_unique())),
    );
    transaction_sink.send(txn).await.expect("send tx");

    let spy_request2 = client_rx.recv().await.expect("recv");
    let actual_remote_key2 = spy_request2.from;
    assert_eq!(actual_remote_key2, gateway_identity2.pubkey());
    assert_ne!(actual_remote_key1, actual_remote_key2);
}

#[tokio::test]
async fn it_should_support_concurrent_remote_peer_connection() {
    let remote_validator_addr1 = generate_random_local_addr();
    let remote_validator_addr2 = generate_random_local_addr();
    let remote_validator_identity1 = Keypair::new();
    let remote_validator_identity2 = Keypair::new();
    let gateway_config = TpuSenderConfig {
        max_connection_attempts: 1,
        ..Default::default()
    };
    let gateway_kp = Keypair::new();
    let stake_info_map = MockStakeInfoMap::constant([(gateway_kp.pubkey(), 1000)]);
    let fake_tpu_info_service = FakeLeaderTpuInfoService::from_iter([
        (remote_validator_identity1.pubkey(), remote_validator_addr1),
        (remote_validator_identity2.pubkey(), remote_validator_addr2),
    ]);

    let gateway_spawner = TpuSenderDriverSpawner {
        stake_info_map: Arc::new(stake_info_map.clone()),
        leader_tpu_info_service: Arc::new(fake_tpu_info_service.clone()),
        driver_tx_channel_capacity: 100,
    };

    let TpuSenderSessionContext {
        identity_updater: _,
        driver_tx_sink: transaction_sink,
        driver_join_handle: _,
    } = gateway_spawner.spawn(
        tpu_identity(&gateway_kp),
        gateway_config,
        Arc::new(StakeBasedEvictionStrategy::default()),
        Arc::new(IgnorantLeaderPredictor),
        Some(Nothing),
    );

    let (validator_rx1, _) = MockedRemoteValidator::spawn(
        remote_validator_identity1.insecure_clone(),
        remote_validator_addr1,
        Default::default(),
    );

    let (validator_rx2, _) = MockedRemoteValidator::spawn(
        remote_validator_identity2.insecure_clone(),
        remote_validator_addr2,
        Default::default(),
    );

    let mut stream_map = StreamMap::new();

    stream_map.insert(
        remote_validator_identity1.pubkey(),
        ReceiverStream::new(validator_rx1),
    );

    stream_map.insert(
        remote_validator_identity2.pubkey(),
        ReceiverStream::new(validator_rx2),
    );

    let txn = TpuSenderTxn::from_owned(
        remote_validator_identity1.pubkey(),
        "helloworld".as_bytes().to_vec(),
        Some(TpuSenderTxnInfo::new(Signature::new_unique())),
    );
    // Send it to the first remote peer
    transaction_sink.send(txn).await.expect("send tx");

    // Send it to the second remote peer
    let txn2 = TpuSenderTxn::from_owned(
        remote_validator_identity2.pubkey(),
        "helloworld2".as_bytes().to_vec(),
        Some(TpuSenderTxnInfo::new(Signature::new_unique())),
    );
    transaction_sink.send(txn2).await.expect("send tx");

    let mut expected_remote_validators = vec![
        remote_validator_identity1.pubkey(),
        remote_validator_identity2.pubkey(),
    ];
    expected_remote_validators.sort_unstable();

    let actual_remote_validator1 = stream_map.next().await.expect("next").0;
    let actual_remote_validator2 = stream_map.next().await.expect("next").0;

    let mut actual_remote_validators = vec![actual_remote_validator1, actual_remote_validator2];
    actual_remote_validators.sort_unstable();

    assert_eq!(actual_remote_validators, expected_remote_validators,);
}

#[tokio::test]
async fn it_should_evict_connection() {
    let really_limited_port_range = find_available_port().expect("port");

    let remote_validator_addr1 = generate_random_local_addr();
    let remote_validator_addr2 = generate_random_local_addr();
    let remote_validator_identity1 = Keypair::new();
    let remote_validator_identity2 = Keypair::new();
    let gateway_config = TpuSenderConfig {
        max_connection_attempts: 1,
        max_concurrent_connection: 1, // LIMIT TO 1 CONCURRENT CONNECTION SHOULD TRIGGER CONNECTION EVICTION ON EACH NEW REMOTE DEST
        endpoint_port_range: (really_limited_port_range, really_limited_port_range + 3),
        num_endpoints: NonZero::new(1).unwrap(),
        max_local_port_binding_attempts: 1,
        ..Default::default()
    };
    let gateway_kp = Keypair::new();
    let stake_info_map = MockStakeInfoMap::constant([(gateway_kp.pubkey(), 1000)]);
    let fake_tpu_info_service = FakeLeaderTpuInfoService::from_iter([
        (remote_validator_identity1.pubkey(), remote_validator_addr1),
        (remote_validator_identity2.pubkey(), remote_validator_addr2),
    ]);

    let gateway_spawner = TpuSenderDriverSpawner {
        stake_info_map: Arc::new(stake_info_map.clone()),
        leader_tpu_info_service: Arc::new(fake_tpu_info_service.clone()),
        driver_tx_channel_capacity: 100,
    };

    let TpuSenderSessionContext {
        identity_updater: _,
        driver_tx_sink: transaction_sink,
        driver_join_handle: _,
    } = gateway_spawner.spawn(
        tpu_identity(&gateway_kp),
        gateway_config,
        Arc::new(StakeBasedEvictionStrategy::default()),
        Arc::new(IgnorantLeaderPredictor),
        Some(Nothing),
    );

    let (tx, mut validator_conn_spy1) = mpsc::channel(100);
    let notifier = MockValidatorNotifiers {
        connection_end_notify: Some(tx),
        ..Default::default()
    };
    let (validator_rx1, _) = MockedRemoteValidator::spawn(
        remote_validator_identity1.insecure_clone(),
        remote_validator_addr1,
        notifier,
    );

    let (tx, mut validator_conn_spy2) = mpsc::channel(100);
    let notifier = MockValidatorNotifiers {
        connection_end_notify: Some(tx),
        ..Default::default()
    };
    let (validator_rx2, _) = MockedRemoteValidator::spawn(
        remote_validator_identity2.insecure_clone(),
        remote_validator_addr2,
        notifier,
    );

    let mut stream_map = StreamMap::new();

    stream_map.insert(
        remote_validator_identity1.pubkey(),
        ReceiverStream::new(validator_rx1),
    );

    stream_map.insert(
        remote_validator_identity2.pubkey(),
        ReceiverStream::new(validator_rx2),
    );
    let txn = TpuSenderTxn::from_owned(
        remote_validator_identity1.pubkey(),
        "helloworld".as_bytes().to_vec(),
        Some(TpuSenderTxnInfo::new(Signature::new_unique())),
    );
    transaction_sink.send(txn).await.expect("send tx");
    tracing::trace!("Sent tx to remote_validator_identity1");
    let actual_remote_validator1 = stream_map.next().await.expect("next").0;

    tracing::trace!("Received tx from remote_validator_identity1");

    assert_eq!(
        actual_remote_validator1,
        remote_validator_identity1.pubkey()
    );

    // Now we send a tx to the second remote peer, this should evict the first connection
    let txn2 = TpuSenderTxn::from_owned(
        remote_validator_identity2.pubkey(),
        "helloworld2".as_bytes().to_vec(),
        Some(TpuSenderTxnInfo::new(Signature::new_unique())),
    );
    transaction_sink.send(txn2).await.expect("send tx");
    tracing::trace!("Sent tx to remote_validator_identity2");
    let conn_end = validator_conn_spy1.recv().await.expect("recv");
    tracing::trace!("Received connection end notification for remote_validator_identity1");

    assert!(conn_end.result.is_err(), "connection should be evicted");
    assert_eq!(conn_end.remote_pubkey, gateway_kp.pubkey());

    let actual_remote_validator2 = stream_map.next().await.expect("next").0;
    tracing::trace!("Received tx from remote_validator_identity2");
    assert_eq!(
        actual_remote_validator2,
        remote_validator_identity2.pubkey()
    );

    // Finally, send it back to the first remote peer, this should evict the second connection
    let txn3 = TpuSenderTxn::from_owned(
        remote_validator_identity1.pubkey(),
        "helloworld3".as_bytes().to_vec(),
        Some(TpuSenderTxnInfo::new(Signature::new_unique())),
    );
    transaction_sink.send(txn3).await.expect("send tx");
    tracing::trace!("Sent tx to remote_validator_identity1 again");
    let actual_remote_validator3 = stream_map.next().await.expect("next").0;
    tracing::trace!("Received tx from remote_validator_identity1 again");
    assert_eq!(
        actual_remote_validator3,
        remote_validator_identity1.pubkey()
    );

    // The second connection should be evicted
    let conn_end = validator_conn_spy2.recv().await.expect("recv");

    assert!(conn_end.result.is_err(), "connection should be evicted");
    assert_eq!(conn_end.remote_pubkey, gateway_kp.pubkey());
}

#[tokio::test]
async fn it_should_retry_tx_failed_to_be_sent_due_to_connection_lost() {
    let rx_server_addr = generate_random_local_addr();
    let rx_server_identity = Keypair::new();

    // Here's the challenge when testing network error with quinn:
    // Writing to a uni-stream returns success if the the write has been flushed to the internal quinn buffer,
    // not the actual wire.
    // Also, even if you write it to the wire, it does not guarantee that the remote peer has received it, if for example,
    // the remote peer closed the uni stream right after it opened it.
    // If we send a too little payload, even if the remote peer closed the uni stream, it will not trigger a connection lost,
    // because quinn will be so fast that it will send the payload before the remote peer closes the stream.
    let huge_payload = Bytes::from(vec![0u8; 1024 * 1024 * 100]); // 100MB payload
    let gateway_kp = Keypair::new();
    let stake_info_map = MockStakeInfoMap::constant([(gateway_kp.pubkey(), 1000)]);
    let fake_tpu_info_service =
        FakeLeaderTpuInfoService::from_iter([(rx_server_identity.pubkey(), rx_server_addr)]);

    let gateway_spawner = TpuSenderDriverSpawner {
        stake_info_map: Arc::new(stake_info_map.clone()),
        leader_tpu_info_service: Arc::new(fake_tpu_info_service.clone()),
        driver_tx_channel_capacity: 100,
    };
    const MAX_CONN_ATTEMPT: NonZeroUsize = NonZeroUsize::new(1).unwrap();
    let gateway_config = TpuSenderConfig {
        max_connection_attempts: 1,
        max_send_attempt: MAX_CONN_ATTEMPT,
        unsafe_allow_arbitrary_txn_size: true,
        ..Default::default()
    };
    let (rx_server_endpoint, _) = build_random_endpoint(rx_server_addr);

    let (callback_tx, mut callback_rx) = mpsc::unbounded_channel();
    let TpuSenderSessionContext {
        identity_updater: _,
        driver_tx_sink: transaction_sink,
        driver_join_handle: _,
    } = gateway_spawner.spawn(
        tpu_identity(&gateway_kp),
        gateway_config,
        Arc::new(StakeBasedEvictionStrategy::default()),
        Arc::new(IgnorantLeaderPredictor),
        Some(callback_tx),
    );

    let _rx_server_handle = tokio::spawn(async move {
        let connecting = rx_server_endpoint.accept().await.expect("accept");
        let conn = connecting.await.expect("quinn connection");
        loop {
            // Simulate a connection lost by dropping the connection
            let mut uni = conn.accept_uni().await.expect("accept uni");
            let _ = uni.stop(VarInt::from_u32(0));
            drop(uni);
        }
    });

    let tx_sig = Signature::new_unique();
    let txn = TpuSenderTxn::from_owned(
        rx_server_identity.pubkey(),
        huge_payload.clone(),
        Some(TpuSenderTxnInfo::new(tx_sig)),
    );
    transaction_sink.send(txn).await.expect("send tx");

    // This handle should return after MAX_CONN_ATTEMPT attempts
    tracing::trace!("Waiting for rx_server_handle to finish");
    // let _ = rx_server_handle.await;
    tracing::trace!("rx_server_handle finished");

    let resp = callback_rx.recv().await.expect("recv response");

    let TpuSenderResponse::TxFailed(actual_resp) = resp else {
        panic!("Expected TpuSenderResponse::TxSent");
    };

    assert_eq!(signature_from_txn_info(actual_resp.info), tx_sig);
}

#[tokio::test]
async fn it_should_refuse_txn_bigger_than_packet_data_size() {
    let rx_server_addr = generate_random_local_addr();
    let rx_server_identity = Keypair::new();

    let huge_payload = Bytes::from(vec![0u8; PACKET_DATA_SIZE + 1]);
    let gateway_kp = Keypair::new();
    let stake_info_map = MockStakeInfoMap::constant([(gateway_kp.pubkey(), 1000)]);
    let fake_tpu_info_service =
        FakeLeaderTpuInfoService::from_iter([(rx_server_identity.pubkey(), rx_server_addr)]);

    let gateway_spawner = TpuSenderDriverSpawner {
        stake_info_map: Arc::new(stake_info_map.clone()),
        leader_tpu_info_service: Arc::new(fake_tpu_info_service.clone()),
        driver_tx_channel_capacity: 100,
    };
    const MAX_CONN_ATTEMPT: NonZeroUsize = NonZeroUsize::new(1).unwrap();
    let gateway_config = TpuSenderConfig {
        max_connection_attempts: 1,
        max_send_attempt: MAX_CONN_ATTEMPT,
        ..Default::default()
    };
    let (rx_server_endpoint, _) = build_random_endpoint(rx_server_addr);

    let (callback_tx, mut callback_rx) = mpsc::unbounded_channel();
    let TpuSenderSessionContext {
        identity_updater: _,
        driver_tx_sink: transaction_sink,
        driver_join_handle: _,
    } = gateway_spawner.spawn(
        tpu_identity(&gateway_kp),
        gateway_config,
        Arc::new(StakeBasedEvictionStrategy::default()),
        Arc::new(IgnorantLeaderPredictor),
        Some(callback_tx),
    );

    let _rx_server_handle = tokio::spawn(async move {
        let connecting = rx_server_endpoint.accept().await.expect("accept");
        let conn = connecting.await.expect("quinn connection");
        loop {
            // Simulate a connection lost by dropping the connection
            let mut uni = conn.accept_uni().await.expect("accept uni");
            let _ = uni.stop(VarInt::from_u32(0));
            drop(uni);
        }
    });

    let tx_sig = Signature::new_unique();
    let txn = TpuSenderTxn::from_owned(
        rx_server_identity.pubkey(),
        huge_payload.clone(),
        Some(TpuSenderTxnInfo::new(tx_sig)),
    );
    transaction_sink.send(txn).await.expect("send tx");

    // This handle should return after MAX_CONN_ATTEMPT attempts
    tracing::trace!("Waiting for rx_server_handle to finish");
    // let _ = rx_server_handle.await;
    tracing::trace!("rx_server_handle finished");

    let resp = callback_rx.recv().await.expect("recv response");

    let TpuSenderResponse::TxDrop(actual_resp) = resp else {
        panic!("Expected TpuSenderResponse::TxDrop");
    };

    assert!(matches!(
        actual_resp.drop_reason,
        TxDropReason::InvalidPacketSize
    ));
}

#[tokio::test]
async fn it_should_detect_remote_peer_address_change() {
    let rx_server_addr = generate_random_local_addr();
    let rx_server_identity = Keypair::new();

    let gateway_kp = Keypair::new();
    let stake_info_map = MockStakeInfoMap::constant([(gateway_kp.pubkey(), 1000)]);
    let fake_tpu_info_service =
        FakeLeaderTpuInfoService::from_iter([(rx_server_identity.pubkey(), rx_server_addr)]);

    let gateway_spawner = TpuSenderDriverSpawner {
        stake_info_map: Arc::new(stake_info_map.clone()),
        leader_tpu_info_service: Arc::new(fake_tpu_info_service.clone()),
        driver_tx_channel_capacity: 100,
    };

    let gateway_config = TpuSenderConfig {
        // Keep it small so test runs fast.
        remote_peer_addr_watch_interval: Duration::from_millis(10),
        ..Default::default()
    };

    let (callback_tx, mut callback_rx) = mpsc::unbounded_channel();
    let TpuSenderSessionContext {
        identity_updater: _,
        driver_tx_sink: transaction_sink,
        driver_join_handle: _,
    } = gateway_spawner.spawn(
        tpu_identity(&gateway_kp),
        gateway_config,
        Arc::new(StakeBasedEvictionStrategy::default()),
        Arc::new(IgnorantLeaderPredictor),
        Some(callback_tx),
    );

    let (tx, mut conn_spy_rx1) = mpsc::channel(100);
    let notifier = MockValidatorNotifiers {
        connection_end_notify: Some(tx),
        ..Default::default()
    };
    let (mut client_rx1, _rx_server_handle) = MockedRemoteValidator::spawn(
        rx_server_identity.insecure_clone(),
        rx_server_addr,
        notifier,
    );
    let tx_sig = Signature::new_unique();
    let txn = TpuSenderTxn::from_owned(
        rx_server_identity.pubkey(),
        "helloworld".as_bytes().to_vec(),
        Some(TpuSenderTxnInfo::new(tx_sig)),
    );
    transaction_sink.send(txn).await.expect("send tx");

    let _ = client_rx1.recv().await.expect("recv");

    let TpuSenderResponse::TxSent(actual_resp) = callback_rx.recv().await.expect("recv response")
    else {
        panic!("Expected TpuSenderResponse::TxSent, got something else");
    };

    assert_eq!(signature_from_txn_info(actual_resp.info), tx_sig);

    // Now we change the remote peer address
    let new_rx_server_addr = generate_random_local_addr();
    // keep the same pubkey, but change the address
    let (mut client_rx2, _) = MockedRemoteValidator::spawn(
        rx_server_identity.insecure_clone(),
        new_rx_server_addr,
        Default::default(),
    );

    fake_tpu_info_service.update_addr(rx_server_identity.pubkey(), new_rx_server_addr);

    tracing::trace!("Updated remote peer address in the TPU info service");
    // rx_server_handle2.await.expect("rx server handle");
    // Wait for the connection to be evicted
    let conn_ended = conn_spy_rx1.recv().await.expect("recv");
    assert!(conn_ended.result.is_err(), "connection should be evicted");
    // Send a new transaction to the new address
    let tx_sig2 = Signature::new_unique();
    let txn2 = TpuSenderTxn::from_owned(
        rx_server_identity.pubkey(),
        "helloworld2".as_bytes().to_vec(),
        Some(TpuSenderTxnInfo::new(tx_sig2)),
    );
    transaction_sink.send(txn2).await.expect("send tx");

    let _ = client_rx2.recv().await.expect("recv");
    let TpuSenderResponse::TxSent(actual_resp) = callback_rx.recv().await.expect("recv response")
    else {
        panic!("Expected TpuSenderResponse::TxSent, got something else");
    };
    assert_eq!(signature_from_txn_info(actual_resp.info), tx_sig2);
}

#[tokio::test]
async fn it_should_preemptively_connect_to_upcoming_leader_using_leader_predictions() {
    let gateway_kp = Keypair::new();
    let stake_info_map = MockStakeInfoMap::constant([(gateway_kp.pubkey(), 1000)]);
    let mut validator_rx_vec = vec![];
    let mut validator_conn_ending_rx_vec = vec![];
    let mut validator_conn_establ_rx_vec = vec![];
    let mut validators_kp_vec = vec![];
    let mut validators_addr_vec = vec![];
    const NUM_VALIDATORS: usize = 3;

    // We spawn NUM_VALIDATORS remote validators, each with its own address and identity.
    for _ in 0..NUM_VALIDATORS {
        let remote_validator_addr = generate_random_local_addr();
        let remote_validator_identity = Keypair::new();
        validators_kp_vec.push(remote_validator_identity.insecure_clone());
        validators_addr_vec.push(remote_validator_addr);
        let (tx, rx) = mpsc::channel(100);
        let (tx_establish, rx_establish) = mpsc::channel(100);
        let notifier = MockValidatorNotifiers {
            connection_end_notify: Some(tx),
            connection_established_notify: Some(tx_establish),
        };
        let (validator_rx, _) = MockedRemoteValidator::spawn(
            remote_validator_identity.insecure_clone(),
            remote_validator_addr,
            notifier,
        );
        validator_rx_vec.push(validator_rx);
        validator_conn_ending_rx_vec.push(rx);
        validator_conn_establ_rx_vec.push(rx_establish);
    }

    let kp_to_addr_pairs = validators_kp_vec
        .iter()
        .zip(validators_addr_vec.iter())
        .map(|(kp, addr)| (kp.pubkey(), *addr))
        .collect::<Vec<_>>();

    let fake_tpu_info_service = FakeLeaderTpuInfoService::from_iter(kp_to_addr_pairs);

    let driver_spawner = TpuSenderDriverSpawner {
        stake_info_map: Arc::new(stake_info_map.clone()),
        leader_tpu_info_service: Arc::new(fake_tpu_info_service.clone()),
        driver_tx_channel_capacity: 100,
    };

    let gateway_config = TpuSenderConfig {
        // Keep it small so test runs fast.
        remote_peer_addr_watch_interval: Duration::from_millis(10),
        // Set the lookahead to the number of validators we have
        leader_prediction_lookahead: Some(NonZeroUsize::new(NUM_VALIDATORS).unwrap()),
        ..Default::default()
    };

    struct FakeLeaderPredictor {
        validators: Vec<Pubkey>,
        calls: Arc<RwLock<usize>>,
    }

    impl UpcomingLeaderPredictor for FakeLeaderPredictor {
        fn try_predict_next_n_leaders(&self, n: usize) -> Vec<Pubkey> {
            {
                let mut calls = self.calls.write().expect("write lock");
                *calls += 1;
            }
            self.validators
                .iter()
                .cycle()
                .take(n)
                .cloned()
                .collect::<Vec<_>>()
        }
    }

    impl FakeLeaderPredictor {
        fn get_calls(&self) -> usize {
            let calls = self.calls.read().expect("read lock");
            *calls
        }
    }

    let fake_predictor = Arc::new(FakeLeaderPredictor {
        validators: validators_kp_vec.iter().map(|kp| kp.pubkey()).collect(),
        calls: Arc::new(RwLock::new(0)),
    });

    let TpuSenderSessionContext {
        identity_updater: _,
        driver_tx_sink: transaction_sink,
        driver_join_handle: _,
    } = driver_spawner.spawn(
        tpu_identity(&gateway_kp),
        gateway_config,
        Arc::new(StakeBasedEvictionStrategy::default()),
        Arc::clone(&fake_predictor) as Arc<dyn UpcomingLeaderPredictor + Send + Sync>,
        Some(Nothing),
    );

    // Since we provided a predictor strategy and a lookahead, the gateway should preemptively connect to the upcoming leaders.
    let mut validator_to_conn_id_map = HashMap::new();
    for (i, rx) in validator_conn_establ_rx_vec.iter_mut().enumerate() {
        let res = rx.recv().await.expect("recv connection end");
        let validator_pk = validators_kp_vec[i].pubkey();
        assert_eq!(res.remote_pubkey, gateway_kp.pubkey());
        validator_to_conn_id_map.insert(validator_pk, res.connection_id);
    }

    // Now send a transaction to each of the validators, this should reuse the connections established by the predictor.
    // Using each validator_rx receiver half, we will be notified on transaction reception with the connection id used.
    // We should see it reuses the same connection id for each validator, previously set in `validator_to_conn_id_map`.

    for (i, validator_rx) in validator_rx_vec.iter_mut().enumerate() {
        let tx_sig = Signature::new_unique();
        let txn = TpuSenderTxn::from_owned(
            validators_kp_vec[i].pubkey(),
            format!("helloworld{i}").as_bytes().to_vec(),
            Some(TpuSenderTxnInfo::new(tx_sig)),
        );
        transaction_sink.send(txn).await.expect("send tx");

        let spy_request = validator_rx.recv().await.expect("recv");
        assert_eq!(spy_request.from, gateway_kp.pubkey());
        assert_eq!(
            spy_request.connection_id,
            validator_to_conn_id_map[&validators_kp_vec[i].pubkey()]
        );
    }

    assert!(fake_predictor.get_calls() >= 1);
}

#[tokio::test]
async fn it_should_support_multiplexed_connection() {
    // Multiple remote peer validators may share the same socket address.
    // This test ensures that the gateway can handle such a scenario by
    // ensuring that transactions sent to different remote peers sharing the same connection

    // NOTE: IF YOU WANT TO SEND TRANSACTION TO DIFFERENT REMOTE_PEER_IDENTITY,
    // YOU MUST REGISTER IN FAKE_TPU_INFO_SERVICE, SO IS IN THE MOCKED STAKE INFO MAP
    let rx_server_addr1 = generate_random_local_addr();
    let rx_server_addr2 = generate_random_local_addr();
    let shared_cert_identity1 = Keypair::new();
    let shared_cert_identity2 = Keypair::new();
    let remote_peer_identity1 = Keypair::new();
    let remote_peer_identity2 = Keypair::new();
    let remote_peer_identity3 = Keypair::new();

    let tpu_sender_identity = Keypair::new();
    let stake_info_map = MockStakeInfoMap::constant([
        (remote_peer_identity1.pubkey(), 1000),
        (remote_peer_identity2.pubkey(), 1000),
        (remote_peer_identity3.pubkey(), 1000),
    ]);

    // Make the two remote peers share the same address
    let fake_tpu_info_service = FakeLeaderTpuInfoService::from_iter([
        (remote_peer_identity1.pubkey(), rx_server_addr1),
        (remote_peer_identity2.pubkey(), rx_server_addr1),
        (remote_peer_identity3.pubkey(), rx_server_addr2),
    ]);

    let tpu_sender_spawner = TpuSenderDriverSpawner {
        stake_info_map: Arc::new(stake_info_map.clone()),
        leader_tpu_info_service: Arc::new(fake_tpu_info_service.clone()),
        driver_tx_channel_capacity: 100,
    };

    let (callback_tx, mut callback_rx) = mpsc::unbounded_channel();

    let tpu_sender_config = TpuSenderConfig {
        max_concurrent_connection: 1, // Force to test edge-case of multiplexed connection over a single connection
        ..Default::default()
    };

    #[derive(Default)]
    struct SpyEvictionStrategy {
        calls: Arc<RwLock<usize>>,
        wrapped: StakeBasedEvictionStrategy,
    }
    impl Clone for SpyEvictionStrategy {
        fn clone(&self) -> Self {
            Self {
                calls: Arc::clone(&self.calls),
                wrapped: StakeBasedEvictionStrategy::default(),
            }
        }
    }

    impl ConnectionEvictionStrategy for SpyEvictionStrategy {
        fn plan_eviction(
            &self,
            now: Instant,
            ss_identies: &StakeSortedPeerSet,
            usage_table: &HashMap<Pubkey, Instant>,
            evicting_masq: &HashSet<Pubkey>,
            plan_ahead_size: usize,
        ) -> Vec<Pubkey> {
            let mut guard = self.calls.write().expect("write lock");
            *guard += 1;
            drop(guard);
            self.wrapped.plan_eviction(
                now,
                ss_identies,
                usage_table,
                evicting_masq,
                plan_ahead_size,
            )
        }
    }

    let spy_eviction_strategy = SpyEvictionStrategy::default();
    let TpuSenderSessionContext {
        mut identity_updater,
        driver_tx_sink: transaction_sink,
        driver_join_handle: _,
    } = tpu_sender_spawner.spawn(
        tpu_identity(&tpu_sender_identity),
        tpu_sender_config,
        Arc::new(spy_eviction_strategy.clone()),
        Arc::new(IgnorantLeaderPredictor),
        Some(callback_tx),
    );

    const MAX_TX: u64 = 5;

    let (mut mocked_remote_validator_spy_rx1, _rx_server_handle) = MockedRemoteValidator::spawn(
        shared_cert_identity1.insecure_clone(),
        rx_server_addr1,
        Default::default(),
    );

    let (mut mocked_remote_validator_spy_rx2, _rx_server_handle2) = MockedRemoteValidator::spawn(
        shared_cert_identity2.insecure_clone(),
        rx_server_addr2,
        Default::default(),
    );

    let mut tx_sig_vec = (0..MAX_TX)
        .map(|_| Signature::new_unique())
        .collect::<Vec<_>>();
    tx_sig_vec.sort_unstable();

    let remote_validator_pubkey_vec = [
        remote_peer_identity1.pubkey(),
        remote_peer_identity2.pubkey(),
    ];
    for (i, tx_sig) in tx_sig_vec.iter().enumerate() {
        let remote_peer_identity = remote_validator_pubkey_vec
            .get(i % remote_validator_pubkey_vec.len())
            .cloned()
            .unwrap();
        let txn = TpuSenderTxn::from_owned(
            remote_peer_identity,
            tx_sig.to_string().as_bytes().to_vec(),
            Some(TpuSenderTxnInfo::new(*tx_sig)),
        );
        tracing::trace!("sending tx {i} {tx_sig}");
        transaction_sink.send(txn).await.expect("send tx");
    }

    let mut actual_tx_send = vec![];
    let mut actual_spy_req = vec![];
    let mut connection_id_set1 = HashSet::new();
    for i in 0..MAX_TX {
        tracing::trace!("Waiting for tx response {i}");
        let TpuSenderResponse::TxSent(actual_resp) =
            callback_rx.recv().await.expect("recv response")
        else {
            panic!("Expected TpuSenderResponse::TxSent, got something else");
        };
        tracing::trace!(
            "received tx response {i} -- {}",
            signature_from_txn_info(actual_resp.info)
        );
        actual_tx_send.push(actual_resp);
        let spy_request = mocked_remote_validator_spy_rx1.recv().await.expect("recv");
        connection_id_set1.insert(spy_request.connection_id);
        let data = String::from_utf8_lossy(&spy_request.data);
        let sig = Signature::from_str(&data).expect("parse signature");
        actual_spy_req.push(sig);
    }

    assert!(
        connection_id_set1.len() == 1,
        "Expected all tx to use the same connection id"
    );

    actual_tx_send.sort_by_key(|resp| signature_from_txn_info(resp.info));
    actual_spy_req.sort_unstable();

    for i in 0..MAX_TX {
        let expected_remote_peer = remote_validator_pubkey_vec
            .get(i as usize % remote_validator_pubkey_vec.len())
            .cloned()
            .unwrap();
        let actual_resp = &actual_tx_send[i as usize];
        assert_eq!(
            signature_from_txn_info(actual_resp.info),
            tx_sig_vec[i as usize]
        );

        assert_eq!(actual_spy_req[i as usize], tx_sig_vec[i as usize]);
        assert_eq!(actual_resp.remote_peer_identity, expected_remote_peer,);
    }

    // Test updating the TPU identity still works
    tracing::trace!("Testing identity update on multiplexed connection");
    let tpu_sender_identity2 = Keypair::new();

    identity_updater
        .update_identity(tpu_identity(&tpu_sender_identity2))
        .await
        .unwrap();

    let txn_remote_peer1 = TpuSenderTxn::from_owned(
        remote_peer_identity1.pubkey(),
        "helloworld1".as_bytes().to_vec(),
        Some(TpuSenderTxnInfo::new(Signature::new_unique())),
    );
    let txn_remote_peer2 = TpuSenderTxn::from_owned(
        remote_peer_identity2.pubkey(),
        "helloworld2".as_bytes().to_vec(),
        Some(TpuSenderTxnInfo::new(Signature::new_unique())),
    );
    transaction_sink
        .send(txn_remote_peer1)
        .await
        .expect("send tx");
    transaction_sink
        .send(txn_remote_peer2)
        .await
        .expect("send tx");

    let spy_request1 = mocked_remote_validator_spy_rx1.recv().await.expect("recv");
    let spy_request2 = mocked_remote_validator_spy_rx1.recv().await.expect("recv");

    let mut actual_spy_data_collected = [
        String::from_utf8(spy_request1.data.clone()).expect("utf8"),
        String::from_utf8(spy_request2.data.clone()).expect("utf8"),
    ];
    actual_spy_data_collected.sort_unstable();

    assert_ne!(
        spy_request1.connection_id,
        connection_id_set1.iter().next().unwrap().to_owned(),
        "Connection id should change after identity update"
    );
    assert_eq!(
        spy_request1.connection_id, spy_request2.connection_id,
        "Should use the same connection id for both remote peers sharing the same address"
    );
    assert_eq!(spy_request1.from, tpu_sender_identity2.pubkey());
    assert_eq!(spy_request2.from, tpu_sender_identity2.pubkey());

    assert_eq!(actual_spy_data_collected[0], "helloworld1");
    assert_eq!(actual_spy_data_collected[1], "helloworld2");

    // Test eviction still works -- the connection
    tracing::trace!("Testing eviction on multiplexed connection");

    let txn_sig = Signature::new_unique();
    let txn_remote_peer3 = TpuSenderTxn::from_owned(
        remote_peer_identity3.pubkey(),
        "helloworld3".as_bytes().to_vec(),
        Some(TpuSenderTxnInfo::new(txn_sig)),
    );
    transaction_sink
        .send(txn_remote_peer3)
        .await
        .expect("send tx");
    tracing::trace!("Sent txn {txn_sig} to remote peer 3");
    let actual = mocked_remote_validator_spy_rx2.recv().await.unwrap();
    let data = String::from_utf8_lossy(&actual.data);
    assert_eq!(data, "helloworld3");
    assert_eq!(actual.from, tpu_sender_identity2.pubkey());
    assert_eq!(
        spy_eviction_strategy.calls.read().unwrap().clone(),
        1,
        "Eviction strategy should be called at least once"
    );
}

fn spawn_connection_closing_server(
    endpoint: quinn::Endpoint,
    close_after_txns: usize,
    close_trigger: Option<tokio::sync::oneshot::Receiver<()>>,
) -> (
    mpsc::UnboundedReceiver<(usize, Vec<u8>)>,
    tokio::sync::oneshot::Receiver<()>,
) {
    // agave's TPU closes a connection over the peer's limit with `ApplicationClose(4, "too_many")`.
    let (txn_tx, txn_rx) = mpsc::unbounded_channel();
    let (closed_tx, closed_rx) = tokio::sync::oneshot::channel();
    tokio::spawn(async move {
        let conn = endpoint
            .accept()
            .await
            .expect("accept")
            .await
            .expect("quinn connection");
        for _ in 0..close_after_txns {
            let mut rx = conn.accept_uni().await.expect("accept uni");
            let data = rx.read_to_end(PACKET_DATA_SIZE).await.expect("read");
            let _ = txn_tx.send((0, data));
        }
        if let Some(close_trigger) = close_trigger {
            close_trigger.await.expect("close trigger");
        }
        conn.close(VarInt::from_u32(4), b"too_many");
        let _ = closed_tx.send(());
        let mut connection_index = 0;
        while let Some(incoming) = endpoint.accept().await {
            let Ok(conn) = incoming.await else {
                continue;
            };
            connection_index += 1;
            let txn_tx = txn_tx.clone();
            tokio::spawn(async move {
                while let Ok(mut rx) = conn.accept_uni().await {
                    let Ok(data) = rx.read_to_end(PACKET_DATA_SIZE).await else {
                        break;
                    };
                    let _ = txn_tx.send((connection_index, data));
                }
            });
        }
    });
    (txn_rx, closed_rx)
}

async fn expect_tx_sent(
    callback_rx: &mut mpsc::UnboundedReceiver<TpuSenderResponse>,
) -> TpuSenderTxnInfo {
    let resp = tokio::time::timeout(Duration::from_secs(10), callback_rx.recv())
        .await
        .expect("response within 10s")
        .expect("driver still running");
    let TpuSenderResponse::TxSent(sent) = resp else {
        panic!("Expected TpuSenderResponse::TxSent, got {resp:?}");
    };
    sent.info.expect("txn info")
}

#[tokio::test]
async fn it_should_reconnect_after_remote_peer_closed_the_connection() {
    let rx_server_addr = generate_random_local_addr();
    let rx_server_identity = Keypair::new();

    let gateway_kp = Keypair::new();
    let stake_info_map = MockStakeInfoMap::constant([(gateway_kp.pubkey(), 1000)]);
    let fake_tpu_info_service =
        FakeLeaderTpuInfoService::from_iter([(rx_server_identity.pubkey(), rx_server_addr)]);

    let gateway_spawner = TpuSenderDriverSpawner {
        stake_info_map: Arc::new(stake_info_map.clone()),
        leader_tpu_info_service: Arc::new(fake_tpu_info_service.clone()),
        driver_tx_channel_capacity: 100,
    };
    let gateway_config = TpuSenderConfig {
        max_send_attempt: NonZeroUsize::new(2).unwrap(),
        orphan_connection_ttl: Duration::from_secs(60),
        ..Default::default()
    };
    let rx_server_endpoint = build_validator_quic_tpu_endpoint(&rx_server_identity, rx_server_addr);
    let (mut server_txn_rx, first_conn_closed_rx) =
        spawn_connection_closing_server(rx_server_endpoint, 1, None);

    let (callback_tx, mut callback_rx) = mpsc::unbounded_channel();
    let TpuSenderSessionContext {
        identity_updater: _,
        driver_tx_sink: transaction_sink,
        driver_join_handle: _,
    } = gateway_spawner.spawn(
        tpu_identity(&gateway_kp),
        gateway_config,
        Arc::new(StakeBasedEvictionStrategy::default()),
        Arc::new(IgnorantLeaderPredictor),
        Some(callback_tx),
    );

    let tx1_sig = Signature::new_unique();
    transaction_sink
        .send(TpuSenderTxn::from_owned(
            rx_server_identity.pubkey(),
            b"tx1".to_vec(),
            Some(TpuSenderTxnInfo::new(tx1_sig)),
        ))
        .await
        .expect("send tx1");
    assert_eq!(
        signature_from_txn_info(Some(expect_tx_sent(&mut callback_rx).await)),
        tx1_sig
    );
    first_conn_closed_rx
        .await
        .expect("server closed the first connection");
    tokio::time::sleep(Duration::from_millis(500)).await;

    let tx2_sig = Signature::new_unique();
    transaction_sink
        .send(TpuSenderTxn::from_owned(
            rx_server_identity.pubkey(),
            b"tx2".to_vec(),
            Some(TpuSenderTxnInfo::new(tx2_sig)),
        ))
        .await
        .expect("send tx2");
    assert_eq!(
        signature_from_txn_info(Some(expect_tx_sent(&mut callback_rx).await)),
        tx2_sig
    );

    let mut received = vec![];
    while received.len() < 2 {
        let txn = tokio::time::timeout(Duration::from_secs(10), server_txn_rx.recv())
            .await
            .expect("server received the transaction")
            .expect("server running");
        received.push(txn);
    }
    assert_eq!(received[0], (0, b"tx1".to_vec()));
    assert_eq!(
        received[1],
        (1, b"tx2".to_vec()),
        "tx2 must arrive on a new connection"
    );
}

#[tokio::test]
async fn it_should_reconnect_multiplexed_peers_after_the_shared_connection_closed() {
    let rx_server_addr = generate_random_local_addr();
    let shared_cert_identity = Keypair::new();
    let remote_peer_identity1 = Keypair::new();
    let remote_peer_identity2 = Keypair::new();

    let gateway_kp = Keypair::new();
    let stake_info_map = MockStakeInfoMap::constant([
        (gateway_kp.pubkey(), 1000),
        (remote_peer_identity1.pubkey(), 1000),
        (remote_peer_identity2.pubkey(), 1000),
    ]);
    let fake_tpu_info_service = FakeLeaderTpuInfoService::from_iter([
        (remote_peer_identity1.pubkey(), rx_server_addr),
        (remote_peer_identity2.pubkey(), rx_server_addr),
    ]);

    let gateway_spawner = TpuSenderDriverSpawner {
        stake_info_map: Arc::new(stake_info_map.clone()),
        leader_tpu_info_service: Arc::new(fake_tpu_info_service.clone()),
        driver_tx_channel_capacity: 100,
    };
    let gateway_config = TpuSenderConfig {
        max_send_attempt: NonZeroUsize::new(2).unwrap(),
        orphan_connection_ttl: Duration::from_secs(60),
        ..Default::default()
    };
    let rx_server_endpoint =
        build_validator_quic_tpu_endpoint(&shared_cert_identity, rx_server_addr);
    let (mut server_txn_rx, first_conn_closed_rx) =
        spawn_connection_closing_server(rx_server_endpoint, 2, None);

    let (callback_tx, mut callback_rx) = mpsc::unbounded_channel();
    let TpuSenderSessionContext {
        identity_updater: _,
        driver_tx_sink: transaction_sink,
        driver_join_handle: _,
    } = gateway_spawner.spawn(
        tpu_identity(&gateway_kp),
        gateway_config,
        Arc::new(StakeBasedEvictionStrategy::default()),
        Arc::new(IgnorantLeaderPredictor),
        Some(callback_tx),
    );

    let peers = [
        remote_peer_identity1.pubkey(),
        remote_peer_identity2.pubkey(),
    ];
    for (peer, payload) in peers.iter().zip([b"a1", b"a2"]) {
        transaction_sink
            .send(TpuSenderTxn::from_owned(
                *peer,
                payload.to_vec(),
                Some(TpuSenderTxnInfo::new(Signature::new_unique())),
            ))
            .await
            .expect("send");
    }
    for _ in 0..2 {
        expect_tx_sent(&mut callback_rx).await;
    }
    first_conn_closed_rx
        .await
        .expect("server closed the shared connection");
    tokio::time::sleep(Duration::from_millis(500)).await;

    for (peer, payload) in peers.iter().zip([b"b1", b"b2"]) {
        transaction_sink
            .send(TpuSenderTxn::from_owned(
                *peer,
                payload.to_vec(),
                Some(TpuSenderTxnInfo::new(Signature::new_unique())),
            ))
            .await
            .expect("send");
    }
    for _ in 0..2 {
        expect_tx_sent(&mut callback_rx).await;
    }

    let mut after_close = vec![];
    while after_close.len() < 2 {
        let (connection_index, data) =
            tokio::time::timeout(Duration::from_secs(10), server_txn_rx.recv())
                .await
                .expect("server received the transaction")
                .expect("server running");
        if connection_index > 0 {
            after_close.push(data);
        }
    }
    after_close.sort_unstable();
    assert_eq!(after_close, vec![b"b1".to_vec(), b"b2".to_vec()]);
}

#[tokio::test]
async fn it_should_not_reuse_an_idle_connection_the_peer_closed() {
    let rx_server_addr = generate_random_local_addr();
    let rx_server_identity = Keypair::new();

    let gateway_kp = Keypair::new();
    let stake_info_map = MockStakeInfoMap::constant([(gateway_kp.pubkey(), 1000)]);
    let fake_tpu_info_service =
        FakeLeaderTpuInfoService::from_iter([(rx_server_identity.pubkey(), rx_server_addr)]);

    let gateway_spawner = TpuSenderDriverSpawner {
        stake_info_map: Arc::new(stake_info_map.clone()),
        leader_tpu_info_service: Arc::new(fake_tpu_info_service.clone()),
        driver_tx_channel_capacity: 100,
    };
    let gateway_config = TpuSenderConfig {
        max_send_attempt: NonZeroUsize::new(1).unwrap(),
        orphan_connection_ttl: Duration::from_secs(120),
        ..Default::default()
    };
    let rx_server_endpoint = build_validator_quic_tpu_endpoint(&rx_server_identity, rx_server_addr);
    let (close_trigger_tx, close_trigger_rx) = tokio::sync::oneshot::channel();
    let (mut server_txn_rx, first_conn_closed_rx) =
        spawn_connection_closing_server(rx_server_endpoint, 1, Some(close_trigger_rx));

    let (callback_tx, mut callback_rx) = mpsc::unbounded_channel();
    let TpuSenderSessionContext {
        identity_updater: _,
        driver_tx_sink: transaction_sink,
        driver_join_handle: _,
    } = gateway_spawner.spawn(
        tpu_identity(&gateway_kp),
        gateway_config,
        Arc::new(StakeBasedEvictionStrategy::default()),
        Arc::new(IgnorantLeaderPredictor),
        Some(callback_tx),
    );

    transaction_sink
        .send(TpuSenderTxn::from_owned(
            rx_server_identity.pubkey(),
            b"tx1".to_vec(),
            Some(TpuSenderTxnInfo::new(Signature::new_unique())),
        ))
        .await
        .expect("send tx1");
    expect_tx_sent(&mut callback_rx).await;

    tokio::time::sleep(Duration::from_secs(12)).await;
    close_trigger_tx.send(()).expect("trigger close");
    first_conn_closed_rx
        .await
        .expect("server closed the idle connection");
    tokio::time::sleep(Duration::from_millis(500)).await;

    let tx2_sig = Signature::new_unique();
    transaction_sink
        .send(TpuSenderTxn::from_owned(
            rx_server_identity.pubkey(),
            b"tx2".to_vec(),
            Some(TpuSenderTxnInfo::new(tx2_sig)),
        ))
        .await
        .expect("send tx2");
    assert_eq!(
        signature_from_txn_info(Some(expect_tx_sent(&mut callback_rx).await)),
        tx2_sig
    );

    let mut received = vec![];
    while received.len() < 2 {
        let txn = tokio::time::timeout(Duration::from_secs(10), server_txn_rx.recv())
            .await
            .expect("server received the transaction")
            .expect("server running");
        received.push(txn);
    }
    assert_eq!(
        received[1],
        (1, b"tx2".to_vec()),
        "tx2 must arrive on a new connection"
    );
}

fn build_agave_like_server_endpoint(kp: &Keypair, addr: SocketAddr) -> quinn::Endpoint {
    let (cert, priv_key) = solana_tls_utils::new_dummy_x509_certificate(kp);
    let mut crypto = rustls::ServerConfig::builder_with_provider(Arc::new(
        yellowstone_jet_tpu_client::core::crypto_provider(),
    ))
    .with_safe_default_protocol_versions()
    .expect("server config build")
    .with_client_cert_verifier(solana_tls_utils::SkipClientVerification::new())
    .with_single_cert(vec![cert], priv_key)
    .expect("quinn server config");
    crypto.alpn_protocols = vec![yellowstone_jet_tpu_client::core::ALPN_TPU_PROTOCOL_ID.to_vec()];
    let quic_server_config =
        quinn::crypto::rustls::QuicServerConfig::try_from(crypto).expect("quic server config");
    let mut config = quinn::ServerConfig::with_crypto(Arc::new(quic_server_config));
    let mut transport = quinn::TransportConfig::default();
    // agave: "disable uni_streams until handshake is complete"
    transport.max_concurrent_uni_streams(0u32.into());
    transport.max_concurrent_bidi_streams(0u32.into());
    config.transport_config(Arc::new(transport));
    quinn::Endpoint::server(config, addr).expect("quinn server endpoint")
}

/// Refuses the first `reject_first` connections with `too_many` right after the handshake, as
/// agave does over the per-peer limit, then admits the rest and grants them stream credit.
fn spawn_agave_like_server(
    endpoint: quinn::Endpoint,
    reject_first: usize,
) -> mpsc::UnboundedReceiver<(usize, Vec<u8>)> {
    let (txn_tx, txn_rx) = mpsc::unbounded_channel();
    tokio::spawn(async move {
        let mut connection_index = 0;
        while let Some(incoming) = endpoint.accept().await {
            let Ok(conn) = incoming.await else { continue };
            let this_connection_index = connection_index;
            connection_index += 1;
            if this_connection_index < reject_first {
                conn.close(VarInt::from_u32(4), b"too_many");
                continue;
            }
            conn.set_max_concurrent_uni_streams(VarInt::from_u32(128));
            let txn_tx = txn_tx.clone();
            tokio::spawn(async move {
                while let Ok(mut rx) = conn.accept_uni().await {
                    let Ok(data) = rx.read_to_end(PACKET_DATA_SIZE).await else {
                        break;
                    };
                    let _ = txn_tx.send((this_connection_index, data));
                }
            });
        }
    });
    txn_rx
}

#[tokio::test]
async fn it_should_reconnect_after_agave_refused_the_new_connection_with_too_many() {
    let rx_server_addr = generate_random_local_addr();
    let rx_server_identity = Keypair::new();
    let gateway_kp = Keypair::new();
    let stake_info_map = MockStakeInfoMap::constant([(gateway_kp.pubkey(), 1000)]);
    let fake_tpu_info_service =
        FakeLeaderTpuInfoService::from_iter([(rx_server_identity.pubkey(), rx_server_addr)]);
    let gateway_spawner = TpuSenderDriverSpawner {
        stake_info_map: Arc::new(stake_info_map),
        leader_tpu_info_service: Arc::new(fake_tpu_info_service),
        driver_tx_channel_capacity: 100,
    };
    let gateway_config = TpuSenderConfig {
        max_send_attempt: NonZeroUsize::new(2).unwrap(),
        orphan_connection_ttl: Duration::from_secs(60),
        ..Default::default()
    };
    let endpoint = build_agave_like_server_endpoint(&rx_server_identity, rx_server_addr);
    let mut server_txn_rx = spawn_agave_like_server(endpoint, 1);
    let (callback_tx, mut callback_rx) = mpsc::unbounded_channel();
    let TpuSenderSessionContext {
        identity_updater: _,
        driver_tx_sink: transaction_sink,
        driver_join_handle: _,
    } = gateway_spawner.spawn(
        tpu_identity(&gateway_kp),
        gateway_config,
        Arc::new(StakeBasedEvictionStrategy::default()),
        Arc::new(IgnorantLeaderPredictor),
        Some(callback_tx),
    );

    let tx1_sig = Signature::new_unique();
    transaction_sink
        .send(TpuSenderTxn::from_owned(
            rx_server_identity.pubkey(),
            b"tx1".to_vec(),
            Some(TpuSenderTxnInfo::new(tx1_sig)),
        ))
        .await
        .expect("send tx1");
    assert_eq!(
        signature_from_txn_info(Some(expect_tx_sent(&mut callback_rx).await)),
        tx1_sig
    );
    let received = tokio::time::timeout(Duration::from_secs(10), server_txn_rx.recv())
        .await
        .expect("server received the transaction")
        .expect("server running");
    assert_eq!(
        received,
        (1, b"tx1".to_vec()),
        "tx1 must arrive on the connection opened after the too_many refusal"
    );
}
