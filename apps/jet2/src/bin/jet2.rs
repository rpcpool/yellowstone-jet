//! jet2: jet's transaction path on plain threads. See the `jet2` library's docs for the
//! threads and the links between them.
//!
//! ```text
//! jet2 --config config.yml [--tipping-addr-file tips.txt] [--min-tip-lamports 10000]
//! ```

#[cfg(not(target_env = "msvc"))]
use tikv_jemallocator::Jemalloc;
use {
    anyhow::Context,
    clap::Parser,
    futures::FutureExt,
    jet_http::{Config as HttpConfig, Server, ServerParams},
    jet2::{
        admin::{self, AdminDeps, AdminHandler},
        config::ConfigJet2,
        ingress::{IngressDeps, IngressHandler},
        link::{
            ring::{Ring, RingParams},
            slot_link::SlotLinkParams,
        },
        mem::region::Region,
        messages::REQUEST_SLOT_SIZE,
        metrics as jet2_metrics,
        sender::{Sender, SenderDeps, SenderParams},
        topo::{Plan, PlanParams},
        trace,
        transaction::TipAddresses,
    },
    solana_keypair::Keypair,
    solana_signer::Signer,
    std::{
        net::TcpListener,
        path::PathBuf,
        sync::{
            Arc,
            atomic::{AtomicBool, AtomicUsize, Ordering},
        },
        thread,
        time::Duration,
    },
    tokio::{
        runtime::{Builder, Runtime as TokioRuntime},
        signal::unix::{SignalKind, signal},
        sync::mpsc::UnboundedSender,
        task::JoinSet,
    },
    tokio_stream::wrappers::UnboundedReceiverStream,
    tokio_util::sync::CancellationToken,
    tracing::{error, info, warn},
    yellowstone_jet::{
        blockhash_queue::{BlockHeightService, BlockhashQueue},
        cluster_tpu_info::{ClusterTpuInfo, ClusterTpuInfoProvider},
        grpc_geyser::{GeyserStreams, GeyserSubscriber},
        grpc_lewis::create_lewis_pipeline,
        metrics::jet as jet_metrics,
        rpc::admin::TpuActivityTracker,
        setup_tracing,
        tip::MinTipLamports,
        transactions::{AlwaysAllowTransactionPolicyStore, FanoutConfig, TransactionPolicyStore},
        txn_trace_drain::HttpTxnTraceDrain,
        util::WaitShutdown,
    },
    yellowstone_jet_tpu_client::core::TpuSenderResponse,
    yellowstone_shield_store::PolicyStore,
};

#[cfg(not(target_env = "msvc"))]
#[global_allocator]
static GLOBAL: Jemalloc = Jemalloc;

/// Bytes of buffer each ingress connection owns: half to receive a request, half to send.
const INGRESS_CONNECTION_SCRATCH_BYTES: usize = 32 * 1024;

/// How often the main thread checks that the jetz process is still running.
const JETZ_CHECK_INTERVAL: Duration = Duration::from_secs(1);

/// How long the tokio tasks get to finish once the threads have stopped.
const SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Debug, Parser)]
#[clap(author, version, about)]
struct Args {
    /// Path to the config: a jet config without its `quic` section, plus an optional `jet2`
    /// section.
    #[clap(long)]
    config: PathBuf,

    /// Only check the config and exit.
    #[clap(long, default_value_t = false)]
    check: bool,

    /// Path to a text file listing, one per line, the addresses a transaction sent to
    /// `/api/v1/send-via-tip` may tip. Without it, that endpoint rejects every transaction.
    #[clap(long)]
    tipping_addr_file: Option<PathBuf>,

    /// Smallest tip, in lamports, a transaction sent to `/api/v1/send-via-tip` must
    /// transfer. Can be changed at runtime through the admin port.
    #[clap(long, default_value_t = 10_000)]
    min_tip_lamports: u64,
}

fn main() -> anyhow::Result<()> {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let args = Args::parse();
    // Read without tokio: the runtime's size comes from the config.
    let config: ConfigJet2 =
        serde_yaml::from_slice(&std::fs::read(&args.config).context("failed to read config")?)?;
    let tip_addresses = args
        .tipping_addr_file
        .as_deref()
        .map(TipAddresses::load)
        .transpose()?;
    check(&config)?;
    if args.check {
        return Ok(());
    }
    setup_tracing(config.tracing.json)?;
    // A multi-threaded runtime even with one worker: tasks then run while the main thread
    // is outside `block_on` (startup, and shutdown, when the trace forwarder must keep
    // draining while the sender drains).
    let tokio = Builder::new_multi_thread()
        .worker_threads(config.jet2.tokio_worker_threads.get())
        .thread_name_fn(|| {
            static ATOMIC_ID: AtomicUsize = AtomicUsize::new(0);
            let id = ATOMIC_ID.fetch_add(1, Ordering::Relaxed);
            format!("jet2.tokio{id:02}")
        })
        .enable_all()
        .build()?;
    run(&tokio, config, tip_addresses, args.min_tip_lamports)
}

/// What the tokio side hands the threads: jet's upstream services, started.
struct Upstream {
    /// Leader schedule, cluster nodes and the latest slot.
    cluster_tpu_info: ClusterTpuInfo,
    /// Block heights, for expiry.
    blockhash_queue: BlockhashQueue,
    /// Yellowstone Shield, or always allow.
    policies: Box<dyn TransactionPolicyStore + Send + Sync>,
    /// Where trace records go; `None` without a trace drain.
    trace_sink: Option<UnboundedSender<TpuSenderResponse>>,
}

/// Starts jet's upstream services on tokio: geyser, the blockhash queue, cluster info, the
/// policy store and the trace drain. Their background tasks go into `tasks`.
///
/// # Arguments
///
/// * `config` - jet2's config.
/// * `tasks` - Receives every background task, each returning its name when it ends.
/// * `cancel` - Stops the tasks.
///
/// # Returns
///
/// The services the threads read.
///
/// # Errors
///
/// When the policy store cannot start.
///
/// # Panics
///
/// When both a Lewis pipeline and an HTTP trace drain are configured, as jet does.
async fn start_upstream(
    config: &ConfigJet2,
    tasks: &mut JoinSet<&'static str>,
    cancel: &CancellationToken,
) -> anyhow::Result<Upstream> {
    let policies: Box<dyn TransactionPolicyStore + Send + Sync> =
        if config.enable_yellowstone_shield {
            let store = PolicyStore::build()
                .config(config.upstream.clone().into())
                .run()
                .await?;
            Box::new(store)
        } else {
            Box::new(AlwaysAllowTransactionPolicyStore)
        };

    let (geyser, geyser_handle) =
        GeyserSubscriber::new(config.upstream.grpc.clone(), cancel.child_token());
    let blockhash_queue = BlockhashQueue::new(geyser.subscribe_block_meta());
    let rpc_client = Arc::new(solana_client::nonblocking::rpc_client::RpcClient::new(
        config.upstream.rpc.to_string(),
    ));
    let (cluster_tpu_info, cluster_tpu_info_tasks) = ClusterTpuInfo::new(
        rpc_client,
        geyser.subscribe_slots(),
        config.upstream.cluster_nodes_update_interval,
        cancel.child_token(),
    )
    .await;

    let trace_sink = match (&config.http_txn_trace_drain, &config.lewis_events) {
        (None, None) => None,
        (None, Some(lewis_config)) => {
            let (sink, records) = tokio::sync::mpsc::unbounded_channel();
            let lewis =
                create_lewis_pipeline(lewis_config.clone(), UnboundedReceiverStream::new(records));
            tasks.spawn(lewis.map(|result| {
                if let Err(e) = result {
                    error!("Lewis client error: {e}");
                }
                "lewis_client"
            }));
            Some(sink)
        }
        (Some(drain_config), None) => {
            let (sink, records) = tokio::sync::mpsc::unbounded_channel();
            let drain = HttpTxnTraceDrain::with_config(
                UnboundedReceiverStream::new(records),
                cluster_tpu_info.clone(),
                drain_config.clone(),
            );
            tasks.spawn(async move {
                if let Err(e) = drain.await {
                    error!("HTTP txn trace drain error: {e}");
                }
                "http_txn_trace_drain"
            });
            Some(sink)
        }
        (Some(_), Some(_)) => {
            panic!("http_txn_trace_drain and lewis_events cannot be used together")
        }
    };

    tasks.spawn(async move {
        geyser_handle
            .await
            .expect("geyser handle")
            .expect("geyser result");
        "geyser"
    });
    let blockhash_queue_task = blockhash_queue.clone();
    tasks.spawn(async move {
        blockhash_queue_task
            .wait_shutdown()
            .await
            .expect("blockhash queue shutdown");
        "blockhash_queue"
    });
    tasks.spawn(async move {
        cluster_tpu_info_tasks.await;
        "cluster_tpu_info"
    });

    Ok(Upstream {
        cluster_tpu_info,
        blockhash_queue,
        policies,
        trace_sink,
    })
}

/// Runs jet2 until SIGINT, a thread stopping or a tokio task ending, then shuts it down:
/// threads first, then jetz, then the tokio tasks.
///
/// # Arguments
///
/// * `tokio` - The runtime for jet's upstream code and the trace forwarder.
/// * `config` - jet2's config.
/// * `tip_addresses` - Addresses `/api/v1/send-via-tip` accepts tips to.
/// * `min_tip_lamports` - The initial minimum tip.
///
/// # Returns
///
/// `Ok` after a clean shutdown.
///
/// # Errors
///
/// When startup fails: bad sizes, a listener that cannot bind, jetz not starting.
fn run(
    tokio: &TokioRuntime,
    mut config: ConfigJet2,
    tip_addresses: Option<TipAddresses>,
    min_tip_lamports: u64,
) -> anyhow::Result<()> {
    jet_metrics::init();
    jet2_metrics::init();
    if let Some(identity) = config.identity.expected {
        jet_metrics::quic_set_identity_expected(identity);
    }

    let cancel = CancellationToken::new();
    let mut tasks = JoinSet::new();
    let upstream = tokio.block_on(start_upstream(&config, &mut tasks, &cancel))?;

    let extra_fanout = config.extra_fanout().to_vec();
    let plan = Plan::new(plan_params(&config)?)?;
    info!(footprint = plan.footprint(), "mapping the threads' region");
    // The only allocation of the threads' objects; kept until the process exits, since the
    // trace forwarder (a tokio task) holds one end of the trace ring.
    let region = Region::map(plan.footprint())
        .context("mapping the threads' region")?
        .leak();
    let formatted = plan.format(region)?;

    // The trace ring: the sender thread produces, the trace forwarder consumes.
    let (traces_out, traces_in) = formatted.trace_ring.map(Ring::join).unzip();
    if let (Some(records), Some(sink)) = (traces_in, upstream.trace_sink) {
        tasks.spawn_on(
            trace::forward(records, sink, cancel.child_token()).map(|()| "trace_forwarder"),
            tokio.handle(),
        );
    }

    // The sender's identity: the configured keypair, or a random one as jet does.
    let jetz_config = build_jetz_config(&config)?;
    let identity = config.identity.keypair.take().unwrap_or_else(Keypair::new);
    let jetz = match &config.jet2.jetz.executable {
        Some(executable) => jetz::Runtime::spawn_with_executable(&jetz_config, executable),
        None => jetz::Runtime::spawn(&jetz_config),
    }
    .context("starting jetz")?;
    info!(local_addr = %jetz.local_addr(), huge_pages = jetz.huge_pages(), "jetz started");

    let activity = Arc::new(TpuActivityTracker::default());
    let min_tip_lamports = Arc::new(MinTipLamports::new(min_tip_lamports));
    match &tip_addresses {
        Some(tip_addresses) => info!(
            tipping_addresses = tip_addresses.len(),
            "send-via-tip endpoint enabled"
        ),
        None => warn!("send-via-tip endpoint disabled: no --tipping-addr-file"),
    }

    // The request link: the ingress thread produces, the sender thread consumes.
    let (requests_out, requests_in) = formatted.request_link.join();
    let ingress_listener = TcpListener::bind(config.listen_solana_like.bind[0])
        .context("binding the transaction port")?;
    let ingress_server = Server::new(
        ingress_listener,
        HttpConfig::default(),
        formatted.ingress_server,
        IngressHandler::new(
            IngressDeps {
                requests: requests_out,
                tip_addresses,
                min_tip_lamports: Arc::clone(&min_tip_lamports),
                fail_on_preflight: config.listen_solana_like.fail_on_preflight,
                log_invalid_txn: config.log_invalid_txn,
            },
            formatted.ingress_response,
        ),
    )?;
    // The identity link: the admin thread produces, the sender thread consumes.
    let (identities_out, identities_in) = formatted.identity_link.join();
    let admin_listener =
        TcpListener::bind(config.listen_admin.bind[0]).context("binding the admin port")?;
    let admin_server = Server::new(
        admin_listener,
        admin::server_config(),
        formatted.admin_server,
        AdminHandler::new(
            AdminDeps {
                identities: identities_out,
                initial_identity: identity.pubkey(),
                allowed_identity: config.identity.expected,
                cluster_tpu_info: Arc::new(upstream.cluster_tpu_info.clone())
                    as Arc<dyn ClusterTpuInfoProvider>,
                min_tip_lamports,
                activity: Arc::clone(&activity),
            },
            formatted.admin_response,
        ),
    )?;
    let ingress_shutdown = ingress_server.shutdown_handle();
    let admin_shutdown = admin_server.shutdown_handle();

    #[allow(deprecated)]
    let fanout = config
        .send_transaction_service
        .as_ref()
        .and_then(|service| service.leader_forward_count)
        .map_or(FanoutConfig::SmartFanout, FanoutConfig::Custom);
    let mut sender = Sender::new(
        &jetz,
        jetz::Identity::Seed(*identity.secret_bytes()),
        formatted.sender_tables,
        requests_in,
        identities_in,
        traces_out,
        SenderDeps {
            cluster_tpu_info: upstream.cluster_tpu_info,
            block_heights: Arc::new(upstream.blockhash_queue)
                as Arc<dyn BlockHeightService + Send + Sync>,
            policies: upstream.policies,
            fanout,
            extra_fanout,
            activity,
            tpu_port: config.quic.tpu_port,
            identity_pubkey: identity.pubkey(),
        },
    )
    .context("joining jetz")?;
    drop(identity);

    let stop = AtomicBool::new(false);
    // Cancelled when any thread returns, panics or cannot start, so the others stop too.
    let thread_stopped = CancellationToken::new();
    let all_started = thread::scope(|scope| {
        let ingress = spawn_thread(scope, "jet2.ingress", &thread_stopped, move || {
            ingress_server.run()
        });
        let admin = spawn_thread(scope, "jet2.admin", &thread_stopped, move || {
            admin_server.run()
        });
        let stop = &stop;
        let sender = spawn_thread(scope, "jet2.sender", &thread_stopped, move || {
            sender.run(stop);
        });
        let all_started = ingress.is_some() && admin.is_some() && sender.is_some();

        let reason = tokio.block_on(wait_for_stop(&mut tasks, &thread_stopped, &jetz));
        warn!("shutting down: {reason}");
        // Both producers first: once ingress and admin have returned nothing more is
        // published on either link, so the sender routes every request already accepted,
        // wipes every identity change still pending, and then returns.
        ingress_shutdown.shutdown();
        log_server_end("ingress", join_thread("ingress", ingress));
        admin_shutdown.shutdown();
        log_server_end("admin", join_thread("admin", admin));
        // Release: pairs with the sender's Acquire load, so its drains see everything
        // the joined threads published.
        stop.store(true, Ordering::Release);
        if join_thread("sender", sender).is_some() {
            info!("thread sender stopped");
        }
        all_started
    });

    match jetz.stop() {
        Ok(report) => info!(?report, "jetz stopped"),
        Err(e) => error!("jetz had already exited: {e}"),
    }

    // The forwarder empties the trace ring before it returns.
    cancel.cancel();
    tokio.block_on(async {
        let deadline = tokio::time::sleep(SHUTDOWN_TIMEOUT);
        tokio::pin!(deadline);
        loop {
            tokio::select! {
                result = tasks.join_next() => match result {
                    Some(Ok(name)) => info!("task {name} finished, {} remaining", tasks.len()),
                    Some(Err(e)) => warn!("task failed: {e}, {} remaining", tasks.len()),
                    None => break,
                },
                () = &mut deadline => {
                    warn!("{} tasks did not stop in time, aborting them", tasks.len());
                    tasks.abort_all();
                    break;
                }
            }
        }
    });
    anyhow::ensure!(all_started, "a thread could not start");
    Ok(())
}

/// Validates what can be checked without connecting anywhere: the trace drains, the sizes
/// of every object the plan places, and jetz's config. `--check` runs it, and so does startup, before
/// any connection is made.
///
/// # Arguments
///
/// * `config` - jet2's config.
///
/// # Errors
///
/// When both trace drains are configured, or a size or a jetz field is out of range.
fn check(config: &ConfigJet2) -> anyhow::Result<()> {
    anyhow::ensure!(
        config.http_txn_trace_drain.is_none() || config.lewis_events.is_none(),
        "http_txn_trace_drain and lewis_events cannot be used together"
    );
    Plan::new(plan_params(config)?).context("jet2 section: invalid sizes")?;
    build_jetz_config(config)?;
    Ok(())
}

/// The sizes of every object the plan places, from the config.
///
/// # Arguments
///
/// * `config` - jet2's config; a trace ring is placed when a trace drain is configured.
///
/// # Returns
///
/// The plan's params, not yet validated: [`Plan::new`] does that.
///
/// # Errors
///
/// When there are more extra fanout destinations than fit a `u32`.
fn plan_params(config: &ConfigJet2) -> anyhow::Result<PlanParams> {
    let threads = &config.jet2;
    let traces = config.http_txn_trace_drain.is_some() || config.lewis_events.is_some();
    Ok(PlanParams {
        ingress_server: ServerParams {
            max_connections: threads.max_http_connections,
            connection_scratch_bytes: INGRESS_CONNECTION_SCRATCH_BYTES,
        },
        request_link: SlotLinkParams {
            slot_count: threads.request_slots,
            slot_size: REQUEST_SLOT_SIZE,
        },
        trace_ring: traces.then_some(RingParams {
            depth: threads.trace_ring_depth,
        }),
        sender: SenderParams {
            dedup_capacity: threads.dedup_capacity,
            payload_slots: threads.jetz.payload_slots,
            leader_window: threads.leader_window,
            extra_destinations: extra_destinations(config)?,
        },
    })
}

/// jetz's config: one client, with a connection slot per window leader and per extra
/// destination.
///
/// # Arguments
///
/// * `config` - jet2's config.
///
/// # Returns
///
/// The config, validated by jetz.
///
/// # Errors
///
/// When a field is out of jetz's range.
fn build_jetz_config(config: &ConfigJet2) -> anyhow::Result<jetz::Config> {
    let threads = &config.jet2;
    let jetz_config = jetz::Config {
        bind: threads.jetz.bind,
        client_count: 1,
        conns_per_client: threads
            .leader_window
            .checked_add(extra_destinations(config)?)
            .context("too many connections")?,
        payload_slots: threads.jetz.payload_slots,
        conn_mem_bytes: threads.jetz.conn_mem_bytes,
        huge_pages: threads.jetz.huge_pages,
        cpus: threads.jetz.cpus.map(|cpus| jetz::TileCpus {
            net_rx: cpus.net_rx,
            quic: cpus.quic,
            net_tx: cpus.net_tx,
        }),
        ..jetz::Config::default()
    };
    anyhow::ensure!(
        jetz_config.region_len().is_some(),
        "jet2 section: a jetz field (leader_window + extra fanout, payload_slots or \
         conn_mem_bytes) is out of range"
    );
    Ok(jetz_config)
}

/// The extra fanout destinations' count.
///
/// # Arguments
///
/// * `config` - jet2's config.
///
/// # Returns
///
/// `send_transaction_service.extra_fanout`'s length.
///
/// # Errors
///
/// When it does not fit a `u32`.
fn extra_destinations(config: &ConfigJet2) -> anyhow::Result<u32> {
    u32::try_from(config.extra_fanout().len()).context("too many extra fanout destinations")
}

/// Starts a named thread whose end, normal or by panic, cancels `thread_stopped`. A thread
/// that cannot start cancels it too, so shutdown runs as for any stopped thread.
///
/// # Arguments
///
/// * `scope` - The scope the thread borrows from.
/// * `name` - The thread's name.
/// * `thread_stopped` - Cancelled when the thread ends or cannot start.
/// * `body` - What the thread runs.
///
/// # Returns
///
/// The thread's handle, or `None` (logged) when it could not start.
fn spawn_thread<'scope, T: Send + 'scope>(
    scope: &'scope thread::Scope<'scope, '_>,
    name: &str,
    thread_stopped: &CancellationToken,
    body: impl FnOnce() -> T + Send + 'scope,
) -> Option<thread::ScopedJoinHandle<'scope, T>> {
    let guard = thread_stopped.clone();
    let spawned = thread::Builder::new()
        .name(name.to_owned())
        .spawn_scoped(scope, move || {
            let _stopped = guard.drop_guard();
            body()
        });
    match spawned {
        Ok(handle) => Some(handle),
        Err(e) => {
            error!("cannot start thread {name}: {e}");
            thread_stopped.cancel();
            None
        }
    }
}

/// Waits for a thread started by [`spawn_thread`].
///
/// # Arguments
///
/// * `name` - The thread's name, for the log.
/// * `handle` - Its handle, `None` if it never started.
///
/// # Returns
///
/// What it returned; `None` (logged) if it panicked or never started.
fn join_thread<T>(name: &str, handle: Option<thread::ScopedJoinHandle<'_, T>>) -> Option<T> {
    match handle?.join() {
        Ok(value) => Some(value),
        Err(_) => {
            error!("thread {name} panicked");
            None
        }
    }
}

/// Logs how a server thread ended.
///
/// # Arguments
///
/// * `name` - The thread's name.
/// * `end` - What [`join_thread`] returned for it.
fn log_server_end(name: &str, end: Option<Result<(), jet_http::ServerError>>) {
    match end {
        Some(Ok(())) => info!("thread {name} stopped"),
        Some(Err(e)) => error!("thread {name} failed: {e}"),
        None => {}
    }
}

/// Waits for the first reason to stop: SIGINT, a thread that stopped, a tokio task that
/// ended, or the jetz process exiting.
///
/// # Arguments
///
/// * `tasks` - The background tasks; none should end before shutdown.
/// * `thread_stopped` - Cancelled when a thread returns or panics.
/// * `jetz` - Checked every [`JETZ_CHECK_INTERVAL`]: a dead jetz process completes nothing,
///   and nothing else reports it.
///
/// # Returns
///
/// Why jet2 is stopping, for the log.
async fn wait_for_stop(
    tasks: &mut JoinSet<&'static str>,
    thread_stopped: &CancellationToken,
    jetz: &jetz::Runtime,
) -> String {
    let mut sigint = match signal(SignalKind::interrupt()) {
        Ok(sigint) => sigint,
        Err(e) => return format!("cannot listen for SIGINT: {e}"),
    };
    let jetz_exited = async {
        let mut checks = tokio::time::interval(JETZ_CHECK_INTERVAL);
        loop {
            checks.tick().await;
            if let Some(exit) = jetz.exited() {
                return exit;
            }
        }
    };
    tokio::select! {
        _ = sigint.recv() => "SIGINT received".to_owned(),
        exit = jetz_exited => format!("the jetz process exited: {exit:?}"),
        () = thread_stopped.cancelled() => "a thread stopped".to_owned(),
        Some(result) = tasks.join_next() => match result {
            Ok(name) => format!("task {name} finished first"),
            Err(e) => format!("a task failed first: {e}"),
        },
    }
}
