//! The sender thread: takes validated transactions off the request link, drops the expired
//! and duplicate ones, picks their leaders and hands them to jetz, keeping jetz connected
//! to the next few distinct upcoming leaders only.
//!
//! ```ignore
//! let tables = layout.format(&mut carver)?; // SenderLayout, sized with add_to
//! let mut sender = Sender::new(&runtime, identity, tables, requests_in, identities_in,
//!                              traces_out, deps)?;
//! sender.run(&stop); // busy-polls until `stop` is set
//! ```
//!
//! # Which function to call
//!
//! | Goal | Call |
//! |---|---|
//! | Size the thread's tables | [`SenderLayout::add_to`]`(&mut footprint)` |
//! | Lay them out | [`SenderLayout::format`]`(&mut carver)` |
//! | The connection slots jetz must give the client | [`SenderLayout::conns_per_client`] |
//! | Join jetz and get ready | [`Sender::new`] |
//! | Run the thread, then route what is left on the link | [`Sender::run`]`(&stop)` |
//!
//! # Contract
//!
//! * **jetz is sized from the layout.** [`jetz::Config::conns_per_client`] must be
//!   [`SenderLayout::conns_per_client`] and [`jetz::Config::payload_slots`] must be
//!   [`SenderLayout::payload_slots`]; [`Sender::new`] panics otherwise.
//! * **The window should cover the fanout.** A transaction goes to the leaders of the next
//!   `fanout + 1` leader rounds, and only those with a ready connection get it: keep
//!   [`SenderLayout::leader_window`] at least that many leaders (3 for the smart fanout).
//! * **Nothing waits.** A transaction with no ready connection or no free jetz payload
//!   slot is dropped for that leader and counted
//!   ([`metrics::transaction_dropped`]); a full trace
//!   ring drops the record. Neither end of a link ever blocks the loop.
//! * **The window moves with the slot.** Connections are opened and closed when
//!   [`ClusterTpuInfo::latest_seen_slot`] changes, and [`window::REOPEN_DELAY`] after a
//!   connection ended, so a leader whose connection dropped mid-slot is reopened within the
//!   slot ([`window::ReplanSchedule`]).
//! * **Set `stop` after the producer has stopped.** [`Sender::run`] routes every request
//!   still on the link once it sees `stop`, then returns: stop and join the ingress
//!   thread first. Requests published after that drain are not routed, and payloads
//!   still in flight in jetz are not awaited (dropping the runtime drops them).
//!
//! Each pass of [`Sender::run`]: the window if a plan is due, connection events, one
//! identity change, up to [`REQUEST_BATCH`] requests, then every completion.

pub mod window;

use {
    crate::{
        carve::{CarveError, Carver, Footprint},
        link::{
            ring::{RingConsumer, RingProducer},
            slot_link::{LinkConsumer, Received},
        },
        messages::{
            IdentityChange, MAX_FORWARDING_POLICIES, MAX_TRANSACTION_BYTES, TraceEvent,
            TraceRecord, TxMeta, read_policies,
        },
        metrics::{self, DropReason, EndPhase, EndReason, PayloadOutcome},
    },
    jetz::{Client, ConnEventKind, Outcome, SendError},
    solana_clock::{MAX_PROCESSING_AGE, Slot},
    solana_hash::Hash,
    solana_pubkey::Pubkey,
    solana_signature::Signature,
    std::{
        mem::MaybeUninit,
        sync::{
            Arc,
            atomic::{AtomicBool, Ordering},
        },
        time::Instant,
    },
    uuid::Uuid,
    window::{
        ConnEntry, ConnState, OpenConnection, Replan, ReplanSchedule, UpcomingLeader, WindowAction,
        collect_window, contact_addr, leader_connection, plan_extra, plan_window,
    },
    yellowstone_jet::{
        blockhash_queue::BlockHeightService,
        cluster_tpu_info::ClusterTpuInfo,
        metrics::jet as jet_metrics,
        rpc::admin::TpuActivityTracker,
        transactions::{FanoutConfig, JetTxnInfo, TransactionPolicyStore, UpcomingLeaderSchedule},
        util::CommitmentLevel,
    },
    yellowstone_jet_tpu_client::{config::TpuPortKind, prom as tpu_metrics},
    zeroize::Zeroize,
};

/// Requests taken off the link per pass, so connection events and completions are read
/// between batches.
pub const REQUEST_BATCH: usize = 64;

/// The jetz client this thread joins.
const CLIENT_INDEX: u32 = 0;

/// The most leaders one transaction goes to: jet's limit on the fanout.
const MAX_FANOUT_LEADERS: usize = 8;

/// Leader rounds scanned per window leader: a leader often holds several rounds in a row,
/// so finding `leader_window` distinct leaders takes more rounds than that.
const ROUNDS_SCANNED_PER_LEADER: usize = 4;

// Every transaction on the request link fits one jetz payload.
const _: () = assert!(MAX_TRANSACTION_BYTES <= jetz::MAX_PAYLOAD_LEN);

/// One entry of the duplicate filter: a signature and the slot it was seen in. An entry of
/// another slot counts as empty.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DedupEntry {
    signature: [u8; 64],
    slot: Slot,
}

impl DedupEntry {
    /// An empty entry, to initialize the table with.
    pub const EMPTY: Self = Self {
        signature: [0; 64],
        // No transaction is ever forwarded at this slot.
        slot: Slot::MAX,
    };
}

/// What the sender remembers about one payload in flight in jetz, to describe its
/// completion to the trace drains. Indexed by [`jetz::PayloadSlotId::index`].
///
/// # Examples
///
/// ```ignore
/// // On a successful send:
/// payloads[payload_slot.index() as usize] = PayloadInfo::new(&meta, slot, destination);
/// // On its completion:
/// let record = payloads[done.payload_slot.index() as usize].trace_record(TraceEvent::Acked);
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PayloadInfo {
    /// The transaction's first signature. Bytes, since [`Signature`] has no `const`
    /// constructor for [`PayloadInfo::EMPTY`].
    signature: [u8; 64],
    /// The slot it was forwarded in.
    send_at_slot: Slot,
    /// The client's `x-request-id`.
    x_request_id: Option<Uuid>,
    /// The client's `x-subscription-id`.
    x_subscription_id: Option<Uuid>,
    /// The fee payer.
    signer: Pubkey,
    /// Where it went.
    destination: UpcomingLeader,
}

impl PayloadInfo {
    /// An empty entry, to initialize the table with.
    pub const EMPTY: Self = Self {
        signature: [0; 64],
        send_at_slot: 0,
        x_request_id: None,
        x_subscription_id: None,
        signer: Pubkey::new_from_array([0; 32]),
        destination: UpcomingLeader::EMPTY,
    };

    /// Describes `meta`, forwarded in `slot`, on its way to `destination`.
    ///
    /// # Arguments
    ///
    /// * `meta` - The request's descriptor.
    /// * `slot` - The slot it is forwarded in.
    /// * `destination` - Where it goes; [`UpcomingLeader::EMPTY`]'s address when unknown.
    ///
    /// # Returns
    ///
    /// The payload's description.
    const fn new(meta: &TxMeta, slot: Slot, destination: UpcomingLeader) -> Self {
        Self {
            signature: *meta.signature.as_array(),
            send_at_slot: slot,
            x_request_id: meta.x_request_id,
            x_subscription_id: meta.x_subscription_id,
            signer: meta.signer,
            destination,
        }
    }

    /// The trace record of this payload for `event`.
    ///
    /// # Arguments
    ///
    /// * `event` - What happened to it.
    ///
    /// # Returns
    ///
    /// The record, as the trace drains read it.
    fn trace_record(&self, event: TraceEvent) -> TraceRecord {
        TraceRecord {
            info: JetTxnInfo {
                signature: Signature::from(self.signature),
                send_at_slot: self.send_at_slot,
                x_request_id: self.x_request_id,
                x_subscription_id: self.x_subscription_id,
                signer: self.signer,
            },
            leader: self.destination.pubkey,
            leader_addr: self.destination.addr,
            event,
        }
    }
}

/// How big the sender's tables are: sizes them in the shared region at startup, then lays
/// them out for [`Sender::new`].
///
/// # Examples
///
/// ```ignore
/// let layout = SenderLayout {
///     dedup_capacity: 1 << 16,
///     payload_slots: jetz_config.payload_slots,
///     leader_window: 8,
///     extra_destinations: extra_fanout.len() as u32,
/// };
/// jetz_config.conns_per_client = layout.conns_per_client();
/// layout.add_to(&mut footprint);
/// // ... once the region is allocated:
/// let tables = layout.format(&mut carver)?;
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SenderLayout {
    /// Signatures remembered to drop duplicates within a slot: a power of two.
    pub dedup_capacity: u32,
    /// jetz payload slots: [`jetz::Config::payload_slots`].
    pub payload_slots: u32,
    /// Distinct upcoming leaders kept connected, the current one included.
    pub leader_window: u32,
    /// Extra fanout destinations, each with a connection of its own:
    /// [`SenderDeps::extra_fanout`]`.len()`.
    pub extra_destinations: u32,
}

impl SenderLayout {
    /// The connection slots the jetz client needs: one per window leader, one per extra
    /// destination. Set [`jetz::Config::conns_per_client`] to it.
    ///
    /// # Returns
    ///
    /// `leader_window + extra_destinations`.
    pub const fn conns_per_client(&self) -> u32 {
        self.leader_window + self.extra_destinations
    }

    /// Adds the tables to `footprint`, in the order [`SenderLayout::format`] takes them.
    ///
    /// # Arguments
    ///
    /// * `footprint` - The running total for the region.
    ///
    /// # Panics
    ///
    /// Panics if [`SenderLayout::dedup_capacity`] is not a power of two.
    pub fn add_to(&self, footprint: &mut Footprint) {
        self.assert_valid();
        let leader_window = self.leader_window as usize;
        footprint
            .add_slice::<DedupEntry>(self.dedup_capacity as usize)
            .add_slice::<PayloadInfo>(self.payload_slots as usize)
            .add_slice::<ConnEntry>(self.conns_per_client() as usize)
            .add_slice::<UpcomingLeader>(leader_window)
            .add_slice::<WindowAction>(leader_window);
    }

    /// Lays the tables out in the next pieces of `carver`.
    ///
    /// # Arguments
    ///
    /// * `carver` - Sized with [`SenderLayout::add_to`].
    ///
    /// # Returns
    ///
    /// The tables, to pass to [`Sender::new`].
    ///
    /// # Errors
    ///
    /// As [`Carver::take_slice`]: the region is too small or misaligned.
    ///
    /// # Panics
    ///
    /// Panics if [`SenderLayout::dedup_capacity`] is not a power of two.
    pub fn format<'a>(&self, carver: &mut Carver<'a>) -> Result<SenderTables<'a>, CarveError> {
        self.assert_valid();
        let leader_window = self.leader_window as usize;
        Ok(SenderTables {
            dedup: carver.take_slice(self.dedup_capacity as usize, DedupEntry::EMPTY)?,
            payloads: carver.take_slice(self.payload_slots as usize, PayloadInfo::EMPTY)?,
            conns: carver.take_slice(self.conns_per_client() as usize, ConnEntry::EMPTY)?,
            upcoming: carver.take_slice(leader_window, UpcomingLeader::EMPTY)?,
            actions: carver.take_slice(
                leader_window,
                WindowAction::Close {
                    connection_index: 0,
                },
            )?,
        })
    }

    /// Checks what neither [`Footprint`] nor [`Carver`] can.
    ///
    /// # Panics
    ///
    /// Panics if [`SenderLayout::dedup_capacity`] is not a power of two.
    fn assert_valid(&self) {
        assert!(
            self.dedup_capacity.is_power_of_two(),
            "dedup capacity {} is not a power of two",
            self.dedup_capacity
        );
    }
}

/// The sender's tables, carved at startup by [`SenderLayout::format`].
pub struct SenderTables<'a> {
    /// The duplicate filter, direct-mapped by signature.
    dedup: &'a mut [DedupEntry],
    /// One entry per jetz payload slot.
    payloads: &'a mut [PayloadInfo],
    /// One entry per jetz connection slot: the window's, then the extra destinations'.
    conns: &'a mut [ConnEntry],
    /// The window's leaders, rebuilt at each slot change; its length is the window size.
    upcoming: &'a mut [UpcomingLeader],
    /// The window plan's actions.
    actions: &'a mut [WindowAction],
}

/// What the sender reads from the rest of jet.
pub struct SenderDeps {
    /// The current slot, the leader schedule and the cluster's TPU addresses.
    pub cluster_tpu_info: ClusterTpuInfo,
    /// Block heights, to drop expired transactions.
    pub block_heights: Arc<dyn BlockHeightService + Send + Sync>,
    /// Shield forwarding policies.
    pub policies: Box<dyn TransactionPolicyStore + Send + Sync>,
    /// How many upcoming leaders get each transaction.
    pub fanout: FanoutConfig,
    /// Destinations every transaction also goes to.
    pub extra_fanout: Vec<Pubkey>,
    /// Sent and failed payloads, for `/health`.
    pub activity: Arc<TpuActivityTracker>,
    /// Which of each destination's TPU QUIC ports to connect to: jet's `tpu_port`
    /// setting, [`TpuPortKind::Forwards`] by default.
    pub tpu_port: TpuPortKind,
    /// The pubkey of the identity passed to [`Sender::new`], for jet's `quic_identity`
    /// gauge.
    pub identity_pubkey: Pubkey,
}

/// The sender thread. Build it on the thread that runs it, then [`Sender::run`] it.
///
/// # Examples
///
/// ```ignore
/// std::thread::scope(|scope| {
///     scope.spawn(|| {
///         let mut sender = Sender::new(&runtime, identity, memory.sender_tables,
///             memory.requests_in, memory.identities_in, memory.traces_out, deps)?;
///         sender.run(&stop);
///     });
/// });
/// ```
pub struct Sender<'rt, 'a> {
    runtime: &'rt jetz::Runtime,
    /// [`None`] only after a failed rejoin on an identity change.
    client: Option<Client<'rt>>,
    tables: SenderTables<'a>,
    requests: LinkConsumer<'a, TxMeta>,
    identities: RingConsumer<'a, IdentityChange>,
    traces: Option<RingProducer<'a, TraceRecord>>,
    deps: SenderDeps,
    /// [`ClusterTpuInfo::latest_seen_slot`], read at the start of each pass.
    current_slot: Slot,
    /// When the window is planned next.
    replan: ReplanSchedule,
    /// The leaders the window was last planned for: `tables.upcoming[..window_leaders]`.
    window_leaders: usize,
    /// Ready connections last reported to the gauge.
    ready_connections: usize,
    /// [`Sender::run`] returned: the drained request slots were not given back.
    finished: bool,
}

impl<'rt, 'a> Sender<'rt, 'a> {
    /// Joins jetz client 0 as `identity` and prepares the thread.
    ///
    /// # Arguments
    ///
    /// * `runtime` - jetz, started with [`SenderLayout::conns_per_client`] connections and
    ///   [`SenderLayout::payload_slots`] payload slots per client.
    /// * `identity` - The identity the connections present.
    /// * `tables` - From [`SenderLayout::format`].
    /// * `requests` - Validated transactions from the ingress thread.
    /// * `identities` - Identity changes from the admin thread.
    /// * `traces` - Where per-payload outcomes go; [`None`] without a trace drain.
    /// * `deps` - What it reads from jet.
    ///
    /// # Returns
    ///
    /// The sender, joined to jetz.
    ///
    /// # Errors
    ///
    /// [`jetz::JoinError`] if client 0 does not exist, is joined by another thread, or
    /// jetz's process ended.
    ///
    /// # Panics
    ///
    /// Panics if the tables do not match jetz's client (connection or payload slot counts)
    /// or `deps.extra_fanout`, or if a custom fanout exceeds 8.
    pub fn new(
        runtime: &'rt jetz::Runtime,
        identity: jetz::Identity,
        tables: SenderTables<'a>,
        requests: LinkConsumer<'a, TxMeta>,
        identities: RingConsumer<'a, IdentityChange>,
        traces: Option<RingProducer<'a, TraceRecord>>,
        deps: SenderDeps,
    ) -> Result<Self, jetz::JoinError> {
        #[allow(deprecated)]
        if let FanoutConfig::Custom(custom) = deps.fanout {
            assert!(
                custom <= MAX_FANOUT_LEADERS,
                "custom fanout count cannot exceed {MAX_FANOUT_LEADERS}"
            );
        }
        assert_eq!(
            tables.conns.len() - tables.upcoming.len(),
            deps.extra_fanout.len(),
            "the layout's extra destinations must be extra_fanout's length"
        );
        let client = runtime.client(CLIENT_INDEX, identity)?;
        assert_eq!(
            tables.conns.len(),
            client.conn_slots() as usize,
            "jetz's connection slots must be SenderLayout::conns_per_client"
        );
        assert_eq!(
            tables.payloads.len(),
            client.payload_slots() as usize,
            "jetz's payload slots must be SenderLayout::payload_slots"
        );
        // As jet's TPU driver does once its identity is applied.
        tpu_metrics::quic_set_identity(deps.identity_pubkey);
        Ok(Self {
            runtime,
            client: Some(client),
            tables,
            requests,
            identities,
            traces,
            deps,
            current_slot: 0,
            replan: ReplanSchedule::new(),
            window_leaders: 0,
            ready_connections: 0,
            finished: false,
        })
    }

    /// Runs the thread: busy-polls without sleeping until `stop` is set, then routes the
    /// requests still on the link and returns.
    ///
    /// Set `stop` only after the ingress thread (the link's producer) has stopped: the
    /// drain routes what is on the link when it starts, and a request published after it
    /// ends is never routed. The drain does not give the slots it reads back to the
    /// producer, so it ends after at most the link's slot count of requests even if the
    /// producer keeps publishing. It reads the completions already waiting as it goes, so
    /// jetz's payload slots are reused, but payloads still in flight in jetz are not
    /// awaited; jetz drops them when it stops.
    ///
    /// # Arguments
    ///
    /// * `stop` - Set it from another thread once the producer has stopped.
    ///
    /// # Panics
    ///
    /// Panics if called again after it returned: the drained slots were never given back.
    pub fn run(&mut self, stop: &AtomicBool) {
        assert!(!self.finished, "Sender::run cannot run twice");
        // Relaxed: the flag publishes no data, it only ends the loop. The requests the
        // producer published before it stopped are made visible by the link itself.
        while !stop.load(Ordering::Relaxed) {
            self.run_pass();
        }
        self.finished = true;
        let drained = self.drain_requests();
        tracing::info!(drained, "sender stopped");
    }

    /// One pass of the loop: window, events, identity, a batch of requests, completions.
    fn run_pass(&mut self) {
        self.current_slot = self.deps.cluster_tpu_info.latest_seen_slot();
        if let Some(replan) = self.replan.due(self.current_slot, Instant::now) {
            self.refresh_window(replan);
        }
        self.poll_events();
        self.apply_identity_change();
        for _ in 0..REQUEST_BATCH {
            let Some(received) = self.requests.pop() else {
                break;
            };
            self.forward(&received);
            self.requests.release(received.slot);
        }
        self.drain_completions();
    }

    /// Routes every request left on the link, without giving its slot back: see
    /// [`Sender::run`].
    ///
    /// # Returns
    ///
    /// How many requests were routed.
    fn drain_requests(&mut self) -> usize {
        let mut drained = 0;
        while let Some(received) = pop_unreleased(&mut self.requests) {
            self.forward(&received);
            // Reading completions is what frees jetz payload slots: without it, a drain
            // longer than the free payload slots would drop the rest as `NoPayloadSlot`.
            self.drain_completions();
            drained += 1;
        }
        drained
    }

    /// Closes the connections of leaders that left the window and opens the ones that
    /// entered, then (re)opens the extra destinations not connected.
    ///
    /// # Arguments
    ///
    /// * `replan` - Whether to collect the leaders again or reuse the last ones: within a
    ///   slot they do not change, so a replan after a connection ended skips the schedule.
    fn refresh_window(&mut self, replan: Replan) {
        let Some(client) = self.client.as_mut() else {
            return;
        };
        let tables = &mut self.tables;
        let leader_window = tables.upcoming.len();
        let tpu_port = self.deps.tpu_port;
        if replan == Replan::Collect {
            let rounds = leader_window * ROUNDS_SCANNED_PER_LEADER;
            let collected = collect_window(
                self.deps.cluster_tpu_info.get_leader_tpus(rounds),
                tpu_port,
                tables.upcoming,
            );
            for _ in 0..collected.skipped {
                metrics::window_leader_skipped();
            }
            // No leader at all keeps the window as it is (an epoch boundary's schedule
            // may be late); the next slot collects again.
            self.window_leaders = collected.leaders_to_plan(self.window_leaders);
        }
        let action_count = plan_window(
            &tables.conns[..leader_window],
            &tables.upcoming[..self.window_leaders],
            tables.actions,
        );
        for action in &tables.actions[..action_count] {
            apply_action(client, tables.conns, *action);
        }
        for (extra_index, pubkey) in self.deps.extra_fanout.iter().enumerate() {
            let connection_index = leader_window + extra_index;
            // Ported jet code: clones the node's contact info. Once per plan, per extra:
            // at each slot change, and at most every REOPEN_DELAY after a connection ended.
            let desired = self
                .deps
                .cluster_tpu_info
                .get_rpc_contact_info(pubkey)
                .and_then(|contact| contact_addr(&contact, tpu_port))
                .map(|addr| UpcomingLeader {
                    pubkey: *pubkey,
                    addr,
                });
            let action = plan_extra(
                &tables.conns[connection_index],
                connection_index as u32,
                desired,
            );
            if let Some(action) = action {
                apply_action(client, tables.conns, action);
            }
        }
        self.update_connection_count();
    }

    /// Applies every waiting connection event to its entry.
    fn poll_events(&mut self) {
        let Some(client) = self.client.as_mut() else {
            return;
        };
        let mut any = false;
        while let Some(event) = client.poll_event() {
            any = true;
            // A connection's slot is its index in the table (see `apply_action`).
            let Some(entry) = self.tables.conns.get_mut(event.conn.conn_slot() as usize) else {
                continue;
            };
            // Only this thread opens connections on this client, so every event is for
            // an entry's current connection; the check guards the table all the same.
            if entry.conn() != Some(event.conn) {
                continue;
            }
            if event.kind == ConnEventKind::Reconnected {
                metrics::connection_reconnected();
            }
            if let Some(ended) = entry.on_event(event.kind) {
                // Reopen it, or give its slot to a leader waiting for one, within the slot.
                self.replan.connection_ended(Instant::now());
                let phase = if ended.was_ready {
                    EndPhase::Established
                } else {
                    EndPhase::Open
                };
                metrics::connection_ended(phase, end_reason(ended.reason));
                tracing::debug!(
                    connection_index = event.conn.conn_slot(),
                    reason = ?ended.reason,
                    "connection ended"
                );
            }
        }
        if any {
            self.update_connection_count();
        }
    }

    /// Switches jetz to the next pending identity, if any. jetz reconnects every
    /// connection in place; their entries stay as they are.
    fn apply_identity_change(&mut self) {
        // Wiped: the seed must not stay in the ring's memory.
        let Some(mut change) = self.identities.pop_wiped() else {
            return;
        };
        // `Identity` zeroes its copy of the seed when jetz is done with it.
        let identity = jetz::Identity::Seed(change.seed);
        change.seed.zeroize();
        // jetz allows one `Client` per client index: drop ours before joining again.
        self.client = None;
        match self.runtime.client(CLIENT_INDEX, identity) {
            Ok(client) => {
                self.client = Some(client);
                // Connections that ended while no client was joined are reopened now.
                self.replan.force_collect();
                tpu_metrics::quic_set_identity(change.pubkey);
                metrics::identity_changed();
                tracing::info!(identity = %change.pubkey, "jetz identity changed");
            }
            Err(error) => {
                tracing::error!(
                    identity = %change.pubkey,
                    %error,
                    "could not rejoin jetz with the new identity; nothing is sent until the next change"
                );
            }
        }
    }

    /// Forwards one request, as jet's `DropExpiredTransactions` and
    /// `TransactionFanout::fwd_tx` do: expiry, duplicate filter, fanout, policies, extra
    /// destinations.
    ///
    /// # Arguments
    ///
    /// * `received` - The request's descriptor; the caller releases its slot after.
    fn forward(&mut self, received: &Received<TxMeta>) {
        let Self {
            client,
            tables,
            requests,
            traces,
            deps,
            current_slot,
            ..
        } = self;
        let meta = &received.meta;
        let slot = *current_slot;
        jet_metrics::sts_received_inc();
        if is_expired(
            &*deps.block_heights,
            &meta.recent_blockhash,
            meta.durable_nonce,
        ) {
            metrics::transaction_dropped(DropReason::Expired);
            tracing::trace!(signature = %meta.signature, "transaction expired, dropping");
            return;
        }
        if record_signature(tables.dedup, &meta.signature, slot) {
            metrics::transaction_dropped(DropReason::Duplicate);
            tracing::trace!(signature = %meta.signature, "transaction already forwarded in this slot, skipping");
            return;
        }

        let mut lookahead = [MaybeUninit::<Pubkey>::uninit(); MAX_FANOUT_LEADERS];
        let leader_count = deps
            .cluster_tpu_info
            .leader_lookahead(fanout_count(deps.fanout, slot), &mut lookahead);
        // SAFETY: `leader_lookahead` initialized the first `leader_count` elements, at most
        // `lookahead.len()`, and `MaybeUninit<Pubkey>` has `Pubkey`'s layout.
        let leaders: &[Pubkey] =
            unsafe { std::slice::from_raw_parts(lookahead.as_ptr().cast(), leader_count) };

        let slot_bytes = requests.slot_bytes(received.slot);
        let wire = &slot_bytes[..received.len as usize];
        let mut policy_buf = [Pubkey::new_from_array([0; 32]); MAX_FORWARDING_POLICIES];
        let mut policy_count = 0;
        for policy in read_policies(slot_bytes, meta.policy_count) {
            policy_buf[policy_count] = policy;
            policy_count += 1;
        }
        let policies = &policy_buf[..policy_count];

        let leader_window = tables.upcoming.len();
        let store = &*deps.policies;
        route_request(
            leaders,
            &deps.extra_fanout,
            |leader| store.is_allowed(policies, leader),
            |route| match route {
                Route::Leader(leader) => {
                    // Its window connection, or an extra destination's to the same
                    // validator when only that one is ready.
                    let entry = leader_connection(tables.conns, leader_window, &leader)
                        .map(|connection_index| &tables.conns[connection_index]);
                    let destination = entry.map_or(
                        UpcomingLeader {
                            pubkey: leader,
                            ..UpcomingLeader::EMPTY
                        },
                        ConnEntry::destination,
                    );
                    send_payload(
                        client.as_mut(),
                        entry.and_then(ConnEntry::ready_conn),
                        wire,
                        PayloadInfo::new(meta, slot, destination),
                        tables.payloads,
                        traces,
                        &deps.activity,
                    );
                }
                Route::Extra(extra_index) => {
                    let entry = &tables.conns[leader_window + extra_index];
                    let destination = match entry.state() {
                        ConnState::Free => UpcomingLeader {
                            pubkey: deps.extra_fanout[extra_index],
                            ..UpcomingLeader::EMPTY
                        },
                        ConnState::Opening | ConnState::Ready | ConnState::Closing => {
                            entry.destination()
                        }
                    };
                    send_payload(
                        client.as_mut(),
                        entry.ready_conn(),
                        wire,
                        PayloadInfo::new(meta, slot, destination),
                        tables.payloads,
                        traces,
                        &deps.activity,
                    );
                }
                Route::Denied(leader) => {
                    jet_metrics::sts_tpu_denied_inc_by(1);
                    metrics::transaction_dropped(DropReason::PolicyDenied);
                    tracing::trace!(signature = %meta.signature, %leader, "transaction is not allowed to be sent to this leader");
                }
                Route::PolicyError(leader) => {
                    jet_metrics::shield_policies_not_found_inc();
                    metrics::transaction_dropped(DropReason::PolicyError);
                    tracing::trace!(signature = %meta.signature, %leader, "shield policy not found, skipping this leader");
                }
            },
        );
    }

    /// Reads every waiting completion: metrics, `/health` activity, trace records.
    fn drain_completions(&mut self) {
        let Some(client) = self.client.as_mut() else {
            return;
        };
        while let Some(done) = client.next_completion() {
            let (outcome, event) = completion_kind(done.outcome);
            metrics::payload_completed(outcome);
            let activity = match done.outcome {
                Outcome::Acked => &self.deps.activity.sent_activity,
                // `ConnBusy` is jet's `RateLimited` (a full per-leader queue), which jet
                // counts as a failure.
                Outcome::Stopped | Outcome::ConnLost | Outcome::Rejected | Outcome::ConnBusy => {
                    &self.deps.activity.failed_activity
                }
            };
            activity.increment_by(Instant::now(), 1);
            let info = &self.tables.payloads[done.payload_slot.index() as usize];
            push_trace(&mut self.traces, info.trace_record(event));
        }
    }

    /// Sets the ready-connection gauge if the count changed.
    fn update_connection_count(&mut self) {
        let ready = self
            .tables
            .conns
            .iter()
            .filter(|entry| entry.state() == ConnState::Ready)
            .count();
        if ready != self.ready_connections {
            self.ready_connections = ready;
            metrics::connection_count_set(ready);
        }
    }
}

/// Pops the next request off the link, leaving its slot taken: the caller never releases
/// it, so a producer still publishing runs out of slots and the pops end after at most the
/// link's slot count.
///
/// # Arguments
///
/// * `requests` - The request link.
///
/// # Returns
///
/// The next request, or [`None`] once the link is empty.
fn pop_unreleased<M: Copy>(requests: &mut LinkConsumer<'_, M>) -> Option<Received<M>> {
    requests.pop()
}

/// Asks jetz to carry out one window action, and records it in the table when jetz
/// accepted it. A refused action is retried at the next plan.
///
/// # Arguments
///
/// * `client` - The joined jetz client.
/// * `conns` - The connection table; entry `i` is jetz connection slot `i`.
/// * `action` - What to do.
fn apply_action(client: &mut Client<'_>, conns: &mut [ConnEntry], action: WindowAction) {
    match action {
        WindowAction::Close { connection_index } => {
            let entry = &mut conns[connection_index as usize];
            let Some(conn) = entry.conn() else {
                return;
            };
            match client.close(conn) {
                Ok(()) => entry.closing(),
                Err(error) => {
                    tracing::warn!(connection_index, %error, "could not close connection; retried at the next slot");
                }
            }
        }
        WindowAction::Open(OpenConnection {
            connection_index,
            destination,
        }) => {
            // The tag is the connection index too, for jetz's own logs.
            match client.open(
                connection_index,
                destination.addr,
                u64::from(connection_index),
            ) {
                Ok(conn) => {
                    conns[connection_index as usize].opened(destination, conn);
                    metrics::connection_opened();
                }
                Err(error) => {
                    tracing::warn!(
                        connection_index,
                        leader = %destination.pubkey,
                        addr = %destination.addr,
                        %error,
                        "could not open connection; retried at the next slot"
                    );
                }
            }
        }
    }
}

/// Hands one payload to jetz on `conn`, or counts why it could not.
///
/// # Arguments
///
/// * `client` - The joined jetz client; [`None`] drops the payload as not ready.
/// * `conn` - The destination's ready connection; [`None`] drops it as not ready.
/// * `wire` - The transaction.
/// * `info` - The payload's description, kept until its completion.
/// * `payloads` - The table indexed by jetz payload slot.
/// * `traces` - Where a drop's trace record goes.
/// * `activity` - `/health`'s activity windows: a payload-slot drop counts as a failure.
fn send_payload(
    client: Option<&mut Client<'_>>,
    conn: Option<jetz::ConnId>,
    wire: &[u8],
    info: PayloadInfo,
    payloads: &mut [PayloadInfo],
    traces: &mut Option<RingProducer<'_, TraceRecord>>,
    activity: &TpuActivityTracker,
) {
    // No connection is jet's `TxDropReason::RemotePeerUnreachable`, which jet's
    // `JetTpuCallback` does not count as a failure (apps/jet/src/bin/jet.rs).
    let (Some(client), Some(conn)) = (client, conn) else {
        metrics::transaction_dropped(DropReason::NotReady);
        push_trace(traces, info.trace_record(TraceEvent::NotReady));
        return;
    };
    match client.send(conn, wire) {
        Ok(payload_slot) => {
            payloads[payload_slot.index() as usize] = info;
            metrics::payload_sent();
        }
        Err(SendError::NoFreeSlot) => {
            metrics::transaction_dropped(DropReason::NoPayloadSlot);
            // jet's equivalent, a full per-leader queue (`TxDropReason::RateLimited`), is
            // a failure for `/health` (apps/jet/src/bin/jet.rs, `JetTpuCallback::call`).
            activity.failed_activity.increment_by(Instant::now(), 1);
            push_trace(traces, info.trace_record(TraceEvent::NoPayloadSlot));
        }
        // The request link carries at most MAX_TRANSACTION_BYTES, asserted to fit above.
        Err(SendError::TooLarge { payload_len }) => {
            unreachable!("a {payload_len}-byte transaction came off the request link")
        }
    }
}

/// Pushes a trace record if tracing is on, counting it when the ring is full.
///
/// # Arguments
///
/// * `traces` - The trace ring, or [`None`] without a trace drain.
/// * `record` - The record.
fn push_trace(traces: &mut Option<RingProducer<'_, TraceRecord>>, record: TraceRecord) {
    if let Some(traces) = traces
        && traces.push(record).is_err()
    {
        metrics::trace_record_dropped();
    }
}

/// Whether a transaction is too old to forward, as jet's `DropExpiredTransactions` decides.
///
/// # Arguments
///
/// * `block_heights` - The confirmed block height and each recent blockhash's.
/// * `recent_blockhash` - The transaction's blockhash.
/// * `durable_nonce` - The transaction uses a durable nonce: its blockhash says nothing.
///
/// # Returns
///
/// `true` if the blockhash's last valid block height (its height, 0 if unknown, plus
/// [`MAX_PROCESSING_AGE`]) is below the confirmed block height (0 if unknown).
fn is_expired(
    block_heights: &dyn BlockHeightService,
    recent_blockhash: &Hash,
    durable_nonce: bool,
) -> bool {
    if durable_nonce {
        return false;
    }
    let current_block_height = block_heights
        .get_block_height_for_commitment(CommitmentLevel::Confirmed)
        .unwrap_or(0);
    let last_valid_block_height = block_heights
        .get_block_height(recent_blockhash)
        .unwrap_or(0)
        + MAX_PROCESSING_AGE as u64;
    last_valid_block_height < current_block_height
}

/// Records `signature` as forwarded in `slot`, unless it already was.
///
/// The table is direct-mapped by the signature's first 8 bytes: a signature evicts
/// whatever shared its entry, so a duplicate whose entry was taken by another signature
/// in the meantime goes through again. An entry of another slot counts as empty, so
/// nothing is cleared when the slot changes.
///
/// # Arguments
///
/// * `dedup` - The table; its length is a power of two.
/// * `signature` - The transaction's first signature.
/// * `slot` - The current slot.
///
/// # Returns
///
/// `true` if `signature` was already recorded in `slot`: a duplicate.
fn record_signature(dedup: &mut [DedupEntry], signature: &Signature, slot: Slot) -> bool {
    let bytes = signature.as_array();
    let mut prefix = [0u8; 8];
    prefix.copy_from_slice(&bytes[..8]);
    // The length is a power of two (`SenderLayout::assert_valid`): the mask is a modulo.
    let entry_index = u64::from_le_bytes(prefix) as usize & (dedup.len() - 1);
    let entry = &mut dedup[entry_index];
    if entry.slot == slot && entry.signature == *bytes {
        return true;
    }
    *entry = DedupEntry {
        signature: *bytes,
        slot,
    };
    false
}

/// How many leader rounds past the current one get a transaction, as jet's `fwd_tx`
/// decides; [`UpcomingLeaderSchedule::leader_lookahead`] then returns up to one more
/// leader, the current one included.
///
/// # Arguments
///
/// * `fanout` - The configured fanout.
/// * `slot` - The current slot.
///
/// # Returns
///
/// For the smart fanout, 1 in the first half of a 4-slot leader round and 2 in the
/// second; a custom count, at least 1.
fn fanout_count(fanout: FanoutConfig, slot: Slot) -> usize {
    #[allow(deprecated)]
    match fanout {
        FanoutConfig::Custom(count) => count.max(1),
        // Fan out only once half of the current leader's round has passed.
        FanoutConfig::SmartFanout => {
            if slot % 4 < 2 {
                1
            } else {
                2
            }
        }
    }
}

/// One step of forwarding a transaction, from [`route_request`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Route {
    /// Send to this leader.
    Leader(Pubkey),
    /// The transaction's policies forbid this leader.
    Denied(Pubkey),
    /// The policy store could not answer for this leader; skip it.
    PolicyError(Pubkey),
    /// Send to this extra destination, by its index in the extra fanout.
    Extra(usize),
}

/// Decides where a transaction goes, as jet's `fwd_tx` does: each leader its policies
/// allow, then each extra destination not already sent to as an allowed leader.
///
/// A leader holding two of the looked-ahead rounds is routed twice, as in jet.
///
/// # Arguments
///
/// * `leaders` - The looked-ahead leaders, at most [`MAX_FANOUT_LEADERS`].
/// * `extra_fanout` - The extra destinations.
/// * `is_allowed` - The policy check for one leader.
/// * `on_route` - Called with each step, in order.
///
/// # Panics
///
/// Panics if `leaders` holds more than [`MAX_FANOUT_LEADERS`].
fn route_request<E>(
    leaders: &[Pubkey],
    extra_fanout: &[Pubkey],
    mut is_allowed: impl FnMut(&Pubkey) -> Result<bool, E>,
    mut on_route: impl FnMut(Route),
) {
    assert!(
        leaders.len() <= MAX_FANOUT_LEADERS,
        "fanout count cannot exceed 8"
    );
    // Bit `i` is set once leader `i` was routed to.
    let mut sent_mask: u8 = 0;
    for (leader_index, leader) in leaders.iter().enumerate() {
        match is_allowed(leader) {
            Ok(true) => {
                sent_mask |= 1 << leader_index;
                on_route(Route::Leader(*leader));
            }
            Ok(false) => on_route(Route::Denied(*leader)),
            Err(_) => on_route(Route::PolicyError(*leader)),
        }
    }
    for (extra_index, extra) in extra_fanout.iter().enumerate() {
        let already_sent = leaders
            .iter()
            .enumerate()
            .any(|(leader_index, leader)| sent_mask & (1 << leader_index) != 0 && leader == extra);
        if !already_sent {
            on_route(Route::Extra(extra_index));
        }
    }
}

/// The metric and trace event of a jetz outcome.
///
/// # Arguments
///
/// * `outcome` - What jetz reported.
///
/// # Returns
///
/// The same outcome as a metric label and as a trace event.
const fn completion_kind(outcome: Outcome) -> (PayloadOutcome, TraceEvent) {
    match outcome {
        Outcome::Acked => (PayloadOutcome::Acked, TraceEvent::Acked),
        Outcome::Stopped => (PayloadOutcome::Stopped, TraceEvent::Stopped),
        Outcome::ConnLost => (PayloadOutcome::ConnLost, TraceEvent::ConnLost),
        Outcome::Rejected => (PayloadOutcome::Rejected, TraceEvent::Rejected),
        Outcome::ConnBusy => (PayloadOutcome::ConnBusy, TraceEvent::ConnBusy),
    }
}

/// The metric label of a jetz end reason; error codes are dropped.
///
/// # Arguments
///
/// * `reason` - What jetz reported.
///
/// # Returns
///
/// The same reason, as a metric label.
const fn end_reason(reason: jetz::EndReason) -> EndReason {
    match reason {
        jetz::EndReason::SetupFailed => EndReason::SetupFailed,
        jetz::EndReason::HandshakeTimeout => EndReason::HandshakeTimeout,
        jetz::EndReason::IdleTimeout => EndReason::IdleTimeout,
        jetz::EndReason::PeerClosed { .. } => EndReason::PeerClosed,
        jetz::EndReason::PeerError { .. } => EndReason::PeerError,
        jetz::EndReason::ProtocolError => EndReason::ProtocolError,
        jetz::EndReason::Local => EndReason::Local,
    }
}

#[cfg(test)]
mod tests {
    use {
        super::*,
        crate::carve::REGION_ALIGN,
        std::{cell::Cell, collections::HashMap, net::SocketAddr},
    };

    fn region(len: usize) -> &'static mut [u8] {
        let slab = vec![0u8; len + REGION_ALIGN].leak();
        let offset = slab.as_ptr().align_offset(REGION_ALIGN);
        &mut slab[offset..offset + len]
    }

    const LAYOUT: SenderLayout = SenderLayout {
        dedup_capacity: 64,
        payload_slots: 16,
        leader_window: 10,
        extra_destinations: 2,
    };

    fn pubkey(byte: u8) -> Pubkey {
        Pubkey::new_from_array([byte; 32])
    }

    /// A signature whose first 8 bytes (the dedup index) are `prefix` and the rest `fill`.
    fn signature(prefix: u64, fill: u8) -> Signature {
        let mut bytes = [fill; 64];
        bytes[..8].copy_from_slice(&prefix.to_le_bytes());
        Signature::from(bytes)
    }

    // Layout

    #[test]
    fn footprint_is_exactly_what_format_carves() {
        let mut footprint = Footprint::default();
        LAYOUT.add_to(&mut footprint);
        let total = footprint.total();
        let tables = LAYOUT.format(&mut Carver::new(region(total))).unwrap();
        assert_eq!(tables.dedup.len(), 64);
        assert_eq!(tables.payloads.len(), 16);
        assert_eq!(tables.conns.len(), 12);
        assert_eq!(tables.upcoming.len(), 10);
        assert_eq!(tables.actions.len(), 10);
        assert!(tables.dedup.iter().all(|entry| *entry == DedupEntry::EMPTY));
        assert!(tables.conns.iter().all(|entry| *entry == ConnEntry::EMPTY));
        assert!(matches!(
            LAYOUT.format(&mut Carver::new(region(total - 1))),
            Err(CarveError::TooSmall { .. })
        ));
    }

    #[test]
    fn conns_per_client_counts_window_and_extras() {
        assert_eq!(LAYOUT.conns_per_client(), 12);
    }

    #[test]
    fn empty_window_and_no_extras_still_lay_out() {
        let layout = SenderLayout {
            dedup_capacity: 1,
            payload_slots: 1,
            leader_window: 0,
            extra_destinations: 0,
        };
        let mut footprint = Footprint::default();
        layout.add_to(&mut footprint);
        let tables = layout
            .format(&mut Carver::new(region(footprint.total().max(1))))
            .unwrap();
        assert!(tables.conns.is_empty());
    }

    #[test]
    #[should_panic(expected = "dedup capacity 48 is not a power of two")]
    fn dedup_capacity_not_a_power_of_two_panics_when_sizing() {
        let layout = SenderLayout {
            dedup_capacity: 48,
            ..LAYOUT
        };
        layout.add_to(&mut Footprint::default());
    }

    #[test]
    #[should_panic(expected = "dedup capacity 0 is not a power of two")]
    fn zero_dedup_capacity_panics_when_formatting() {
        let layout = SenderLayout {
            dedup_capacity: 0,
            ..LAYOUT
        };
        let _ = layout.format(&mut Carver::new(region(REGION_ALIGN)));
    }

    // Dedup

    #[test]
    fn same_signature_in_the_same_slot_is_a_duplicate() {
        let mut dedup = [DedupEntry::EMPTY; 8];
        let sig = signature(3, 1);
        assert!(!record_signature(&mut dedup, &sig, 100));
        assert!(record_signature(&mut dedup, &sig, 100));
        assert!(record_signature(&mut dedup, &sig, 100));
    }

    #[test]
    fn same_signature_in_the_next_slot_is_forwarded_again() {
        let mut dedup = [DedupEntry::EMPTY; 8];
        let sig = signature(3, 1);
        assert!(!record_signature(&mut dedup, &sig, 100));
        assert!(!record_signature(&mut dedup, &sig, 101));
        assert!(record_signature(&mut dedup, &sig, 101));
        // Going back to an older slot is not a duplicate either: the entry is of 101.
        assert!(!record_signature(&mut dedup, &sig, 100));
    }

    #[test]
    fn colliding_signature_overwrites_the_entry() {
        let mut dedup = [DedupEntry::EMPTY; 8];
        // Prefixes 3 and 11 share entry 3 of 8.
        let first = signature(3, 1);
        let second = signature(11, 2);
        assert!(!record_signature(&mut dedup, &first, 100));
        assert!(!record_signature(&mut dedup, &second, 100));
        // `first` was evicted: it goes through again.
        assert!(!record_signature(&mut dedup, &first, 100));
        // Different signatures in different entries do not interfere.
        let other = signature(4, 1);
        assert!(!record_signature(&mut dedup, &other, 100));
        assert!(record_signature(&mut dedup, &first, 100));
    }

    #[test]
    fn signatures_differing_only_past_the_prefix_are_not_duplicates() {
        let mut dedup = [DedupEntry::EMPTY; 8];
        assert!(!record_signature(&mut dedup, &signature(3, 1), 100));
        assert!(!record_signature(&mut dedup, &signature(3, 2), 100));
    }

    #[test]
    fn empty_entry_is_not_a_duplicate_of_the_zero_signature() {
        let mut dedup = [DedupEntry::EMPTY; 1];
        assert!(!record_signature(
            &mut dedup,
            &Signature::from([0u8; 64]),
            0
        ));
    }

    // Fanout

    #[test]
    fn smart_fanout_widens_in_the_second_half_of_a_round() {
        let counts: Vec<_> = (100..108)
            .map(|slot| fanout_count(FanoutConfig::SmartFanout, slot))
            .collect();
        assert_eq!(counts, [1, 1, 2, 2, 1, 1, 2, 2]);
    }

    #[test]
    #[allow(deprecated)]
    fn custom_fanout_is_at_least_one() {
        assert_eq!(fanout_count(FanoutConfig::Custom(0), 7), 1);
        assert_eq!(fanout_count(FanoutConfig::Custom(1), 7), 1);
        assert_eq!(fanout_count(FanoutConfig::Custom(8), 7), 8);
    }

    // Expiry

    struct Heights {
        confirmed: Option<u64>,
        blockhashes: HashMap<Hash, u64>,
    }

    impl BlockHeightService for Heights {
        fn get_block_height(&self, blockhash: &Hash) -> Option<u64> {
            self.blockhashes.get(blockhash).copied()
        }

        fn get_block_height_for_commitment(&self, commitment: CommitmentLevel) -> Option<u64> {
            assert_eq!(commitment, CommitmentLevel::Confirmed);
            self.confirmed
        }
    }

    fn heights(confirmed: Option<u64>, blockhash_height: u64) -> (Heights, Hash) {
        let blockhash = Hash::new_from_array([7; 32]);
        let heights = Heights {
            confirmed,
            blockhashes: HashMap::from([(blockhash, blockhash_height)]),
        };
        (heights, blockhash)
    }

    #[test]
    fn last_valid_height_equal_to_current_is_not_expired_and_one_past_is() {
        let age = MAX_PROCESSING_AGE as u64;
        let (at_limit, blockhash) = heights(Some(1000 + age), 1000);
        assert!(!is_expired(&at_limit, &blockhash, false));
        let (past_limit, blockhash) = heights(Some(1001 + age), 1000);
        assert!(is_expired(&past_limit, &blockhash, false));
    }

    #[test]
    fn durable_nonce_skips_the_expiry_check() {
        let (past_limit, blockhash) = heights(Some(1_000_000), 1);
        assert!(!is_expired(&past_limit, &blockhash, true));
    }

    #[test]
    fn unknown_blockhash_counts_as_height_zero() {
        let age = MAX_PROCESSING_AGE as u64;
        let (young_chain, _) = heights(Some(age), 0);
        let unknown = Hash::new_from_array([9; 32]);
        assert!(!is_expired(&young_chain, &unknown, false));
        let (old_chain, _) = heights(Some(age + 1), 0);
        assert!(is_expired(&old_chain, &unknown, false));
    }

    #[test]
    fn unknown_current_height_expires_nothing() {
        let (no_height, _) = heights(None, 0);
        assert!(!is_expired(
            &no_height,
            &Hash::new_from_array([9; 32]),
            false
        ));
    }

    // Routing

    fn route(
        leaders: &[Pubkey],
        extra_fanout: &[Pubkey],
        verdict: impl Fn(&Pubkey) -> Result<bool, ()>,
    ) -> Vec<Route> {
        let mut routes = Vec::new();
        route_request(leaders, extra_fanout, verdict, |route| routes.push(route));
        routes
    }

    #[test]
    fn allowed_leaders_are_routed_in_order_then_extras() {
        let routes = route(&[pubkey(1), pubkey(2)], &[pubkey(9)], |_| Ok(true));
        assert_eq!(
            routes,
            [
                Route::Leader(pubkey(1)),
                Route::Leader(pubkey(2)),
                Route::Extra(0)
            ]
        );
    }

    #[test]
    fn denied_and_failed_policy_checks_skip_only_that_leader() {
        let routes = route(
            &[pubkey(1), pubkey(2), pubkey(3)],
            &[],
            |leader| match leader.as_array()[0] {
                1 => Ok(false),
                2 => Err(()),
                _ => Ok(true),
            },
        );
        assert_eq!(
            routes,
            [
                Route::Denied(pubkey(1)),
                Route::PolicyError(pubkey(2)),
                Route::Leader(pubkey(3)),
            ]
        );
    }

    #[test]
    fn extra_already_sent_as_an_allowed_leader_is_skipped() {
        let routes = route(&[pubkey(1)], &[pubkey(1), pubkey(9)], |_| Ok(true));
        assert_eq!(routes, [Route::Leader(pubkey(1)), Route::Extra(1)]);
    }

    #[test]
    fn extra_that_was_a_denied_leader_still_gets_it() {
        // As in jet: extras are not policy-checked, and only an allowed leader counts as
        // sent.
        let routes = route(&[pubkey(1)], &[pubkey(1)], |_| Ok(false));
        assert_eq!(routes, [Route::Denied(pubkey(1)), Route::Extra(0)]);
    }

    #[test]
    fn leader_holding_two_rounds_is_routed_twice_as_in_jet() {
        let routes = route(&[pubkey(1), pubkey(1)], &[], |_| Ok(true));
        assert_eq!(routes, [Route::Leader(pubkey(1)), Route::Leader(pubkey(1))]);
    }

    #[test]
    fn no_leaders_still_routes_the_extras() {
        let checks = Cell::new(0);
        let routes = route(&[], &[pubkey(9)], |_| {
            checks.set(checks.get() + 1);
            Ok(true)
        });
        assert_eq!(routes, [Route::Extra(0)]);
        assert_eq!(checks.get(), 0);
    }

    #[test]
    fn eight_leaders_fit_the_mask() {
        let leaders: Vec<_> = (1..=8).map(pubkey).collect();
        let routes = route(&leaders, &[pubkey(8)], |_| Ok(true));
        assert_eq!(routes.len(), 8);
    }

    #[test]
    #[should_panic(expected = "fanout count cannot exceed 8")]
    fn nine_leaders_panic() {
        let leaders: Vec<_> = (1..=9).map(pubkey).collect();
        route(&leaders, &[], |_| Ok(true));
    }

    // Shutdown drain

    #[test]
    fn drain_ends_after_the_slot_count_even_if_the_producer_keeps_publishing() {
        use crate::link::slot_link::{self, LinkProducer, SlotLinkLayout};
        let layout = SlotLinkLayout {
            slot_count: 4,
            slot_size: 64,
        };
        let mut footprint = Footprint::default();
        layout.add_to::<u64>(&mut footprint);
        let mut carver = Carver::new(region(footprint.total()));
        let (mut producer, mut consumer) = slot_link::format::<u64>(&mut carver, &layout).unwrap();
        let publish = |producer: &mut LinkProducer<'_, u64>, meta: u64| {
            producer.claim().map(|slot| slot.publish(0, meta)).is_some()
        };
        // Normal operation first: one request routed and released.
        assert!(publish(&mut producer, 0));
        let routed = consumer.pop().unwrap();
        consumer.release(routed.slot);
        // Two requests waiting when `stop` is seen.
        assert!(publish(&mut producer, 1));
        assert!(publish(&mut producer, 2));
        let mut drained = Vec::new();
        let mut next_meta = 3;
        while let Some(received) = pop_unreleased(&mut consumer) {
            drained.push(received.meta);
            // A producer that did not stop publishes after every pop, as long as it can.
            if publish(&mut producer, next_meta) {
                next_meta += 1;
            }
        }
        // Every request waiting is routed, then at most the slot count in all.
        assert_eq!(drained, [1, 2, 3, 4]);
        assert!(
            !publish(&mut producer, 99),
            "every slot is held by the drain"
        );
        assert_eq!(pop_unreleased(&mut consumer), None);
    }

    #[test]
    fn drain_of_an_empty_link_routes_nothing() {
        use crate::link::slot_link::{self, SlotLinkLayout};
        let layout = SlotLinkLayout {
            slot_count: 1,
            slot_size: 64,
        };
        let mut footprint = Footprint::default();
        layout.add_to::<u64>(&mut footprint);
        let mut carver = Carver::new(region(footprint.total()));
        let (_producer, mut consumer) = slot_link::format::<u64>(&mut carver, &layout).unwrap();
        assert_eq!(pop_unreleased(&mut consumer), None);
    }

    // Payloads, completions, connection ends

    #[test]
    fn payload_info_describes_the_request_in_its_trace_record() {
        let meta = TxMeta {
            signature: signature(5, 6),
            signer: pubkey(2),
            recent_blockhash: Hash::default(),
            durable_nonce: false,
            x_request_id: Some(Uuid::from_u128(1)),
            x_subscription_id: Some(Uuid::from_u128(2)),
            policy_count: 0,
        };
        let destination = UpcomingLeader {
            pubkey: pubkey(3),
            addr: SocketAddr::from(([10, 0, 0, 3], 8009)),
        };
        let record = PayloadInfo::new(&meta, 42, destination).trace_record(TraceEvent::Stopped);
        assert_eq!(record.info.signature, meta.signature);
        assert_eq!(record.info.signer, meta.signer);
        assert_eq!(record.info.send_at_slot, 42);
        assert_eq!(record.info.x_request_id, meta.x_request_id);
        assert_eq!(record.info.x_subscription_id, meta.x_subscription_id);
        assert_eq!(record.leader, destination.pubkey);
        assert_eq!(record.leader_addr, destination.addr);
        assert_eq!(record.event, TraceEvent::Stopped);
    }

    #[test]
    fn full_trace_ring_drops_and_counts_the_record() {
        use crate::link::ring::{self, RingLayout};
        metrics::init();
        let layout = RingLayout { depth: 1 };
        let mut footprint = Footprint::default();
        layout.add_to::<TraceRecord>(&mut footprint);
        let mut carver = Carver::new(region(footprint.total()));
        let (producer, mut consumer) = ring::format::<TraceRecord>(&mut carver, &layout).unwrap();
        let mut traces = Some(producer);
        let record = PayloadInfo::EMPTY.trace_record(TraceEvent::Acked);
        push_trace(&mut traces, record);
        // One past full: dropped, not blocking.
        push_trace(
            &mut traces,
            PayloadInfo::EMPTY.trace_record(TraceEvent::NotReady),
        );
        assert_eq!(
            consumer.pop().map(|record| record.event),
            Some(TraceEvent::Acked)
        );
        assert!(consumer.pop().is_none());
        // Without a trace drain nothing happens.
        push_trace(&mut None, record);
    }

    #[test]
    fn payload_without_a_client_or_connection_is_dropped_as_not_ready() {
        use crate::link::ring::{self, RingLayout};
        metrics::init();
        let layout = RingLayout { depth: 4 };
        let mut footprint = Footprint::default();
        layout.add_to::<TraceRecord>(&mut footprint);
        let mut carver = Carver::new(region(footprint.total()));
        let (producer, mut consumer) = ring::format::<TraceRecord>(&mut carver, &layout).unwrap();
        let mut traces = Some(producer);
        let mut payloads = [PayloadInfo::EMPTY; 2];
        let activity = TpuActivityTracker::default();
        let destination = UpcomingLeader {
            pubkey: pubkey(3),
            addr: SocketAddr::from(([10, 0, 0, 3], 8009)),
        };
        let info = PayloadInfo {
            destination,
            ..PayloadInfo::EMPTY
        };
        // No jetz client (a failed rejoin) and no ready connection: it never reaches jetz.
        send_payload(
            None,
            None,
            b"wire",
            info,
            &mut payloads,
            &mut traces,
            &activity,
        );
        let record = consumer.pop().expect("a NotReady trace record");
        assert_eq!(record.event, TraceEvent::NotReady);
        assert_eq!(record.leader, destination.pubkey);
        assert_eq!(record.leader_addr, destination.addr);
        assert!(consumer.pop().is_none(), "one record per drop");
        // The payload table is untouched, and as in jet an unreachable leader is not a
        // `/health` failure.
        assert!(
            payloads
                .iter()
                .all(|payload| *payload == PayloadInfo::EMPTY)
        );
        let now = Instant::now();
        assert_eq!(activity.failed_activity.count_in_window(now), 0);
        assert_eq!(activity.sent_activity.count_in_window(now), 0);
    }

    #[test]
    fn every_outcome_maps_to_its_metric_and_trace_event() {
        assert_eq!(
            completion_kind(Outcome::Acked),
            (PayloadOutcome::Acked, TraceEvent::Acked)
        );
        assert_eq!(
            completion_kind(Outcome::Stopped),
            (PayloadOutcome::Stopped, TraceEvent::Stopped)
        );
        assert_eq!(
            completion_kind(Outcome::ConnLost),
            (PayloadOutcome::ConnLost, TraceEvent::ConnLost)
        );
        assert_eq!(
            completion_kind(Outcome::Rejected),
            (PayloadOutcome::Rejected, TraceEvent::Rejected)
        );
        assert_eq!(
            completion_kind(Outcome::ConnBusy),
            (PayloadOutcome::ConnBusy, TraceEvent::ConnBusy)
        );
    }

    #[test]
    fn every_end_reason_maps_to_its_label() {
        let cases = [
            (jetz::EndReason::SetupFailed, EndReason::SetupFailed),
            (
                jetz::EndReason::HandshakeTimeout,
                EndReason::HandshakeTimeout,
            ),
            (jetz::EndReason::IdleTimeout, EndReason::IdleTimeout),
            (
                jetz::EndReason::PeerClosed { error_code: 7 },
                EndReason::PeerClosed,
            ),
            (
                jetz::EndReason::PeerError { error_code: 0x100 },
                EndReason::PeerError,
            ),
            (jetz::EndReason::ProtocolError, EndReason::ProtocolError),
            (jetz::EndReason::Local, EndReason::Local),
        ];
        for (reason, label) in cases {
            assert_eq!(end_reason(reason), label);
        }
    }
}
