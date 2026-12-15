//! The sender thread: takes validated transactions off the request link, drops the expired
//! and duplicate ones, picks their leaders and hands them to jetz, keeping jetz connected
//! to the next few distinct upcoming leaders only.
//!
//! ```ignore
//! let tables = SenderTables::new(mem, &params)?; // mem: its placement in the region
//! let mut sender = Sender::new(&runtime, identity, tables, requests_in, identities_in,
//!                              traces_out, deps)?;
//! sender.run(&stop); // busy-polls until `stop` is set
//! ```
//!
//! # Which function to call
//!
//! | Goal | Call |
//! |---|---|
//! | Size the thread's tables, to place them | [`SenderTables::footprint`]`(&params)`, at [`SenderTables::ALIGNMENT`] |
//! | Format them | [`SenderTables::new`]`(mem, &params)` |
//! | The connection slots jetz must give the client | [`SenderParams::conns_per_client`] |
//! | Join jetz and get ready | [`Sender::new`] |
//! | Run the thread, then route what is left on the link | [`Sender::run`]`(&stop)` |
//!
//! # Contract
//!
//! * **jetz is sized from the same params.** [`jetz::Config::conns_per_client`] must be
//!   [`SenderParams::conns_per_client`] and [`jetz::Config::payload_slots`] must be
//!   [`SenderParams::payload_slots`]; [`Sender::new`] panics otherwise.
//! * **The window should cover the fanout.** A transaction goes to the leaders of the next
//!   `fanout + 1` leader rounds, and only those with a ready connection get it: keep
//!   [`SenderParams::leader_window`] at least that many leaders (3 for the smart fanout).
//! * **Nothing waits.** A transaction with no ready connection or no free jetz payload
//!   slot is dropped for that leader and counted
//!   ([`metrics::transaction_dropped`]); a full trace
//!   ring drops the record. Neither end of a link ever blocks the loop.
//! * **The window moves with the slot.** Connections are opened and closed when
//!   [`ClusterTpuInfo::latest_seen_slot`] changes, and [`window::REOPEN_DELAY`] after a
//!   connection ended, so a leader whose connection dropped mid-slot is reopened within the
//!   slot ([`window::ReplanSchedule`]).
//! * **Set `stop` after both producers have stopped.** [`Sender::run`] routes every
//!   request still on the request link and wipes every identity change still on the
//!   identity link (without applying it) once it sees `stop`, then returns: stop and join the ingress and admin
//!   threads first, then set `stop` with [`Ordering::Release`]. Anything published after
//!   that drain is neither routed nor wiped, and payloads still in flight in jetz are not
//!   awaited (dropping the runtime drops them).
//!
//! Each pass of [`Sender::run`]: the window if a plan is due, connection events, one
//! identity change, up to [`REQUEST_BATCH`] requests, then every completion.

pub mod window;

use {
    crate::{
        link::{
            ring::RingProducer,
            slot_link::{LinkConsumer, Received},
        },
        mem::layout::{FormatError, Formatter, Layout, LayoutError, Placement},
        messages::{
            IDENTITY_SEED_BYTES, IdentityChange, MAX_FORWARDING_POLICIES, MAX_TRANSACTION_BYTES,
            RequestView, TraceEvent, TraceRecord, TxMeta,
        },
        metrics::{self, DropReason, EndPhase, EndReason, PayloadOutcome},
    },
    jetz::{Client, ConnEventKind, Outcome, SendError},
    solana_clock::{MAX_PROCESSING_AGE, Slot},
    solana_hash::Hash,
    solana_pubkey::Pubkey,
    solana_signature::Signature,
    std::{
        mem::{MaybeUninit, align_of},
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

/// Entries per bucket of the duplicate filter: its associativity.
pub const DEDUP_WAYS: usize = 4;

/// One entry of the duplicate filter: a signature's tag (its bytes 8..16; bytes 0..8 pick
/// the bucket) and the slot it was seen in. An entry of another slot counts as empty.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DedupEntry {
    tag: u64,
    slot: Slot,
}

impl DedupEntry {
    /// An empty entry, to initialize the table with.
    pub const EMPTY: Self = Self {
        tag: 0,
        // No transaction is ever forwarded at this slot.
        slot: Slot::MAX,
    };
}

/// One set of the duplicate filter: [`DEDUP_WAYS`] entries in one 64-byte hardware cache
/// line, so a lookup reads one line. Aligned to 64, not to the crate's
/// [`CACHE_LINE`](crate::link::CACHE_LINE) padding: only the sender thread uses the table,
/// so there is no false sharing to keep apart.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(C, align(64))]
pub struct DedupBucket {
    entries: [DedupEntry; DEDUP_WAYS],
}

const _: () = assert!(size_of::<DedupBucket>() == 64);
const _: () = assert!(DEDUP_WAYS.is_power_of_two());

impl DedupBucket {
    /// An empty bucket, to initialize the table with.
    pub const EMPTY: Self = Self {
        entries: [DedupEntry::EMPTY; DEDUP_WAYS],
    };
}

/// What the sender remembers about one payload in flight in jetz, to describe its
/// completion to the trace drains. Indexed by [`jetz::PayloadSlotId::index`].
///
/// # Examples
///
/// ```ignore
/// // On a successful send:
/// payloads[payload_slot.index() as usize] = PayloadInfo::new(&request, slot, destination);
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

    /// Describes `request`, forwarded in `slot`, on its way to `destination`. Reads its
    /// signature, fee payer and client ids from the slot.
    fn new(request: &RequestView<'_>, slot: Slot, destination: UpcomingLeader) -> Self {
        Self {
            signature: *request.signature().as_array(),
            send_at_slot: slot,
            x_request_id: request.x_request_id(),
            x_subscription_id: request.x_subscription_id(),
            signer: request.signer(),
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

/// The sizes the sender's tables are built from. Also sizes jetz's client
/// ([`SenderParams::conns_per_client`], [`SenderParams::payload_slots`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SenderParams {
    /// Signatures remembered to drop duplicates within a slot: a power of two, at least
    /// [`DEDUP_WAYS`].
    pub dedup_capacity: u32,
    /// jetz payload slots: [`jetz::Config::payload_slots`].
    pub payload_slots: u32,
    /// Distinct upcoming leaders kept connected, the current one included.
    pub leader_window: u32,
    /// Extra fanout destinations, each with a connection of its own:
    /// [`SenderDeps::extra_fanout`]`.len()`.
    pub extra_destinations: u32,
}

impl SenderParams {
    /// The connection slots the jetz client needs: one per window leader, one per extra
    /// destination. Set [`jetz::Config::conns_per_client`] to it.
    ///
    /// # Returns
    ///
    /// `leader_window + extra_destinations`.
    pub const fn conns_per_client(&self) -> u32 {
        self.leader_window + self.extra_destinations
    }
}

/// Why the sender's tables could not be placed or formatted.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum SenderTablesError {
    /// The dedup table must have a power-of-two number of entries, at least
    /// [`DEDUP_WAYS`], so it splits into a power-of-two number of buckets and a
    /// signature's prefix masks to one.
    #[error("dedup capacity {0} is not a power of two of at least {DEDUP_WAYS}")]
    DedupCapacity(u32),
    /// The footprint overflows `usize`.
    #[error(transparent)]
    Layout(#[from] LayoutError),
    /// The memory given to [`SenderTables::new`] is too small or misaligned.
    #[error(transparent)]
    Format(#[from] FormatError),
}

/// Where the sender's tables go inside their memory, from its start.
#[derive(Debug, Clone, Copy)]
struct SenderTablesPlacements {
    /// `dedup_capacity / DEDUP_WAYS` [`DedupBucket`]s.
    dedup: Placement,
    /// `payload_slots` [`PayloadInfo`]s.
    payloads: Placement,
    /// [`SenderParams::conns_per_client`] [`ConnEntry`]s.
    conns: Placement,
    /// `leader_window` [`UpcomingLeader`]s.
    upcoming: Placement,
    /// `leader_window` [`WindowAction`]s.
    actions: Placement,
}

/// Places the sender's tables. [`SenderTables::footprint`] and [`SenderTables::new`] both
/// use it, so the size computed is the size formatted.
///
/// # Arguments
///
/// * `params` - The tables' sizes.
///
/// # Returns
///
/// The layout of the tables (their footprint and alignment) and their placements.
///
/// # Errors
///
/// [`SenderTablesError::DedupCapacity`] if `dedup_capacity` is not a power of two of at
/// least [`DEDUP_WAYS`]; [`SenderTablesError::Layout`] if the size overflows `usize`.
fn place_sender_tables(
    params: SenderParams,
) -> Result<(Layout, SenderTablesPlacements), SenderTablesError> {
    let dedup_capacity = params.dedup_capacity as usize;
    if !dedup_capacity.is_power_of_two() || dedup_capacity < DEDUP_WAYS {
        return Err(SenderTablesError::DedupCapacity(params.dedup_capacity));
    }
    let leader_window = params.leader_window as usize;
    let mut layout = Layout::new();
    let placements = SenderTablesPlacements {
        dedup: layout.place_array::<DedupBucket>(dedup_capacity / DEDUP_WAYS)?,
        payloads: layout.place_array::<PayloadInfo>(params.payload_slots as usize)?,
        conns: layout.place_array::<ConnEntry>(params.conns_per_client() as usize)?,
        upcoming: layout.place_array::<UpcomingLeader>(leader_window)?,
        actions: layout.place_array::<WindowAction>(leader_window)?,
    };
    Ok((layout, placements))
}

/// The larger of two alignments.
///
/// # Arguments
///
/// * `a` - One alignment.
/// * `b` - The other.
///
/// # Returns
///
/// `a` or `b`, whichever is larger.
const fn max_alignment(a: usize, b: usize) -> usize {
    if a > b { a } else { b }
}

/// The sender's tables: the duplicate filter, one entry per jetz payload slot and per
/// connection slot, and the window's leaders and plan. Formatted at startup by
/// [`SenderTables::new`]; the sender thread is its only user, so the formatted tables are
/// their own handle.
///
/// # Examples
///
/// ```ignore
/// let params = SenderParams {
///     dedup_capacity: 1 << 16,
///     payload_slots: jetz_config.payload_slots,
///     leader_window: 8,
///     extra_destinations: extra_fanout.len() as u32,
/// };
/// jetz_config.conns_per_client = params.conns_per_client();
/// let placement = layout.place(SenderTables::ALIGNMENT, SenderTables::footprint(&params)?)?;
/// // ... once the region is mapped:
/// let tables = SenderTables::new(formatter.bytes(placement)?, &params)?;
/// let sender = Sender::new(&runtime, identity, tables, requests_in, identities_in, traces_out, deps)?;
/// ```
pub struct SenderTables<'a> {
    /// The duplicate filter, 4-way set-associative by signature; a power-of-two number of
    /// buckets.
    dedup: &'a mut [DedupBucket],
    /// One entry per jetz payload slot.
    payloads: &'a mut [PayloadInfo],
    /// One entry per jetz connection slot: the window's, then the extra destinations'.
    conns: &'a mut [ConnEntry],
    /// The window's leaders, rebuilt at each slot change; its length is the window size.
    upcoming: &'a mut [UpcomingLeader],
    /// The window plan's actions.
    actions: &'a mut [WindowAction],
}

impl<'a> SenderTables<'a> {
    /// The alignment the tables' memory must start at: the largest of their entries'.
    pub const ALIGNMENT: usize = max_alignment(
        max_alignment(
            max_alignment(align_of::<DedupBucket>(), align_of::<PayloadInfo>()),
            max_alignment(align_of::<ConnEntry>(), align_of::<UpcomingLeader>()),
        ),
        align_of::<WindowAction>(),
    );

    /// The bytes the tables of `params` need, from their start at
    /// [`SenderTables::ALIGNMENT`].
    ///
    /// # Arguments
    ///
    /// * `params` - The tables' sizes.
    ///
    /// # Returns
    ///
    /// The tables' footprint.
    ///
    /// # Errors
    ///
    /// [`SenderTablesError::DedupCapacity`] if [`SenderParams::dedup_capacity`] is not a
    /// power of two of at least [`DEDUP_WAYS`]; [`SenderTablesError::Layout`] if the size
    /// overflows `usize`.
    pub fn footprint(params: &SenderParams) -> Result<usize, SenderTablesError> {
        Ok(place_sender_tables(*params)?.0.footprint())
    }

    /// Formats the tables in `mem`, every entry empty.
    ///
    /// # Arguments
    ///
    /// * `mem` - At least [`SenderTables::footprint`]`(params)` bytes, starting at a multiple
    ///   of [`SenderTables::ALIGNMENT`]. Its contents do not matter.
    /// * `params` - The tables' sizes.
    ///
    /// # Returns
    ///
    /// The tables, to pass to [`Sender::new`].
    ///
    /// # Errors
    ///
    /// As [`SenderTables::footprint`], plus [`SenderTablesError::Format`] if `mem` is too
    /// small or misaligned. Nothing is written on an error.
    pub fn new(mem: &'a mut [u8], params: &SenderParams) -> Result<Self, SenderTablesError> {
        let (layout, placements) = place_sender_tables(*params)?;
        let mut formatter = Formatter::new(mem, &layout)?;
        Ok(Self {
            dedup: formatter.array(placements.dedup, DedupBucket::EMPTY)?,
            payloads: formatter.array(placements.payloads, PayloadInfo::EMPTY)?,
            conns: formatter.array(placements.conns, ConnEntry::EMPTY)?,
            upcoming: formatter.array(placements.upcoming, UpcomingLeader::EMPTY)?,
            actions: formatter.array(
                placements.actions,
                WindowAction::Close {
                    connection_index: 0,
                },
            )?,
        })
    }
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
///         let mut sender = Sender::new(&runtime, identity, formatted.sender_tables,
///             requests_in, identities_in, traces_out, deps)?;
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
    identities: LinkConsumer<'a, IdentityChange>,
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
    /// * `runtime` - jetz, started with [`SenderParams::conns_per_client`] connections and
    ///   [`SenderParams::payload_slots`] payload slots per client.
    /// * `identity` - The identity the connections present.
    /// * `tables` - From [`SenderTables::new`].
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
        identities: LinkConsumer<'a, IdentityChange>,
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
            "the tables' extra destinations must be extra_fanout's length"
        );
        let client = runtime.client(CLIENT_INDEX, identity)?;
        assert_eq!(
            tables.conns.len(),
            client.conn_slots() as usize,
            "jetz's connection slots must be SenderParams::conns_per_client"
        );
        assert_eq!(
            tables.payloads.len(),
            client.payload_slots() as usize,
            "jetz's payload slots must be SenderParams::payload_slots"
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
    /// Set `stop` only after the ingress and admin threads (the producers of the request
    /// link and the identity link) have stopped: the drains read what is on the links
    /// when they start, and anything published after they end is never routed or wiped. The request drain does not give the slots it reads back to the
    /// producer, so it ends after at most the link's slot count of requests even if the
    /// producer keeps publishing. It reads the completions already waiting as it goes, so
    /// jetz's payload slots are reused, but payloads still in flight in jetz are not
    /// awaited; jetz drops them when it stops. Identity changes still pending are never
    /// applied; their slots are released wiped.
    ///
    /// # Arguments
    ///
    /// * `stop` - Set it from another thread, with [`Ordering::Release`], once both
    ///   producers have stopped.
    ///
    /// # Panics
    ///
    /// Panics if called again after it returned: the drained slots were never given back.
    pub fn run(&mut self, stop: &AtomicBool) {
        assert!(!self.finished, "Sender::run cannot run twice");
        // Acquire: pairs with the Release store made after ingress and admin were joined,
        // so every request and identity change they published is visible to the drains.
        while !stop.load(Ordering::Acquire) {
            self.run_pass();
        }
        self.finished = true;
        let drained = self.drain_requests();
        let identities_wiped = wipe_identity_changes(&mut self.identities);
        tracing::info!(drained, identities_wiped, "sender stopped");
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
        let Some(received) = self.identities.pop() else {
            return;
        };
        let change = received.meta;
        // Read in place: the only copy of the seed made here is the one jetz takes, and
        // `Identity` zeroes it when jetz is done with it.
        let seed: &[u8; IDENTITY_SEED_BYTES] = self
            .identities
            .payload(&received)
            .try_into()
            .expect("the admin publishes exactly one seed per identity slot");
        let identity = jetz::Identity::Seed(*seed);
        // The seed must not stay in the link's memory.
        self.identities.release_wiped(received.slot);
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
        // Each field is read from the slot when needed: a dropped request reads only its
        // blockhash and signature.
        let request = RequestView::new(requests.slot_bytes(received.slot), received);
        let slot = *current_slot;
        jet_metrics::sts_received_inc();
        if is_expired(
            &*deps.block_heights,
            &request.recent_blockhash(),
            request.durable_nonce(),
        ) {
            metrics::transaction_dropped(DropReason::Expired);
            tracing::trace!(signature = %request.signature(), "transaction expired, dropping");
            return;
        }
        let signature = request.signature();
        if record_signature(tables.dedup, &signature, slot) {
            metrics::transaction_dropped(DropReason::Duplicate);
            tracing::trace!(%signature, "transaction already forwarded in this slot, skipping");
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

        let wire = request.wire();
        // Read once, copied per destination below.
        let payload = PayloadInfo::new(&request, slot, UpcomingLeader::EMPTY);
        let mut policy_buf = [Pubkey::new_from_array([0; 32]); MAX_FORWARDING_POLICIES];
        let mut policy_count = 0;
        for policy in request.policies() {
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
                        PayloadInfo {
                            destination,
                            ..payload
                        },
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
                        PayloadInfo {
                            destination,
                            ..payload
                        },
                        tables.payloads,
                        traces,
                        &deps.activity,
                    );
                }
                Route::Denied(leader) => {
                    jet_metrics::sts_tpu_denied_inc_by(1);
                    metrics::transaction_dropped(DropReason::PolicyDenied);
                    tracing::trace!(%signature, %leader, "transaction is not allowed to be sent to this leader");
                }
                Route::PolicyError(leader) => {
                    jet_metrics::shield_policies_not_found_inc();
                    metrics::transaction_dropped(DropReason::PolicyError);
                    tracing::trace!(%signature, %leader, "shield policy not found, skipping this leader");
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
                Outcome::Stopped | Outcome::ConnLost | Outcome::Rejected | Outcome::Drained => {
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

/// Takes every identity change still on the link at shutdown and releases its slot
/// wiped, without applying it: reconnecting jetz while the thread stops would be
/// pointless.
///
/// # Arguments
///
/// * `identities` - The identity link; its producer, the admin thread, has stopped.
///
/// # Returns
///
/// How many identity changes were wiped.
fn wipe_identity_changes(identities: &mut LinkConsumer<'_, IdentityChange>) -> usize {
    let mut wiped = 0;
    while let Some(received) = identities.pop() {
        identities.release_wiped(received.slot);
        wiped += 1;
    }
    wiped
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
/// The table is 4-way set-associative, as a CPU cache: the signature's bytes 0..8 pick a
/// bucket, its bytes 8..16 are the tag compared within it. An entry of another slot counts
/// as empty, so nothing is cleared when the slot changes; a signature takes the first such
/// entry, and only when all [`DEDUP_WAYS`] hold this slot's signatures does it evict one,
/// the way its tag's low bits pick. A duplicate goes through again only if its entry was
/// evicted that way in the meantime.
///
/// An honest signature's bytes are uniform, so they spread over the buckets with no
/// hashing. Two signatures equal in their first 16 bytes count as one: a client cannot
/// get that by accident, and a sender of junk can only get it with a signature it has
/// already seen. Chosen bytes can only churn the one bucket they land in.
///
/// # Arguments
///
/// * `dedup` - The buckets; their number is a power of two.
/// * `signature` - The transaction's first signature.
/// * `slot` - The current slot.
///
/// # Returns
///
/// `true` if `signature` was already recorded in `slot`: a duplicate.
fn record_signature(dedup: &mut [DedupBucket], signature: &Signature, slot: Slot) -> bool {
    let bytes = signature.as_array();
    let read_u64 = |start: usize| {
        let mut word = [0u8; 8];
        word.copy_from_slice(&bytes[start..start + 8]);
        u64::from_le_bytes(word)
    };
    // The bucket count is a power of two (`SenderTables::new` refuses any other): the mask
    // is a modulo.
    let bucket_index = read_u64(0) as usize & (dedup.len() - 1);
    let tag = read_u64(8);
    let entries = &mut dedup[bucket_index].entries;
    let mut free_way = None;
    for (way, entry) in entries.iter().enumerate() {
        if entry.slot != slot {
            free_way.get_or_insert(way);
        } else if entry.tag == tag {
            return true;
        }
    }
    // Every way holds this slot's signatures: evict one, picked by the tag's low bits,
    // which are as random as the signature. `DEDUP_WAYS` is a power of two.
    let way = free_way.unwrap_or(tag as usize & (DEDUP_WAYS - 1));
    entries[way] = DedupEntry { tag, slot };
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
        Outcome::Drained => (PayloadOutcome::ConnBusy, TraceEvent::ConnBusy),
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
        crate::mem::region::Region,
        std::{cell::Cell, collections::HashMap, net::SocketAddr},
    };

    const PARAMS: SenderParams = SenderParams {
        dedup_capacity: 64,
        payload_slots: 16,
        leader_window: 10,
        extra_destinations: 2,
    };

    fn pubkey(byte: u8) -> Pubkey {
        Pubkey::new_from_array([byte; 32])
    }

    /// A signature whose bytes 0..8 (the dedup bucket) are `prefix` and the rest `fill`,
    /// so its dedup tag is `fill` in every byte.
    fn signature(prefix: u64, fill: u8) -> Signature {
        let mut bytes = [fill; 64];
        bytes[..8].copy_from_slice(&prefix.to_le_bytes());
        Signature::from(bytes)
    }

    // Tables

    #[test]
    fn the_footprint_is_exactly_what_new_formats() {
        let footprint = SenderTables::footprint(&PARAMS).unwrap();
        let mut region = Region::map(footprint).unwrap();
        assert!(matches!(
            SenderTables::new(&mut region.bytes_mut()[..footprint - 1], &PARAMS),
            Err(SenderTablesError::Format(FormatError::TooSmall { needed, available }))
                if needed == footprint && available == footprint - 1
        ));
        // Old contents do not matter: every entry starts empty.
        region.bytes_mut().fill(0xFF);
        let tables = SenderTables::new(&mut region.bytes_mut()[..footprint], &PARAMS).unwrap();
        // 64 entries, 4 per bucket.
        assert_eq!(tables.dedup.len(), 16);
        assert_eq!(tables.payloads.len(), 16);
        assert_eq!(tables.conns.len(), 12);
        assert_eq!(tables.upcoming.len(), 10);
        assert_eq!(tables.actions.len(), 10);
        assert!(
            tables
                .dedup
                .iter()
                .all(|bucket| *bucket == DedupBucket::EMPTY)
        );
        assert!(
            tables.dedup.as_ptr().addr().is_multiple_of(64),
            "each bucket is one cache line"
        );
        assert!(tables.conns.iter().all(|entry| *entry == ConnEntry::EMPTY));
        // The last table ends at the footprint.
        let end = tables.actions.as_ptr_range().end.addr();
        assert_eq!(end - region.bytes().as_ptr().addr(), footprint);
    }

    #[test]
    fn memory_not_at_the_tables_alignment_is_refused() {
        let footprint = SenderTables::footprint(&PARAMS).unwrap();
        let mut region = Region::map(footprint + SenderTables::ALIGNMENT).unwrap();
        // One byte past an aligned start is misaligned for any alignment above 1.
        const { assert!(SenderTables::ALIGNMENT > 1) };
        assert!(matches!(
            SenderTables::new(&mut region.bytes_mut()[1..], &PARAMS),
            Err(SenderTablesError::Format(FormatError::Misaligned { alignment, .. }))
                if alignment == SenderTables::ALIGNMENT
        ));
    }

    #[test]
    fn conns_per_client_counts_window_and_extras() {
        assert_eq!(PARAMS.conns_per_client(), 12);
    }

    #[test]
    fn empty_window_and_no_extras_still_format() {
        let params = SenderParams {
            dedup_capacity: DEDUP_WAYS as u32,
            payload_slots: 1,
            leader_window: 0,
            extra_destinations: 0,
        };
        let mut region = Region::map(SenderTables::footprint(&params).unwrap()).unwrap();
        let tables = SenderTables::new(region.bytes_mut(), &params).unwrap();
        assert!(tables.conns.is_empty());
        assert_eq!(tables.dedup.len(), 1);
    }

    #[test]
    fn a_dedup_capacity_not_a_power_of_two_of_at_least_a_bucket_is_an_error_not_a_panic() {
        // 1 and 2 are powers of two, but less than one bucket.
        for dedup_capacity in [0, 1, 2, 3, 48, 50_000] {
            let params = SenderParams {
                dedup_capacity,
                ..PARAMS
            };
            assert_eq!(
                SenderTables::footprint(&params),
                Err(SenderTablesError::DedupCapacity(dedup_capacity))
            );
            let mut region = Region::map(4096).unwrap();
            assert!(matches!(
                SenderTables::new(region.bytes_mut(), &params),
                Err(SenderTablesError::DedupCapacity(capacity)) if capacity == dedup_capacity
            ));
        }
    }

    // Dedup

    #[test]
    fn same_signature_in_the_same_slot_is_a_duplicate() {
        let mut dedup = [DedupBucket::EMPTY; 2];
        let sig = signature(3, 1);
        assert!(!record_signature(&mut dedup, &sig, 100));
        assert!(record_signature(&mut dedup, &sig, 100));
        assert!(record_signature(&mut dedup, &sig, 100));
    }

    #[test]
    fn same_signature_in_the_next_slot_is_forwarded_again() {
        let mut dedup = [DedupBucket::EMPTY; 2];
        let sig = signature(3, 1);
        assert!(!record_signature(&mut dedup, &sig, 100));
        assert!(!record_signature(&mut dedup, &sig, 101));
        assert!(record_signature(&mut dedup, &sig, 101));
        // Going back to an older slot is not a duplicate either: the entry is of 101.
        assert!(!record_signature(&mut dedup, &sig, 100));
    }

    #[test]
    fn a_bucket_remembers_as_many_signatures_as_it_has_ways() {
        let mut dedup = [DedupBucket::EMPTY; 2];
        // Prefix 3 is bucket 1 of 2 for all of them; their tags differ.
        let sigs: Vec<_> = (1..=DEDUP_WAYS as u8)
            .map(|fill| signature(3, fill))
            .collect();
        for sig in &sigs {
            assert!(!record_signature(&mut dedup, sig, 100));
        }
        for sig in &sigs {
            assert!(record_signature(&mut dedup, sig, 100), "{sig}");
        }
        // The other bucket is untouched.
        assert_eq!(dedup[0], DedupBucket::EMPTY);
    }

    #[test]
    fn one_more_than_the_ways_evicts_the_way_its_tag_picks() {
        let mut dedup = [DedupBucket::EMPTY; 2];
        // Filled in order: fill 1 in way 0, 2 in way 1, 3 in way 2, 4 in way 3.
        for fill in 1..=4 {
            assert!(!record_signature(&mut dedup, &signature(3, fill), 100));
        }
        // Fill 5's tag is 0x0505..05, whose low bits pick way 1: fill 2 is evicted.
        assert!(!record_signature(&mut dedup, &signature(3, 5), 100));
        for fill in [1, 3, 4, 5] {
            assert!(
                record_signature(&mut dedup, &signature(3, fill), 100),
                "{fill}"
            );
        }
        // Fill 2 goes through again.
        assert!(!record_signature(&mut dedup, &signature(3, 2), 100));
    }

    #[test]
    fn entries_of_an_older_slot_are_taken_before_any_eviction() {
        let mut dedup = [DedupBucket::EMPTY; 2];
        for fill in 1..=4 {
            assert!(!record_signature(&mut dedup, &signature(3, fill), 100));
        }
        // A full bucket of slot 100 is empty for slot 101: four new signatures all fit,
        // none evicting another.
        for fill in 5..=8 {
            assert!(!record_signature(&mut dedup, &signature(3, fill), 101));
        }
        for fill in 5..=8 {
            assert!(
                record_signature(&mut dedup, &signature(3, fill), 101),
                "{fill}"
            );
        }
    }

    #[test]
    fn same_tag_in_another_bucket_is_not_a_duplicate() {
        let mut dedup = [DedupBucket::EMPTY; 2];
        // Prefixes 3 and 4 are buckets 1 and 0; both tags are 0x0101..01.
        assert!(!record_signature(&mut dedup, &signature(3, 1), 100));
        assert!(!record_signature(&mut dedup, &signature(4, 1), 100));
    }

    #[test]
    fn signatures_equal_in_their_first_16_bytes_count_as_one() {
        let mut dedup = [DedupBucket::EMPTY; 2];
        let sig = signature(3, 1);
        let mut bytes = *sig.as_array();
        bytes[16] ^= 0xFF;
        bytes[63] ^= 0xFF;
        assert!(!record_signature(&mut dedup, &sig, 100));
        assert!(record_signature(&mut dedup, &Signature::from(bytes), 100));
    }

    #[test]
    fn empty_entry_is_not_a_duplicate_of_the_zero_signature() {
        let mut dedup = [DedupBucket::EMPTY; 1];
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
        use crate::link::slot_link::{LinkProducer, leaked_slot_link};
        let (mut producer, mut consumer) = leaked_slot_link::<u64>(4, 64);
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
        let (_producer, mut consumer) = crate::link::slot_link::leaked_slot_link::<u64>(1, 64);
        assert_eq!(pop_unreleased(&mut consumer), None);
    }

    #[test]
    fn pending_identity_changes_are_wiped_from_the_link_at_shutdown() {
        use crate::link::slot_link::{SlotLink, SlotLinkParams};
        let params = SlotLinkParams {
            slot_count: 4,
            slot_size: 64,
        };
        let region = Region::map(SlotLink::<IdentityChange>::footprint(&params).unwrap())
            .unwrap()
            .leak();
        // SAFETY (test only): the view is read after the link's writes, on this thread.
        let view = unsafe { std::slice::from_raw_parts(region.as_ptr(), region.len()) };
        let (mut producer, mut consumer) = SlotLink::new(region, &params).unwrap().join();
        let seeds = [
            [0xA5; IDENTITY_SEED_BYTES],
            [0x5A; IDENTITY_SEED_BYTES],
            [0xC3; IDENTITY_SEED_BYTES],
        ];
        for (byte, seed) in (1..).zip(seeds) {
            let mut slot = producer.claim().unwrap();
            slot.buf_mut()[..IDENTITY_SEED_BYTES].copy_from_slice(&seed);
            slot.publish(
                IDENTITY_SEED_BYTES,
                IdentityChange {
                    pubkey: pubkey(byte),
                },
            );
        }
        let in_link = |seed: &[u8; IDENTITY_SEED_BYTES]| {
            view.windows(seed.len()).any(|window| window == seed)
        };
        assert!(
            seeds.iter().all(in_link),
            "the seeds are in the link before"
        );

        assert_eq!(wipe_identity_changes(&mut consumer), seeds.len());
        assert!(!seeds.iter().any(in_link), "no seed is left in the link");
        assert_eq!(consumer.pop(), None);
        // A link with nothing pending wipes nothing.
        assert_eq!(wipe_identity_changes(&mut consumer), 0);
    }

    // Payloads, completions, connection ends

    #[test]
    fn payload_info_describes_the_request_in_its_trace_record() {
        use {
            crate::{
                link::slot_link::leaked_slot_link,
                messages::{REQUEST_SLOT_SIZE, Request, test_transfer},
                transaction::SANITIZE_CONFIG,
            },
            agave_transaction_view::transaction_view::SanitizedTransactionView,
        };
        let (transaction, wire) = test_transfer();
        let view =
            SanitizedTransactionView::try_new_sanitized(wire.as_slice(), &SANITIZE_CONFIG).unwrap();
        let ids = (Some(Uuid::from_u128(1)), Some(Uuid::from_u128(2)));
        let (mut producer, mut consumer) = leaked_slot_link::<TxMeta>(1, REQUEST_SLOT_SIZE);
        Request::new(&view, &[], ids.0, ids.1)
            .unwrap()
            .publish(producer.claim().unwrap());
        let received = consumer.pop().unwrap();
        let request = RequestView::new(consumer.slot_bytes(received.slot), &received);

        let destination = UpcomingLeader {
            pubkey: pubkey(3),
            addr: SocketAddr::from(([10, 0, 0, 3], 8009)),
        };
        let record = PayloadInfo::new(&request, 42, destination).trace_record(TraceEvent::Stopped);
        assert_eq!(record.info.signature, transaction.signatures[0]);
        assert_eq!(
            record.info.signer,
            transaction.message.static_account_keys()[0]
        );
        assert_eq!(record.info.send_at_slot, 42);
        assert_eq!(record.info.x_request_id, ids.0);
        assert_eq!(record.info.x_subscription_id, ids.1);
        assert_eq!(record.leader, destination.pubkey);
        assert_eq!(record.leader_addr, destination.addr);
        assert_eq!(record.event, TraceEvent::Stopped);
    }

    #[test]
    fn full_trace_ring_drops_and_counts_the_record() {
        metrics::init();
        let (producer, mut consumer) = crate::link::ring::leaked_ring::<TraceRecord>(1);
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
        metrics::init();
        let (producer, mut consumer) = crate::link::ring::leaked_ring::<TraceRecord>(4);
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
            completion_kind(Outcome::Drained),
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
