//! The connection window: which jetz connection slots should hold a connection, to whom,
//! and what to open or close to get there. Pure: no jetz calls, no allocation; the
//! [`Sender`](super::Sender) applies what it decides.
//!
//! The sender keeps connections only to the next few **distinct** upcoming leaders (the
//! current one included) plus a fixed set of extra destinations:
//!
//! ```text
//! connection slots: [ window: 0 .. leader_window ][ extra: leader_window .. + extras ]
//! ```
//!
//! | Goal | Call |
//! |---|---|
//! | Decide whether to plan the window in this pass | [`ReplanSchedule::due`]`(slot, Instant::now)` |
//! | Pick the leaders the window should hold, from the leader schedule | [`collect_window`]`(tpus, tpu_port, upcoming)` |
//! | Keep the previous leaders when the schedule gave none | [`CollectedWindow::leaders_to_plan`]`(previous_count)` |
//! | Decide what to close and open in the window's slots | [`plan_window`]`(&conns[..leader_window], &upcoming[..count], actions)` |
//! | Find an extra destination's address | [`contact_addr`]`(&contact, tpu_port)` |
//! | Decide what to do with one extra destination's slot | [`plan_extra`]`(&conns[index], index, desired)` |
//! | Find the connection a leader's payload goes on | [`leader_connection`]`(conns, leader_window, &leader)` |
//! | Record that jetz accepted an open / a close | [`ConnEntry::opened`] / [`ConnEntry::closing`] |
//! | Apply a jetz connection event to its entry | [`ConnEntry::on_event`] |
//!
//! # Contract
//!
//! * **A slot is free only after jetz said its connection ended.** A close request moves the
//!   entry to [`ConnState::Closing`]: it holds the slot without counting as a connection to
//!   anyone until its [`ConnEventKind::Closed`] (or [`ConnEventKind::OpenFailed`]) arrives.
//! * **Nothing is retried between plans.** A leader that could not get a slot (every slot
//!   live or closing), or whose connection ended, is opened at the next plan. The sender
//!   plans when the slot changes, and [`REOPEN_DELAY`] after a connection ended
//!   ([`ReplanSchedule`]).
//! * **An empty schedule keeps the window.** When the leader schedule gives no leader at
//!   all (at an epoch boundary the new slot can be known before its schedule), the window
//!   keeps its connections ([`CollectedWindow::leaders_to_plan`]).
//! * **A destination is a pubkey and an address.** A leader whose address changed is
//!   closed at the old address and opened at the new one.

use {
    jetz::{ConnEventKind, ConnId},
    solana_clock::Slot,
    solana_pubkey::Pubkey,
    solana_rpc_client_api::response::RpcContactInfo,
    std::{
        net::{Ipv4Addr, SocketAddr, SocketAddrV4},
        time::{Duration, Instant},
    },
    yellowstone_jet::cluster_tpu_info::TpuInfo,
    yellowstone_jet_tpu_client::config::TpuPortKind,
};

/// How long after a connection ended the window is planned again within the same slot,
/// so a destination that keeps failing to open is not redialled on every pass.
pub const REOPEN_DELAY: Duration = Duration::from_millis(100);

/// `0.0.0.0:0`: the address of an entry that holds no destination.
const UNSPECIFIED_ADDR: SocketAddr = SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::UNSPECIFIED, 0));

/// A destination the sender keeps a connection to: an upcoming leader, or an extra
/// fanout destination, at the TPU QUIC address the configured [`TpuPortKind`] picks.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UpcomingLeader {
    /// The validator's identity.
    pub pubkey: Pubkey,
    /// Its TPU QUIC address: the normal or the forwards port.
    pub addr: SocketAddr,
}

impl UpcomingLeader {
    /// The all-zero destination, to initialize tables with.
    pub const EMPTY: Self = Self {
        pubkey: Pubkey::new_from_array([0; 32]),
        addr: UNSPECIFIED_ADDR,
    };
}

/// Where one jetz connection slot is in its life.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConnState {
    /// No connection: jetz's slot is free.
    Free,
    /// Open requested; [`ConnEventKind::Ready`] not seen yet.
    Opening,
    /// Ready: payloads may go on it.
    Ready,
    /// Close requested; its last event not seen yet, so jetz's slot is still taken.
    Closing,
}

/// One jetz connection slot, as the sender sees it.
///
/// # Examples
///
/// ```ignore
/// let mut entry = ConnEntry::EMPTY;
/// let conn = client.open(connection_index, leader.addr, u64::from(connection_index))?;
/// entry.opened(leader, conn);
/// // Later, from `client.poll_event()`:
/// if entry.conn() == Some(event.conn) {
///     entry.on_event(event.kind);
/// }
/// if let Some(conn) = entry.ready_conn() {
///     client.send(conn, wire)?;
/// }
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ConnEntry {
    state: ConnState,
    /// Meaningful unless the state is [`ConnState::Free`].
    destination: UpcomingLeader,
    /// `Some` unless the state is [`ConnState::Free`].
    conn: Option<ConnId>,
}

/// How a connection ended, from [`ConnEntry::on_event`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Ended {
    /// It never became ready ([`ConnEventKind::OpenFailed`]) or it was
    /// ([`ConnEventKind::Closed`]).
    pub was_ready: bool,
    /// Why, as jetz reported it.
    pub reason: jetz::EndReason,
}

impl ConnEntry {
    /// A free slot, to initialize tables with.
    pub const EMPTY: Self = Self {
        state: ConnState::Free,
        destination: UpcomingLeader::EMPTY,
        conn: None,
    };

    /// Where the slot is in its life.
    ///
    /// # Returns
    ///
    /// The slot's state.
    pub const fn state(&self) -> ConnState {
        self.state
    }

    /// Who the slot's connection goes to.
    ///
    /// # Returns
    ///
    /// The destination this slot's connection goes to; [`UpcomingLeader::EMPTY`] when
    /// free.
    pub const fn destination(&self) -> UpcomingLeader {
        self.destination
    }

    /// The slot's current jetz connection, whatever its state.
    ///
    /// # Returns
    ///
    /// The slot's current connection, to match a jetz event's `conn` against or to close;
    /// [`None`] when free.
    pub const fn conn(&self) -> Option<ConnId> {
        self.conn
    }

    /// The connection to send a payload on: jetz rejects a payload sent before
    /// [`ConnEventKind::Ready`].
    ///
    /// # Returns
    ///
    /// The connection to send on, if it is ready; [`None`] otherwise.
    pub const fn ready_conn(&self) -> Option<ConnId> {
        match self.state {
            ConnState::Ready => self.conn,
            ConnState::Free | ConnState::Opening | ConnState::Closing => None,
        }
    }

    /// Whether the slot holds a connection that is, or is becoming, usable: opening or
    /// ready.
    ///
    /// # Returns
    ///
    /// `true` for [`ConnState::Opening`] and [`ConnState::Ready`].
    pub const fn is_live(&self) -> bool {
        matches!(self.state, ConnState::Opening | ConnState::Ready)
    }

    /// Records that jetz accepted an open of this slot.
    ///
    /// # Arguments
    ///
    /// * `destination` - Who the connection goes to.
    /// * `conn` - What [`jetz::Client::open`] returned.
    pub const fn opened(&mut self, destination: UpcomingLeader, conn: ConnId) {
        self.state = ConnState::Opening;
        self.destination = destination;
        self.conn = Some(conn);
    }

    /// Records that jetz accepted a close of this slot's connection: the slot stays taken
    /// until its last event.
    pub const fn closing(&mut self) {
        self.state = ConnState::Closing;
    }

    /// Applies a jetz event of this slot's connection. Call it only when the event's
    /// `conn` is [`ConnEntry::conn`].
    ///
    /// # Arguments
    ///
    /// * `kind` - What happened.
    ///
    /// # Returns
    ///
    /// How the connection ended, if it did; the entry is then [`ConnEntry::EMPTY`].
    pub const fn on_event(&mut self, kind: ConnEventKind) -> Option<Ended> {
        match kind {
            ConnEventKind::Ready => {
                // A connection closed before its handshake finished stays closing: its
                // last event is still to come.
                if matches!(self.state, ConnState::Opening) {
                    self.state = ConnState::Ready;
                }
                None
            }
            // Same connection, still ready (jetz reopened it in place for a new identity).
            ConnEventKind::Reconnected => None,
            ConnEventKind::OpenFailed(reason) => {
                *self = Self::EMPTY;
                Some(Ended {
                    was_ready: false,
                    reason,
                })
            }
            ConnEventKind::Closed(reason) => {
                *self = Self::EMPTY;
                Some(Ended {
                    was_ready: true,
                    reason,
                })
            }
        }
    }
}

/// What to do to one connection slot.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WindowAction {
    /// Close the slot's connection: its destination left the window.
    Close {
        /// The connection's index in the client's connection slots.
        connection_index: u32,
    },
    /// Open a connection in a free slot.
    Open(OpenConnection),
}

/// A connection to open, from [`WindowAction::Open`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OpenConnection {
    /// A free slot's index in the client's connection slots.
    pub connection_index: u32,
    /// Who to connect to.
    pub destination: UpcomingLeader,
}

/// What [`collect_window`] found.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CollectedWindow {
    /// Distinct leaders written to the output, from its start.
    pub leader_count: usize,
    /// Leader rounds left out because the leader has no address for the port kind. A
    /// leader with several such rounds counts once per round.
    pub skipped: usize,
}

impl CollectedWindow {
    /// How many leaders of the output to plan the window for.
    ///
    /// A collect that found no leader wrote nothing, so the output still holds the
    /// previous plan's leaders: planning for none would close every window connection,
    /// although the schedule is only late (at an epoch boundary the new slot can be known
    /// before its leader schedule). The window then stays as it is until the next plan.
    ///
    /// # Arguments
    ///
    /// * `previous_count` - The leader count the window was last planned for.
    ///
    /// # Returns
    ///
    /// [`CollectedWindow::leader_count`], or `previous_count` when it is 0.
    ///
    /// # Examples
    ///
    /// ```ignore
    /// let collected = collect_window(tpus, tpu_port, upcoming);
    /// window_leaders = collected.leaders_to_plan(window_leaders);
    /// plan_window(&conns[..leader_window], &upcoming[..window_leaders], actions);
    /// ```
    pub const fn leaders_to_plan(&self, previous_count: usize) -> usize {
        if self.leader_count == 0 {
            previous_count
        } else {
            self.leader_count
        }
    }
}

/// The address a leader round's leader is reached at, for the configured port kind.
///
/// # Arguments
///
/// * `tpu` - The leader round.
/// * `tpu_port` - Which of the leader's TPU QUIC ports to use.
///
/// # Returns
///
/// [`TpuInfo::quic`] for [`TpuPortKind::Normal`], [`TpuInfo::quic_forwards`] for
/// [`TpuPortKind::Forwards`]; [`None`] when the leader has none.
const fn tpu_addr(tpu: &TpuInfo, tpu_port: TpuPortKind) -> Option<SocketAddr> {
    match tpu_port {
        TpuPortKind::Normal => tpu.quic,
        TpuPortKind::Forwards => tpu.quic_forwards,
    }
}

/// The address an extra destination is reached at, for the configured port kind.
///
/// # Arguments
///
/// * `contact` - The destination's entry in the cluster's node list.
/// * `tpu_port` - Which of its TPU QUIC ports to use.
///
/// # Returns
///
/// [`RpcContactInfo::tpu_quic`] for [`TpuPortKind::Normal`],
/// [`RpcContactInfo::tpu_forwards_quic`] for [`TpuPortKind::Forwards`]; [`None`] when the
/// node advertises none.
pub const fn contact_addr(contact: &RpcContactInfo, tpu_port: TpuPortKind) -> Option<SocketAddr> {
    match tpu_port {
        TpuPortKind::Normal => contact.tpu_quic,
        TpuPortKind::Forwards => contact.tpu_forwards_quic,
    }
}

/// Picks the window's leaders: the first distinct leaders with an address for
/// `tpu_port`, in schedule order, until `upcoming` is full or the schedule runs out.
///
/// Writes nothing when it finds no leader: see [`CollectedWindow::leaders_to_plan`].
///
/// # Arguments
///
/// * `tpus` - Upcoming leader rounds in order, the current one first
///   ([`ClusterTpuInfo::get_leader_tpus`](yellowstone_jet::cluster_tpu_info::ClusterTpuInfo::get_leader_tpus)).
/// * `tpu_port` - Which of each leader's TPU QUIC ports to connect to, as jet's
///   `tpu_port` setting.
/// * `upcoming` - Where the leaders go; its length is the window size.
///
/// # Returns
///
/// How many leaders were written and how many rounds were skipped.
pub fn collect_window(
    tpus: impl IntoIterator<Item = TpuInfo>,
    tpu_port: TpuPortKind,
    upcoming: &mut [UpcomingLeader],
) -> CollectedWindow {
    let mut collected = CollectedWindow {
        leader_count: 0,
        skipped: 0,
    };
    if upcoming.is_empty() {
        return collected;
    }
    for tpu in tpus {
        let (chosen, rest) = upcoming.split_at_mut(collected.leader_count);
        // A leader with consecutive rounds appears once per round.
        if chosen.iter().any(|leader| leader.pubkey == tpu.leader) {
            continue;
        }
        let Some(addr) = tpu_addr(&tpu, tpu_port) else {
            collected.skipped += 1;
            continue;
        };
        rest[0] = UpcomingLeader {
            pubkey: tpu.leader,
            addr,
        };
        collected.leader_count += 1;
        if collected.leader_count == upcoming.len() {
            break;
        }
    }
    collected
}

/// Decides what to close and open so the window's slots hold a connection to each of
/// `desired`.
///
/// A live entry whose destination is not in `desired` is closed; each desired leader
/// without a live entry gets the next free entry, in index order, until none is left.
/// Closing entries are neither: they free their slot only when jetz reports the end.
///
/// # Arguments
///
/// * `entries` - The window's slots, `conns[..leader_window]`; slot `i` is connection
///   index `i`.
/// * `desired` - The leaders the window should hold ([`collect_window`]); duplicates are
///   opened once.
/// * `actions` - Where the actions go: at least `entries.len()` long, since each entry gets
///   at most one action.
///
/// # Returns
///
/// How many actions were written: `&actions[..count]`, closes first.
///
/// # Panics
///
/// Panics if `actions` is shorter than `entries`.
pub fn plan_window(
    entries: &[ConnEntry],
    desired: &[UpcomingLeader],
    actions: &mut [WindowAction],
) -> usize {
    assert!(
        actions.len() >= entries.len(),
        "{} actions cannot hold a plan for {} entries",
        actions.len(),
        entries.len()
    );
    let mut action_count = 0;
    for (connection_index, entry) in (0u32..).zip(entries) {
        if entry.is_live() && !desired.contains(&entry.destination) {
            actions[action_count] = WindowAction::Close { connection_index };
            action_count += 1;
        }
    }
    let mut free_indices = (0u32..)
        .zip(entries)
        .filter(|(_, entry)| entry.state == ConnState::Free)
        .map(|(connection_index, _)| connection_index);
    for (desired_index, leader) in desired.iter().enumerate() {
        if desired[..desired_index].contains(leader) {
            continue;
        }
        let held = entries
            .iter()
            .any(|entry| entry.is_live() && entry.destination == *leader);
        if held {
            continue;
        }
        // Every slot is live or closing: the rest wait for the next plan.
        let Some(connection_index) = free_indices.next() else {
            break;
        };
        actions[action_count] = WindowAction::Open(OpenConnection {
            connection_index,
            destination: *leader,
        });
        action_count += 1;
    }
    action_count
}

/// Decides what to do with an extra destination's slot.
///
/// The slot is opened when free and the destination's address is known, and closed when
/// the destination's address changed (the next plan opens the new one). An unknown
/// address leaves a live connection alone: the cluster's node list may be missing it for
/// a moment.
///
/// # Arguments
///
/// * `entry` - The extra destination's slot.
/// * `connection_index` - Its index in the client's connection slots.
/// * `desired` - The destination at its current address, or [`None`] if unknown.
///
/// # Returns
///
/// The action to take, if any.
pub fn plan_extra(
    entry: &ConnEntry,
    connection_index: u32,
    desired: Option<UpcomingLeader>,
) -> Option<WindowAction> {
    let desired = desired?;
    match entry.state {
        ConnState::Free => Some(WindowAction::Open(OpenConnection {
            connection_index,
            destination: desired,
        })),
        ConnState::Opening | ConnState::Ready if entry.destination != desired => {
            Some(WindowAction::Close { connection_index })
        }
        ConnState::Opening | ConnState::Ready | ConnState::Closing => None,
    }
}

/// The connection a payload for `leader` goes on.
///
/// The first ready entry to `leader`, a window entry before an extra one: a leader that
/// is also an extra destination is routed as a leader only, so without the extras the
/// payload would be dropped while a connection to it is ready. With none ready, its live
/// (opening) window entry, for the drop's trace address.
///
/// # Arguments
///
/// * `conns` - The whole connection table: the window's slots, then the extras'.
/// * `leader_window` - How many of `conns` are the window's.
/// * `leader` - The leader's identity.
///
/// # Returns
///
/// The connection index of the entry to use; [`None`] when no entry is ready for
/// `leader` and none of the window's is live.
///
/// # Panics
///
/// Panics if `leader_window` exceeds `conns.len()`.
pub fn leader_connection(
    conns: &[ConnEntry],
    leader_window: usize,
    leader: &Pubkey,
) -> Option<usize> {
    let (window, _) = conns.split_at(leader_window);
    // The window's entries come first, so a ready window entry wins over an extra's.
    conns
        .iter()
        .position(|entry| entry.state == ConnState::Ready && entry.destination.pubkey == *leader)
        .or_else(|| {
            window
                .iter()
                .position(|entry| entry.is_live() && entry.destination.pubkey == *leader)
        })
}

/// How the window is planned again: from a fresh leader list when the slot changes, from
/// the same leaders [`REOPEN_DELAY`] after a connection ended.
///
/// Within a slot the leader list does not change, so a replan after a connection ended
/// reuses the leaders collected at the slot change and does not read the schedule again.
///
/// # Examples
///
/// ```ignore
/// let mut schedule = ReplanSchedule::new();
/// loop {
///     match schedule.due(cluster.latest_seen_slot(), Instant::now) {
///         Some(Replan::Collect) => { /* collect_window, then plan_window */ }
///         Some(Replan::Reuse) => { /* plan_window with the stored leaders */ }
///         None => {}
///     }
///     // On ConnEntry::on_event returning Some:
///     schedule.connection_ended(Instant::now());
/// }
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReplanSchedule {
    /// The slot the leaders were last collected for; [`None`] forces a collect.
    collected_slot: Option<Slot>,
    /// When to plan again with the same leaders, after a connection ended.
    replan_at: Option<Instant>,
}

/// What [`ReplanSchedule::due`] asks for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Replan {
    /// Collect the leaders for the current slot, then plan.
    Collect,
    /// Plan again for the leaders collected last.
    Reuse,
}

impl Default for ReplanSchedule {
    fn default() -> Self {
        Self::new()
    }
}

impl ReplanSchedule {
    /// A schedule whose first [`ReplanSchedule::due`] asks for a collect.
    ///
    /// # Returns
    ///
    /// The schedule.
    pub const fn new() -> Self {
        Self {
            collected_slot: None,
            replan_at: None,
        }
    }

    /// Whether to plan the window in this pass, and from what. A plan it asks for counts
    /// as done: call it once per pass and plan when it says so.
    ///
    /// # Arguments
    ///
    /// * `slot` - The current slot.
    /// * `now` - The clock; read only while a replan is pending.
    ///
    /// # Returns
    ///
    /// [`Replan::Collect`] when `slot` is not the one last collected for (a pending
    /// replan is then covered too), [`Replan::Reuse`] once a pending replan's time has
    /// come, [`None`] otherwise.
    pub fn due(&mut self, slot: Slot, now: impl FnOnce() -> Instant) -> Option<Replan> {
        if self.collected_slot != Some(slot) {
            self.collected_slot = Some(slot);
            self.replan_at = None;
            return Some(Replan::Collect);
        }
        let replan_at = self.replan_at?;
        if now() < replan_at {
            return None;
        }
        self.replan_at = None;
        Some(Replan::Reuse)
    }

    /// Schedules a replan [`REOPEN_DELAY`] after a connection ended, to reopen it (or give
    /// its slot to a leader waiting for one) without waiting for the next slot. A later
    /// end pushes the replan back, so no connection is redialled sooner than the delay;
    /// a slot change still plans at once.
    ///
    /// # Arguments
    ///
    /// * `ended_at` - When the end was seen.
    pub fn connection_ended(&mut self, ended_at: Instant) {
        self.replan_at = Some(ended_at + REOPEN_DELAY);
    }

    /// Makes the next [`ReplanSchedule::due`] ask for a collect, as after an identity
    /// change.
    pub const fn force_collect(&mut self) {
        self.collected_slot = None;
    }
}

#[cfg(test)]
mod tests {
    use {super::*, jetz::EndReason};

    fn leader(byte: u8) -> UpcomingLeader {
        UpcomingLeader {
            pubkey: Pubkey::new_from_array([byte; 32]),
            addr: SocketAddr::from(([10, 0, 0, byte], 8009)),
        }
    }

    /// `leader(byte)` at its forwards port, 8010.
    fn forwards(byte: u8) -> UpcomingLeader {
        UpcomingLeader {
            addr: SocketAddr::from(([10, 0, 0, byte], 8010)),
            ..leader(byte)
        }
    }

    /// A round of leader `byte`, with both of its addresses or neither.
    fn tpu(byte: u8, has_addrs: bool) -> TpuInfo {
        TpuInfo {
            leader: Pubkey::new_from_array([byte; 32]),
            slots: [0; 4],
            quic: has_addrs.then(|| leader(byte).addr),
            quic_forwards: has_addrs.then(|| forwards(byte).addr),
        }
    }

    /// An entry in `state` for `destination`. Tests cannot make a [`ConnId`] (only jetz
    /// does), and planning never reads it.
    fn entry(state: ConnState, destination: UpcomingLeader) -> ConnEntry {
        ConnEntry {
            state,
            destination,
            conn: None,
        }
    }

    fn plan(entries: &[ConnEntry], desired: &[UpcomingLeader]) -> Vec<WindowAction> {
        let mut actions = vec![
            WindowAction::Close {
                connection_index: u32::MAX
            };
            entries.len()
        ];
        let count = plan_window(entries, desired, &mut actions);
        actions.truncate(count);
        actions
    }

    fn open(connection_index: u32, destination: UpcomingLeader) -> WindowAction {
        WindowAction::Open(OpenConnection {
            connection_index,
            destination,
        })
    }

    // collect_window

    #[test]
    fn collect_takes_distinct_leaders_in_schedule_order() {
        let mut upcoming = [UpcomingLeader::EMPTY; 3];
        let collected = collect_window(
            [
                tpu(1, true),
                tpu(1, true),
                tpu(2, true),
                tpu(1, true),
                tpu(3, true),
            ],
            TpuPortKind::Normal,
            &mut upcoming,
        );
        assert_eq!(
            collected,
            CollectedWindow {
                leader_count: 3,
                skipped: 0
            }
        );
        assert_eq!(upcoming, [leader(1), leader(2), leader(3)]);
    }

    #[test]
    fn collect_skips_and_counts_leaders_without_an_address() {
        let mut upcoming = [UpcomingLeader::EMPTY; 3];
        let collected = collect_window(
            [tpu(1, false), tpu(2, true), tpu(1, false), tpu(3, true)],
            TpuPortKind::Normal,
            &mut upcoming,
        );
        assert_eq!(
            collected,
            CollectedWindow {
                leader_count: 2,
                skipped: 2
            }
        );
        assert_eq!(upcoming[..2], [leader(2), leader(3)]);
    }

    #[test]
    fn collect_stops_once_full() {
        let mut upcoming = [UpcomingLeader::EMPTY; 2];
        let mut rounds = [tpu(1, true), tpu(2, true), tpu(3, false)].into_iter();
        let collected = collect_window(rounds.by_ref(), TpuPortKind::Normal, &mut upcoming);
        assert_eq!(collected.leader_count, 2);
        // Round 3 was never looked at, so its missing address was not counted.
        assert_eq!(collected.skipped, 0);
        assert_eq!(rounds.count(), 1);
    }

    #[test]
    fn collect_with_an_empty_schedule_or_window_finds_nothing() {
        let mut upcoming = [UpcomingLeader::EMPTY; 2];
        assert_eq!(
            collect_window([], TpuPortKind::Normal, &mut upcoming).leader_count,
            0
        );
        let mut no_window: [UpcomingLeader; 0] = [];
        assert_eq!(
            collect_window([tpu(1, false)], TpuPortKind::Normal, &mut no_window),
            CollectedWindow {
                leader_count: 0,
                skipped: 0
            }
        );
    }

    #[test]
    fn collect_uses_the_port_kind_s_address() {
        let mut upcoming = [UpcomingLeader::EMPTY; 2];
        collect_window(
            [tpu(1, true), tpu(2, true)],
            TpuPortKind::Forwards,
            &mut upcoming,
        );
        assert_eq!(upcoming, [forwards(1), forwards(2)]);
        collect_window(
            [tpu(1, true), tpu(2, true)],
            TpuPortKind::Normal,
            &mut upcoming,
        );
        assert_eq!(upcoming, [leader(1), leader(2)]);
    }

    #[test]
    fn collect_skips_a_leader_without_the_port_kind_s_address() {
        let only_normal = TpuInfo {
            quic_forwards: None,
            ..tpu(1, true)
        };
        let only_forwards = TpuInfo {
            quic: None,
            ..tpu(2, true)
        };
        let mut upcoming = [UpcomingLeader::EMPTY; 2];
        assert_eq!(
            collect_window(
                [only_normal, only_forwards],
                TpuPortKind::Forwards,
                &mut upcoming
            ),
            CollectedWindow {
                leader_count: 1,
                skipped: 1
            }
        );
        assert_eq!(upcoming[0], forwards(2));
        assert_eq!(
            collect_window(
                [only_normal, only_forwards],
                TpuPortKind::Normal,
                &mut upcoming
            ),
            CollectedWindow {
                leader_count: 1,
                skipped: 1
            }
        );
        assert_eq!(upcoming[0], leader(1));
    }

    #[test]
    fn extra_address_follows_the_port_kind() {
        let contact = RpcContactInfo {
            pubkey: String::new(),
            gossip: None,
            tvu: None,
            tpu: None,
            tpu_quic: Some(leader(1).addr),
            tpu_forwards: None,
            tpu_forwards_quic: Some(forwards(1).addr),
            tpu_vote: None,
            serve_repair: None,
            rpc: None,
            pubsub: None,
            version: None,
            client_id: None,
            feature_set: None,
            shred_version: None,
        };
        assert_eq!(
            contact_addr(&contact, TpuPortKind::Normal),
            Some(leader(1).addr)
        );
        assert_eq!(
            contact_addr(&contact, TpuPortKind::Forwards),
            Some(forwards(1).addr)
        );
        let no_forwards = RpcContactInfo {
            tpu_forwards_quic: None,
            ..contact
        };
        assert_eq!(contact_addr(&no_forwards, TpuPortKind::Forwards), None);
    }

    #[test]
    fn port_kind_defaults_to_forwards_as_in_jet() {
        assert_eq!(TpuPortKind::default(), TpuPortKind::Forwards);
    }

    // leaders_to_plan

    #[test]
    fn empty_schedule_keeps_the_previous_leaders_and_closes_nothing() {
        let mut upcoming = [leader(1), leader(2), UpcomingLeader::EMPTY];
        let entries = [
            entry(ConnState::Ready, leader(1)),
            entry(ConnState::Opening, leader(2)),
            ConnEntry::EMPTY,
        ];
        // No round at all, or only rounds without an address: nothing is written.
        for rounds in [vec![], vec![tpu(3, false)]] {
            let collected = collect_window(rounds, TpuPortKind::Normal, &mut upcoming);
            assert_eq!(collected.leader_count, 0);
            let leader_count = collected.leaders_to_plan(2);
            assert_eq!(leader_count, 2);
            assert_eq!(upcoming[..leader_count], [leader(1), leader(2)]);
            assert!(plan(&entries, &upcoming[..leader_count]).is_empty());
        }
    }

    #[test]
    fn a_schedule_with_leaders_replaces_the_previous_ones() {
        let mut upcoming = [leader(1), leader(2), UpcomingLeader::EMPTY];
        let collected = collect_window([tpu(3, true)], TpuPortKind::Normal, &mut upcoming);
        assert_eq!(collected.leaders_to_plan(2), 1);
        assert_eq!(upcoming[0], leader(3));
        // With no previous plan either, there is nothing to plan for.
        let none = CollectedWindow {
            leader_count: 0,
            skipped: 0,
        };
        assert_eq!(none.leaders_to_plan(0), 0);
    }

    // ReplanSchedule

    #[test]
    fn first_pass_collects_and_the_same_slot_does_not_plan_again() {
        let mut schedule = ReplanSchedule::new();
        let start = Instant::now();
        assert_eq!(schedule.due(100, || start), Some(Replan::Collect));
        // Without a pending replan the clock is not even read.
        assert_eq!(schedule.due(100, || unreachable!()), None);
        assert_eq!(ReplanSchedule::default(), ReplanSchedule::new());
    }

    #[test]
    fn slot_change_collects_immediately() {
        let mut schedule = ReplanSchedule::new();
        let start = Instant::now();
        schedule.due(100, || start);
        assert_eq!(schedule.due(101, || start), Some(Replan::Collect));
        // Going back (a fork) is a change too.
        assert_eq!(schedule.due(100, || start), Some(Replan::Collect));
    }

    #[test]
    fn ended_connection_replans_with_the_same_leaders_after_the_delay() {
        let mut schedule = ReplanSchedule::new();
        let start = Instant::now();
        schedule.due(100, || start);
        schedule.connection_ended(start);
        // Not before the delay: a failing open is not redialled every pass.
        let just_before = start + REOPEN_DELAY - Duration::from_nanos(1);
        assert_eq!(schedule.due(100, || just_before), None);
        // Exactly at the delay.
        assert_eq!(
            schedule.due(100, || start + REOPEN_DELAY),
            Some(Replan::Reuse)
        );
        // Done: no second replan.
        assert_eq!(schedule.due(100, || start + REOPEN_DELAY * 5), None);
    }

    #[test]
    fn a_later_end_pushes_the_replan_back() {
        let mut schedule = ReplanSchedule::new();
        let start = Instant::now();
        schedule.due(100, || start);
        schedule.connection_ended(start);
        let later = start + REOPEN_DELAY / 2;
        schedule.connection_ended(later);
        assert_eq!(schedule.due(100, || start + REOPEN_DELAY), None);
        assert_eq!(
            schedule.due(100, || later + REOPEN_DELAY),
            Some(Replan::Reuse)
        );
    }

    #[test]
    fn slot_change_covers_a_pending_replan() {
        let mut schedule = ReplanSchedule::new();
        let start = Instant::now();
        schedule.due(100, || start);
        schedule.connection_ended(start);
        assert_eq!(schedule.due(101, || start), Some(Replan::Collect));
        assert_eq!(schedule.due(101, || start + REOPEN_DELAY), None);
    }

    #[test]
    fn forced_collect_happens_at_the_next_pass_in_the_same_slot() {
        let mut schedule = ReplanSchedule::new();
        let start = Instant::now();
        schedule.due(100, || start);
        schedule.force_collect();
        assert_eq!(schedule.due(100, || start), Some(Replan::Collect));
        assert_eq!(schedule.due(100, || start), None);
    }

    #[test]
    fn closing_entry_ended_mid_slot_lets_the_waiting_leader_in_at_the_replan() {
        // Leader 1 left and leader 2 entered a full window: leader 2 waits for the slot.
        let mut entries = [entry(ConnState::Ready, leader(1))];
        let desired = [leader(2)];
        assert_eq!(
            plan(&entries, &desired),
            [WindowAction::Close {
                connection_index: 0
            }]
        );
        entries[0].closing();
        assert!(plan(&entries, &desired).is_empty());
        let mut schedule = ReplanSchedule::new();
        let start = Instant::now();
        schedule.due(100, || start);
        assert!(
            entries[0]
                .on_event(ConnEventKind::Closed(EndReason::Local))
                .is_some()
        );
        schedule.connection_ended(start);
        // Same slot, the same leaders: the freed slot goes to leader 2.
        assert_eq!(
            schedule.due(100, || start + REOPEN_DELAY),
            Some(Replan::Reuse)
        );
        assert_eq!(plan(&entries, &desired), [open(0, leader(2))]);
    }

    // leader_connection

    #[test]
    fn ready_window_connection_is_used() {
        let conns = [
            ConnEntry::EMPTY,
            entry(ConnState::Ready, leader(1)),
            entry(ConnState::Ready, leader(1)),
        ];
        assert_eq!(leader_connection(&conns, 2, &leader(1).pubkey), Some(1));
    }

    #[test]
    fn ready_extra_to_the_same_validator_replaces_a_window_entry_not_ready() {
        for window_entry in [entry(ConnState::Opening, leader(1)), ConnEntry::EMPTY] {
            let conns = [
                window_entry,
                entry(ConnState::Ready, leader(9)),
                entry(ConnState::Ready, leader(1)),
            ];
            assert_eq!(leader_connection(&conns, 1, &leader(1).pubkey), Some(2));
        }
    }

    #[test]
    fn extra_not_ready_falls_back_to_the_opening_window_entry() {
        for extra_state in [ConnState::Opening, ConnState::Closing] {
            let conns = [
                entry(ConnState::Opening, leader(1)),
                entry(extra_state, leader(1)),
            ];
            assert_eq!(leader_connection(&conns, 1, &leader(1).pubkey), Some(0));
        }
    }

    #[test]
    fn ready_window_entry_after_an_opening_one_for_the_same_leader_is_used() {
        // A close jetz refused leaves the old address's entry live while the new
        // address opens in another slot: the ready one carries the payload.
        let moved = UpcomingLeader {
            addr: SocketAddr::from(([10, 9, 9, 9], 8009)),
            ..leader(1)
        };
        let conns = [
            entry(ConnState::Opening, moved),
            entry(ConnState::Ready, leader(1)),
            entry(ConnState::Ready, leader(1)),
        ];
        assert_eq!(leader_connection(&conns, 2, &leader(1).pubkey), Some(1));
    }

    #[test]
    fn no_live_entry_for_the_leader_is_none() {
        let conns = [
            entry(ConnState::Closing, leader(1)),
            entry(ConnState::Ready, leader(2)),
            entry(ConnState::Opening, leader(1)),
        ];
        assert_eq!(leader_connection(&conns, 2, &leader(1).pubkey), None);
        assert_eq!(leader_connection(&[], 0, &leader(1).pubkey), None);
    }

    #[test]
    fn a_window_entry_beyond_leader_window_is_an_extra() {
        // Entry 1 is an extra here: only a ready one counts.
        let conns = [ConnEntry::EMPTY, entry(ConnState::Opening, leader(1))];
        assert_eq!(leader_connection(&conns, 1, &leader(1).pubkey), None);
    }

    #[test]
    #[should_panic(expected = "mid > len")]
    fn leader_window_past_the_table_panics() {
        leader_connection(&[ConnEntry::EMPTY], 2, &leader(1).pubkey);
    }

    // plan_window

    #[test]
    fn empty_table_opens_every_leader_in_index_order() {
        let entries = [ConnEntry::EMPTY; 3];
        assert_eq!(
            plan(&entries, &[leader(1), leader(2)]),
            [open(0, leader(1)), open(1, leader(2))]
        );
    }

    #[test]
    fn leaders_already_held_are_left_alone() {
        let entries = [
            entry(ConnState::Ready, leader(1)),
            entry(ConnState::Opening, leader(2)),
        ];
        assert!(plan(&entries, &[leader(2), leader(1)]).is_empty());
    }

    #[test]
    fn leader_leaving_is_closed_and_entering_one_takes_a_free_slot() {
        let entries = [
            entry(ConnState::Ready, leader(1)),
            entry(ConnState::Ready, leader(2)),
            ConnEntry::EMPTY,
        ];
        assert_eq!(
            plan(&entries, &[leader(2), leader(3)]),
            [
                WindowAction::Close {
                    connection_index: 0
                },
                open(2, leader(3))
            ]
        );
    }

    #[test]
    fn an_opening_connection_that_left_is_closed_too() {
        let entries = [entry(ConnState::Opening, leader(1))];
        assert_eq!(
            plan(&entries, &[]),
            [WindowAction::Close {
                connection_index: 0
            }]
        );
    }

    #[test]
    fn closing_slot_is_neither_free_nor_a_connection() {
        // Slot 0 is closing to leader 1, which came back: it gets slot 1. Slot 0 is not
        // closed again and not reused.
        let entries = [entry(ConnState::Closing, leader(1)), ConnEntry::EMPTY];
        assert_eq!(plan(&entries, &[leader(1)]), [open(1, leader(1))]);
    }

    #[test]
    fn full_table_opens_what_fits_and_the_rest_waits() {
        // The closed slot is still taken until its last event: leader 3 has no room.
        let entries = [
            entry(ConnState::Ready, leader(1)),
            entry(ConnState::Ready, leader(2)),
        ];
        assert_eq!(
            plan(&entries, &[leader(2), leader(3)]),
            [WindowAction::Close {
                connection_index: 0
            }]
        );
        // One free slot, two new leaders: the first in schedule order gets it.
        let entries = [entry(ConnState::Ready, leader(1)), ConnEntry::EMPTY];
        assert_eq!(
            plan(&entries, &[leader(1), leader(4), leader(5)]),
            [open(1, leader(4))]
        );
    }

    #[test]
    fn duplicate_desired_leaders_are_opened_once() {
        let entries = [ConnEntry::EMPTY; 3];
        assert_eq!(
            plan(&entries, &[leader(1), leader(1), leader(2)]),
            [open(0, leader(1)), open(1, leader(2))]
        );
    }

    #[test]
    fn ended_connection_of_a_leader_still_in_the_window_is_reopened() {
        let mut entries = [
            entry(ConnState::Ready, leader(1)),
            entry(ConnState::Ready, leader(2)),
        ];
        assert_eq!(
            entries[1].on_event(ConnEventKind::Closed(EndReason::IdleTimeout)),
            Some(Ended {
                was_ready: true,
                reason: EndReason::IdleTimeout
            })
        );
        assert_eq!(
            plan(&entries, &[leader(1), leader(2)]),
            [open(1, leader(2))]
        );
    }

    #[test]
    fn changed_address_closes_the_old_connection_and_opens_the_new_one() {
        let moved = UpcomingLeader {
            addr: SocketAddr::from(([10, 9, 9, 9], 8009)),
            ..leader(1)
        };
        let entries = [entry(ConnState::Ready, leader(1)), ConnEntry::EMPTY];
        assert_eq!(
            plan(&entries, &[moved]),
            [
                WindowAction::Close {
                    connection_index: 0
                },
                open(1, moved)
            ]
        );
    }

    #[test]
    fn extra_slots_are_not_planned_by_the_window() {
        // The caller passes only `conns[..leader_window]`; an extra slot after it holding
        // a leader that left the window is never closed by the window.
        let conns = [ConnEntry::EMPTY, entry(ConnState::Ready, leader(9))];
        assert_eq!(plan(&conns[..1], &[leader(1)]), [open(0, leader(1))]);
    }

    #[test]
    fn exactly_entries_len_actions_suffice_for_the_largest_plan() {
        // Two closes and two opens: every entry gets one action.
        let entries = [
            entry(ConnState::Ready, leader(1)),
            entry(ConnState::Opening, leader(2)),
            ConnEntry::EMPTY,
            ConnEntry::EMPTY,
        ];
        assert_eq!(
            plan(&entries, &[leader(3), leader(4)]),
            [
                WindowAction::Close {
                    connection_index: 0
                },
                WindowAction::Close {
                    connection_index: 1
                },
                open(2, leader(3)),
                open(3, leader(4)),
            ]
        );
    }

    #[test]
    #[should_panic(expected = "1 actions cannot hold a plan for 2 entries")]
    fn too_few_actions_panics() {
        let mut actions = [WindowAction::Close {
            connection_index: 0,
        }; 1];
        plan_window(&[ConnEntry::EMPTY; 2], &[], &mut actions);
    }

    // plan_extra

    #[test]
    fn free_extra_slot_opens_when_the_address_is_known() {
        assert_eq!(
            plan_extra(&ConnEntry::EMPTY, 5, Some(leader(1))),
            Some(open(5, leader(1)))
        );
        assert_eq!(plan_extra(&ConnEntry::EMPTY, 5, None), None);
    }

    #[test]
    fn live_extra_slot_is_kept_unless_its_address_changed() {
        for state in [ConnState::Opening, ConnState::Ready] {
            let held = entry(state, leader(1));
            assert_eq!(plan_extra(&held, 5, Some(leader(1))), None);
            // Unknown address: keep what works.
            assert_eq!(plan_extra(&held, 5, None), None);
            let moved = UpcomingLeader {
                addr: SocketAddr::from(([10, 9, 9, 9], 8009)),
                ..leader(1)
            };
            assert_eq!(
                plan_extra(&held, 5, Some(moved)),
                Some(WindowAction::Close {
                    connection_index: 5
                })
            );
        }
    }

    #[test]
    fn closing_extra_slot_waits_for_its_end() {
        let closing = entry(ConnState::Closing, leader(1));
        assert_eq!(plan_extra(&closing, 5, Some(leader(1))), None);
    }

    // ConnEntry

    #[test]
    fn ready_event_makes_an_opening_entry_ready() {
        let mut opening = entry(ConnState::Opening, leader(1));
        assert_eq!(opening.on_event(ConnEventKind::Ready), None);
        assert_eq!(opening.state(), ConnState::Ready);
        assert_eq!(opening.destination(), leader(1));
    }

    #[test]
    fn ready_event_leaves_a_closing_entry_closing() {
        let mut closing = entry(ConnState::Closing, leader(1));
        assert_eq!(closing.on_event(ConnEventKind::Ready), None);
        assert_eq!(closing.state(), ConnState::Closing);
        assert!(!closing.is_live());
    }

    #[test]
    fn reconnected_event_keeps_the_entry_ready() {
        let mut ready = entry(ConnState::Ready, leader(1));
        assert_eq!(ready.on_event(ConnEventKind::Reconnected), None);
        assert_eq!(ready.state(), ConnState::Ready);
    }

    #[test]
    fn open_failed_frees_the_entry_in_any_state() {
        for state in [ConnState::Opening, ConnState::Closing] {
            let mut ended = entry(state, leader(1));
            assert_eq!(
                ended.on_event(ConnEventKind::OpenFailed(EndReason::HandshakeTimeout)),
                Some(Ended {
                    was_ready: false,
                    reason: EndReason::HandshakeTimeout
                })
            );
            assert_eq!(ended, ConnEntry::EMPTY);
        }
    }

    #[test]
    fn closed_frees_a_ready_or_closing_entry() {
        for state in [ConnState::Ready, ConnState::Closing] {
            let mut ended = entry(state, leader(1));
            assert_eq!(
                ended.on_event(ConnEventKind::Closed(EndReason::Local)),
                Some(Ended {
                    was_ready: true,
                    reason: EndReason::Local
                })
            );
            assert_eq!(ended, ConnEntry::EMPTY);
        }
    }

    #[test]
    fn only_a_ready_entry_has_a_connection_to_send_on() {
        for state in [ConnState::Free, ConnState::Opening, ConnState::Closing] {
            assert_eq!(entry(state, leader(1)).ready_conn(), None);
        }
        assert!(entry(ConnState::Opening, leader(1)).is_live());
        assert!(!ConnEntry::EMPTY.is_live());
    }

    #[test]
    fn closing_keeps_the_destination() {
        let mut ready = entry(ConnState::Ready, leader(1));
        ready.closing();
        assert_eq!(ready.state(), ConnState::Closing);
        assert_eq!(ready.destination(), leader(1));
    }
}
