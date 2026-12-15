//! jet2's plan: every object each thread uses, placed once in one region at startup, after
//! which no thread allocates.
//!
//! ```no_run
//! use jet2::{
//!     link::{ring::RingParams, slot_link::SlotLinkParams},
//!     mem::region::Region,
//!     messages::REQUEST_SLOT_SIZE,
//!     sender::SenderParams,
//!     topo::{Plan, PlanParams},
//! };
//! use jet_http::ServerParams;
//!
//! // 1. Layout: validates every size and places every object; no memory yet.
//! let plan = Plan::new(PlanParams {
//!     ingress_server: ServerParams { max_connections: 1024, connection_scratch_bytes: 32 * 1024 },
//!     request_link: SlotLinkParams { slot_count: 1024, slot_size: REQUEST_SLOT_SIZE },
//!     trace_ring: Some(RingParams { depth: 1 << 14 }),
//!     sender: SenderParams {
//!         dedup_capacity: 1 << 16,
//!         payload_slots: 4096,
//!         leader_window: 10,
//!         extra_destinations: 0,
//!     },
//! })?;
//! // 2. Allocation: one region, kept for the process's life.
//! let region = Region::map(plan.footprint())?.leak();
//! // 3a. Format every object at its placement.
//! let formatted = plan.format(region)?;
//! // 3b. Each thread's setup joins its own objects.
//! let (requests_out, requests_in) = formatted.request_link.join();
//! let (identities_out, identities_in) = formatted.identity_link.join();
//! let (traces_out, traces_in) = formatted.trace_ring.map(|ring| ring.join()).unzip();
//! # Ok::<(), Box<dyn std::error::Error>>(())
//! ```
//!
//! The objects, in the order they are placed in the region:
//!
//! ```text
//! region (page aligned)
//!   ingress server memory  (jet-http slots)   + ingress response buffer
//!   admin server memory    (jet-http slots)   + admin response buffer
//!   request link           ingress → sender
//!   identity link          admin   → sender
//!   trace ring             sender  → trace forwarder (only with a trace drain)
//!   sender tables          dedup, payloads, connections
//! ```
//!
//! # Contract
//!
//! * **Sizes are checked once, by [`Plan::new`].** `--check` calls it too; once it returns,
//!   [`Plan::format`] fails only if the region is too small or misaligned.
//! * **The footprint computed is the footprint formatted.** [`Plan::new`] stores every
//!   object's placement, in the order above, and [`Plan::format`] formats each at its stored
//!   placement, in the same order.
//! * **Each object is joined once.** `join` consumes the formatted object, so a ring or link
//!   has exactly one producer and one consumer.

use {
    crate::{
        admin, ingress,
        link::{
            LinkError,
            ring::{Ring, RingParams},
            slot_link::{SlotLink, SlotLinkParams},
        },
        mem::{
            layout::{FormatError, Formatter, Layout, LayoutError, Placement},
            region::PAGE_SIZE,
        },
        messages::{IDENTITY_SEED_BYTES, IdentityChange, TraceRecord, TxMeta},
        sender::{SenderParams, SenderTables, SenderTablesError},
    },
    jet_http::{ServerMemory, ServerParams},
};

/// Identity changes that may wait for the sender. Changes are rare and the admin answers
/// "busy" when this many are pending.
pub const IDENTITY_LINK_SLOTS: u32 = 4;

/// The identity link's params: one seed per slot, in the smallest slot a link allows.
const IDENTITY_LINK: SlotLinkParams = SlotLinkParams {
    slot_count: IDENTITY_LINK_SLOTS,
    slot_size: 64,
};
const _: () = assert!(IDENTITY_SEED_BYTES <= IDENTITY_LINK.slot_size as usize);

/// The alignment of the two response buffers: a cache line, so neither shares one with its
/// neighbours.
const RESPONSE_ALIGNMENT: usize = 64;

// A region is page aligned, so every object it holds must need at most a page.
const _: () = assert!(ServerParams::ALIGNMENT <= PAGE_SIZE);
const _: () = assert!(RESPONSE_ALIGNMENT <= PAGE_SIZE);
const _: () = assert!(SlotLink::<'static, TxMeta>::ALIGNMENT <= PAGE_SIZE);
const _: () = assert!(SlotLink::<'static, IdentityChange>::ALIGNMENT <= PAGE_SIZE);
const _: () = assert!(Ring::<'static, TraceRecord>::ALIGNMENT <= PAGE_SIZE);
const _: () = assert!(SenderTables::ALIGNMENT <= PAGE_SIZE);

/// Why the plan could not be made, or the region formatted.
#[derive(Debug, thiserror::Error)]
pub enum PlanError {
    /// A server's [`ServerParams`] are invalid.
    #[error("server params: {0}")]
    ServerParams(#[from] jet_http::ParamsError),
    /// A server's memory could not be formatted.
    #[error("server memory: {0}")]
    ServerFormat(#[from] jet_http::FormatError),
    /// A ring's or link's params are invalid.
    #[error("link: {0}")]
    Link(#[from] LinkError),
    /// The sender's params are invalid.
    #[error("sender tables: {0}")]
    Sender(#[from] SenderTablesError),
    /// The footprint overflows `usize`.
    #[error("layout: {0}")]
    Layout(#[from] LayoutError),
    /// The region is too small or misaligned.
    #[error("region: {0}")]
    Format(#[from] FormatError),
}

/// The sizes of everything jet2 places at startup.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PlanParams {
    /// The transaction port's connections and buffers: the ingress server's params.
    pub ingress_server: ServerParams,
    /// Transactions that may wait between the ingress and sender threads.
    pub request_link: SlotLinkParams,
    /// Trace records that may wait for the trace forwarder; `None` without a trace drain.
    pub trace_ring: Option<RingParams>,
    /// The sender thread's tables.
    pub sender: SenderParams,
}

/// Where each object goes in the region, in the order they are placed.
#[derive(Debug, Clone, Copy)]
struct PlanPlacements {
    /// The ingress server's memory.
    ingress_server: Placement,
    /// The ingress handler's response buffer.
    ingress_response: Placement,
    /// The admin server's memory.
    admin_server: Placement,
    /// The admin handler's response buffer.
    admin_response: Placement,
    /// The request link, ingress to sender.
    request_link: Placement,
    /// The identity link, admin to sender.
    identity_link: Placement,
    /// The trace ring, sender to trace forwarder; `None` without a trace drain.
    trace_ring: Option<Placement>,
    /// The sender's tables.
    sender_tables: Placement,
}

/// jet2's plan: every object's placement in the region, worked out from [`PlanParams`]
/// before any memory exists.
///
/// [`Plan::new`] validates every size and places every object; [`Plan::footprint`] is how
/// many bytes to map; [`Plan::format`] formats every object into the region and hands them
/// back, for each thread to join its own.
///
/// # Examples
///
/// ```ignore
/// let plan = Plan::new(plan_params(&config)?)?;
/// let region = Region::map(plan.footprint())?.leak();
/// let formatted = plan.format(region)?;
/// let (requests_out, requests_in) = formatted.request_link.join();
/// ```
#[derive(Debug, Clone, Copy)]
pub struct Plan {
    /// The sizes every object is formatted with.
    params: PlanParams,
    /// The footprint and largest alignment of everything placed.
    layout: Layout,
    /// Each object's placement.
    placements: PlanPlacements,
}

impl Plan {
    /// Validates `params` and places every object, in the order of the module docs.
    ///
    /// Call it at startup before mapping the region, and from `--check`: every size error
    /// comes from here.
    ///
    /// # Arguments
    ///
    /// * `params` - The sizes of everything placed.
    ///
    /// # Returns
    ///
    /// The plan: [`Plan::footprint`] bytes to map, then [`Plan::format`].
    ///
    /// # Errors
    ///
    /// [`PlanError::ServerParams`] if the ingress server's params are invalid,
    /// [`PlanError::Link`] if the request link's or trace ring's are,
    /// [`PlanError::Sender`] if the sender's dedup capacity is not a power of two of at least
    /// 4 (or its size overflows), and [`PlanError::Layout`] if the footprint overflows
    /// `usize`.
    pub fn new(params: PlanParams) -> Result<Self, PlanError> {
        let mut layout = Layout::new();
        // The order of these calls is the order of the objects in the region, and the
        // order `format` formats them in.
        let ingress_server =
            layout.place(ServerParams::ALIGNMENT, params.ingress_server.footprint()?)?;
        let ingress_response = layout.place(RESPONSE_ALIGNMENT, ingress::RESPONSE_BYTES)?;
        let admin_server =
            layout.place(ServerParams::ALIGNMENT, admin::SERVER_PARAMS.footprint()?)?;
        let admin_response = layout.place(RESPONSE_ALIGNMENT, admin::RESPONSE_BYTES)?;
        let request_link = layout.place(
            SlotLink::<TxMeta>::ALIGNMENT,
            SlotLink::<TxMeta>::footprint(&params.request_link)?,
        )?;
        let identity_link = layout.place(
            SlotLink::<IdentityChange>::ALIGNMENT,
            SlotLink::<IdentityChange>::footprint(&IDENTITY_LINK)?,
        )?;
        let trace_ring = match &params.trace_ring {
            Some(trace_ring) => Some(layout.place(
                Ring::<TraceRecord>::ALIGNMENT,
                Ring::<TraceRecord>::footprint(trace_ring)?,
            )?),
            None => None,
        };
        let sender_tables = layout.place(
            SenderTables::ALIGNMENT,
            SenderTables::footprint(&params.sender)?,
        )?;
        Ok(Self {
            params,
            layout,
            placements: PlanPlacements {
                ingress_server,
                ingress_response,
                admin_server,
                admin_response,
                request_link,
                identity_link,
                trace_ring,
                sender_tables,
            },
        })
    }

    /// The bytes [`Plan::format`] needs, from the region's start.
    ///
    /// # Returns
    ///
    /// The end of the last object placed: the length to pass to
    /// [`Region::map`](crate::mem::region::Region::map).
    pub const fn footprint(&self) -> usize {
        self.layout.footprint()
    }

    /// The alignment the region's start must meet: the largest of any object's. At most
    /// [`PAGE_SIZE`], so a [`Region`](crate::mem::region::Region) always meets it.
    ///
    /// # Returns
    ///
    /// A power of two.
    pub const fn max_align(&self) -> usize {
        self.layout.max_align()
    }

    /// Formats every object at its placement in `region`.
    ///
    /// Call it once, on the region mapped for [`Plan::footprint`], before any thread starts;
    /// then each thread's setup joins its own objects from the result.
    ///
    /// # Arguments
    ///
    /// * `region` - At least [`Plan::footprint`] bytes, starting at a multiple of
    ///   [`Plan::max_align`]. Its contents do not matter.
    ///
    /// # Returns
    ///
    /// Every object, formatted and not joined yet.
    ///
    /// # Errors
    ///
    /// [`PlanError::Format`] if `region` is too small or misaligned; nothing is written then.
    /// The other variants can't happen for a plan [`Plan::new`] returned, as it checked the
    /// same params.
    pub fn format<'a>(&self, region: &'a mut [u8]) -> Result<Formatted<'a>, PlanError> {
        let placements = &self.placements;
        let mut formatter = Formatter::new(region, &self.layout)?;
        // Same order as `Plan::new`: the formatter hands out placements in increasing order.
        let ingress_server = ServerMemory::format(
            formatter.bytes(placements.ingress_server)?,
            &self.params.ingress_server,
        )?;
        let ingress_response = formatter.bytes(placements.ingress_response)?;
        let admin_server = ServerMemory::format(
            formatter.bytes(placements.admin_server)?,
            &admin::SERVER_PARAMS,
        )?;
        let admin_response = formatter.bytes(placements.admin_response)?;
        let request_link = SlotLink::new(
            formatter.bytes(placements.request_link)?,
            &self.params.request_link,
        )?;
        let identity_link =
            SlotLink::new(formatter.bytes(placements.identity_link)?, &IDENTITY_LINK)?;
        // `Plan::new` placed a trace ring exactly when its params are present.
        let trace_ring = match (&self.params.trace_ring, placements.trace_ring) {
            (Some(trace_ring), Some(placement)) => {
                Some(Ring::new(formatter.bytes(placement)?, trace_ring)?)
            }
            _ => None,
        };
        let sender_tables = SenderTables::new(
            formatter.bytes(placements.sender_tables)?,
            &self.params.sender,
        )?;
        Ok(Formatted {
            ingress_server,
            ingress_response,
            admin_server,
            admin_response,
            request_link,
            identity_link,
            trace_ring,
            sender_tables,
        })
    }
}

/// Every object of the plan, formatted and not joined yet. Each field goes to the threads
/// named in its doc, which join it.
pub struct Formatted<'a> {
    /// Ingress thread: the transaction server's connection slots.
    pub ingress_server: ServerMemory<'a>,
    /// Ingress thread: where responses are written.
    pub ingress_response: &'a mut [u8],
    /// Admin thread: the admin server's connection slots.
    pub admin_server: ServerMemory<'a>,
    /// Admin thread: where JSON-RPC responses are written.
    pub admin_response: &'a mut [u8],
    /// Validated transactions: the ingress thread joins the producer, the sender thread the
    /// consumer.
    pub request_link: SlotLink<'a, TxMeta>,
    /// Identity changes, each seed in its slot: the admin thread joins the producer, the
    /// sender thread the consumer.
    pub identity_link: SlotLink<'a, IdentityChange>,
    /// Trace records: the sender thread joins the producer, the trace forwarder (tokio) the
    /// consumer. `None` without a trace drain.
    pub trace_ring: Option<Ring<'a, TraceRecord>>,
    /// Sender thread: its tables.
    pub sender_tables: SenderTables<'a>,
}

#[cfg(test)]
mod tests {
    use {
        super::*,
        crate::{link::CACHE_LINE, mem::region::Region, messages::REQUEST_SLOT_SIZE},
    };

    /// Small plan params: 4 ingress connections, 8 request slots, a 64-entry dedup table.
    ///
    /// # Arguments
    ///
    /// * `trace_ring` - The trace ring's params; `None` for no trace drain.
    ///
    /// # Returns
    ///
    /// Valid params.
    fn plan_params(trace_ring: Option<RingParams>) -> PlanParams {
        PlanParams {
            ingress_server: ServerParams {
                max_connections: 4,
                connection_scratch_bytes: 32 * 1024,
            },
            request_link: SlotLinkParams {
                slot_count: 8,
                slot_size: REQUEST_SLOT_SIZE,
            },
            trace_ring,
            sender: SenderParams {
                dedup_capacity: 64,
                payload_slots: 16,
                leader_window: 10,
                extra_destinations: 2,
            },
        }
    }

    #[test]
    fn the_footprint_is_exactly_what_format_formats() {
        for trace_ring in [None, Some(RingParams { depth: 16 })] {
            let plan = Plan::new(plan_params(trace_ring)).unwrap();
            let footprint = plan.footprint();
            let mut region = Region::map(footprint).unwrap();
            assert!(matches!(
                plan.format(&mut region.bytes_mut()[..footprint - 1]),
                Err(PlanError::Format(FormatError::TooSmall { needed, available }))
                    if needed == footprint && available == footprint - 1
            ));
            let formatted = plan.format(&mut region.bytes_mut()[..footprint]).unwrap();
            assert_eq!(formatted.ingress_response.len(), ingress::RESPONSE_BYTES);
            assert_eq!(formatted.admin_response.len(), admin::RESPONSE_BYTES);
            assert_eq!(formatted.trace_ring.is_some(), trace_ring.is_some());
        }
    }

    #[test]
    fn objects_are_placed_in_the_plan_order_and_the_last_ends_the_footprint() {
        let plan = Plan::new(plan_params(Some(RingParams { depth: 16 }))).unwrap();
        let placements = plan.placements;
        let in_order = [
            placements.ingress_server,
            placements.ingress_response,
            placements.admin_server,
            placements.admin_response,
            placements.request_link,
            placements.identity_link,
            placements.trace_ring.unwrap(),
            placements.sender_tables,
        ];
        for pair in in_order.windows(2) {
            assert!(pair[0].offset + pair[0].size <= pair[1].offset, "{pair:?}");
        }
        let last = placements.sender_tables;
        assert_eq!(last.offset + last.size, plan.footprint());
        assert_eq!(
            placements.request_link.size,
            SlotLink::<TxMeta>::footprint(&plan.params.request_link).unwrap()
        );
        // Without a trace drain nothing is placed for it.
        let without = Plan::new(plan_params(None)).unwrap();
        assert!(without.placements.trace_ring.is_none());
        assert!(without.footprint() < plan.footprint());
    }

    #[test]
    fn the_max_align_is_a_cache_line_at_most_a_page() {
        let plan = Plan::new(plan_params(None)).unwrap();
        assert_eq!(plan.max_align(), CACHE_LINE);
        assert!(plan.max_align() <= PAGE_SIZE);
    }

    #[test]
    fn the_formatted_links_connect_their_two_ends() {
        let plan = Plan::new(plan_params(Some(RingParams { depth: 16 }))).unwrap();
        let mut region = Region::map(plan.footprint()).unwrap();
        let formatted = plan.format(region.bytes_mut()).unwrap();
        let (mut requests_out, mut requests_in) = formatted.request_link.join();
        let (transaction, wire) = crate::messages::test_transfer();
        let view =
            agave_transaction_view::transaction_view::SanitizedTransactionView::try_new_sanitized(
                wire.as_slice(),
                &crate::transaction::SANITIZE_CONFIG,
            )
            .unwrap();
        crate::messages::Request::new(&view, &[], None, None)
            .unwrap()
            .publish(requests_out.claim().unwrap());
        let received = requests_in.pop().unwrap();
        let request =
            crate::messages::RequestView::new(requests_in.slot_bytes(received.slot), &received);
        assert_eq!(
            (request.signature(), request.wire()),
            (transaction.signatures[0], wire.as_slice())
        );

        let (mut identities_out, mut identities_in) = formatted.identity_link.join();
        let change = IdentityChange {
            pubkey: Default::default(),
        };
        let mut slot = identities_out.claim().unwrap();
        slot.buf_mut()[..IDENTITY_SEED_BYTES].fill(1);
        slot.publish(IDENTITY_SEED_BYTES, change);
        let received = identities_in.pop().unwrap();
        assert_eq!(
            (received.meta, identities_in.payload(&received)),
            (change, &[1; IDENTITY_SEED_BYTES][..])
        );
        identities_in.release_wiped(received.slot);
        // Exactly full at `IDENTITY_LINK_SLOTS`, one more is refused.
        for _ in 0..IDENTITY_LINK_SLOTS {
            identities_out.claim().unwrap().publish(0, change);
        }
        assert!(identities_out.claim().is_none());

        let (mut traces_out, mut traces_in) = formatted.trace_ring.unwrap().join();
        assert!(traces_in.pop().is_none());
        let record = TraceRecord {
            info: yellowstone_jet::transactions::JetTxnInfo {
                signature: Default::default(),
                send_at_slot: 42,
                x_request_id: None,
                x_subscription_id: None,
                signer: Default::default(),
            },
            leader: Default::default(),
            leader_addr: std::net::SocketAddr::from(([10, 0, 0, 1], 8009)),
            event: crate::messages::TraceEvent::Acked,
        };
        traces_out.push(record).unwrap();
        assert_eq!(
            traces_in.pop().map(|record| record.info.send_at_slot),
            Some(42)
        );
    }

    #[test]
    fn bad_link_params_are_refused_before_any_region_exists() {
        let mut bad = plan_params(None);
        bad.request_link.slot_count = 3;
        assert!(matches!(
            Plan::new(bad),
            Err(PlanError::Link(LinkError::DepthNotPowerOfTwo(3)))
        ));
        let mut bad = plan_params(None);
        bad.request_link.slot_size = 100;
        assert!(matches!(
            Plan::new(bad),
            Err(PlanError::Link(LinkError::BadSlotSize(100)))
        ));
        let bad = plan_params(Some(RingParams { depth: 5 }));
        assert!(matches!(
            Plan::new(bad),
            Err(PlanError::Link(LinkError::DepthNotPowerOfTwo(5)))
        ));
    }

    #[test]
    fn a_dedup_capacity_not_a_power_of_two_is_an_error_not_a_panic() {
        for capacity in [0, 2, 3, 50_000] {
            let mut bad = plan_params(None);
            bad.sender.dedup_capacity = capacity;
            assert!(matches!(
                Plan::new(bad),
                Err(PlanError::Sender(SenderTablesError::DedupCapacity(c))) if c == capacity
            ));
        }
    }

    #[test]
    fn bad_server_params_are_refused() {
        let mut bad = plan_params(None);
        bad.ingress_server.max_connections = 0;
        assert!(matches!(
            Plan::new(bad),
            Err(PlanError::ServerParams(
                jet_http::ParamsError::NoConnections
            ))
        ));
    }

    #[test]
    fn a_region_not_at_the_max_alignment_is_refused() {
        let plan = Plan::new(plan_params(None)).unwrap();
        let mut region = Region::map(plan.footprint() + PAGE_SIZE).unwrap();
        assert!(matches!(
            plan.format(&mut region.bytes_mut()[64..]),
            Err(PlanError::Format(FormatError::Misaligned { alignment, .. }))
                if alignment == plan.max_align()
        ));
    }
}
