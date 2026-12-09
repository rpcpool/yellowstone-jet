//! jet2's memory: every thread's piece and every link between threads, sized once and carved
//! from one region at startup, after which no thread allocates.
//!
//! ```text
//! region (REGION_ALIGN)
//!   ingress server memory  (jet-http slots)   + ingress response buffer
//!   admin server memory    (jet-http slots)   + admin response buffer
//!   requests slot link     ingress → sender
//!   identities ring        admin   → sender
//!   traces ring            sender  → trace forwarder (only with a trace drain)
//!   sender tables          dedup, payloads, connections
//! ```
//!
//! [`Topology::footprint`] and [`Topology::format`] walk the pieces in that same order, so the
//! size computed is the size carved.
//!
//! # Examples
//!
//! ```ignore
//! let footprint = topology.footprint()?;
//! let region = reserve(footprint, REGION_ALIGN); // here: a leaked, aligned Vec
//! let memory = topology.format(region)?;
//! let ingress = IngressHandler::new(deps, memory.ingress_response);
//! ```

use {
    crate::{
        admin,
        carve::{CarveError, Carver, Footprint, REGION_ALIGN},
        ingress,
        link::{
            LinkError,
            ring::{self, RingConsumer, RingLayout, RingProducer},
            slot_link::{self, LinkConsumer, LinkProducer, SlotLinkLayout},
        },
        messages::{IdentityChange, TraceRecord, TxMeta},
        sender::{SenderLayout, SenderTables},
    },
    jet_http::{LayoutError, ServerLayout, ServerMemory},
};

/// Identity changes that may wait for the sender. Changes are rare and the admin answers
/// "busy" when this many are pending.
pub const IDENTITY_RING_DEPTH: u32 = 4;

/// Why the memory could not be sized or laid out.
#[derive(Debug, thiserror::Error)]
pub enum TopologyError {
    /// A server layout is invalid.
    #[error("server layout: {0}")]
    ServerLayout(#[from] LayoutError),
    /// A server's memory could not be formatted.
    #[error("server memory: {0}")]
    ServerFormat(#[from] jet_http::FormatError),
    /// A link's sizes are invalid.
    #[error("link: {0}")]
    Link(#[from] LinkError),
    /// The region is too small or misaligned, or a size overflowed.
    #[error("region: {0}")]
    Carve(#[from] CarveError),
    /// The sender's dedup table must have a power-of-two number of entries.
    #[error("dedup capacity {0} is not a power of two")]
    DedupCapacity(u32),
}

/// The sizes of everything jet2 lays out at startup.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Topology {
    /// The transaction port's connections and buffers.
    pub ingress_server: ServerLayout,
    /// Transactions that may wait between the ingress and sender threads.
    pub request_link: SlotLinkLayout,
    /// Trace records that may wait for the trace forwarder; `None` without a trace drain.
    pub trace_ring: Option<RingLayout>,
    /// The sender thread's tables.
    pub sender: SenderLayout,
}

/// Every thread's memory, carved. Each field goes to the thread named in its doc.
pub struct ThreadMemory<'a> {
    /// Ingress thread: the transaction server's connection slots.
    pub ingress_server: ServerMemory<'a>,
    /// Ingress thread: where responses are written.
    pub ingress_response: &'a mut [u8],
    /// Admin thread: the admin server's connection slots.
    pub admin_server: ServerMemory<'a>,
    /// Admin thread: where JSON-RPC responses are written.
    pub admin_response: &'a mut [u8],
    /// Ingress thread: sends validated transactions.
    pub requests_out: LinkProducer<'a, TxMeta>,
    /// Sender thread: receives them.
    pub requests_in: LinkConsumer<'a, TxMeta>,
    /// Admin thread: sends identity changes.
    pub identities_out: RingProducer<'a, IdentityChange>,
    /// Sender thread: receives them.
    pub identities_in: RingConsumer<'a, IdentityChange>,
    /// Sender thread: sends trace records; `None` without a trace drain.
    pub traces_out: Option<RingProducer<'a, TraceRecord>>,
    /// Trace forwarder (tokio): receives them.
    pub traces_in: Option<RingConsumer<'a, TraceRecord>>,
    /// Sender thread: its tables.
    pub sender_tables: SenderTables<'a>,
}

impl Topology {
    /// The bytes [`Topology::format`] needs, from a region aligned to [`REGION_ALIGN`].
    ///
    /// # Returns
    ///
    /// The region's length.
    ///
    /// # Errors
    ///
    /// [`TopologyError::ServerLayout`] if a server layout is invalid,
    /// [`TopologyError::Link`] if a link size is, [`TopologyError::DedupCapacity`] if the
    /// dedup table's is, [`TopologyError::Carve`] on overflow.
    pub fn footprint(&self) -> Result<usize, TopologyError> {
        self.request_link.validate()?;
        if !self.sender.dedup_capacity.is_power_of_two() {
            return Err(TopologyError::DedupCapacity(self.sender.dedup_capacity));
        }
        if let Some(trace_ring) = &self.trace_ring {
            trace_ring.validate()?;
        }
        let mut footprint = Footprint::default();
        footprint
            .add_bytes(self.ingress_server.footprint()?, ServerLayout::ALIGN)
            .add_bytes(ingress::RESPONSE_BYTES, 64)
            .add_bytes(admin::LAYOUT.footprint()?, ServerLayout::ALIGN)
            .add_bytes(admin::RESPONSE_BYTES, 64);
        self.request_link.add_to::<TxMeta>(&mut footprint);
        RingLayout {
            depth: IDENTITY_RING_DEPTH,
        }
        .add_to::<IdentityChange>(&mut footprint);
        if let Some(trace_ring) = &self.trace_ring {
            trace_ring.add_to::<TraceRecord>(&mut footprint);
        }
        self.sender.add_to(&mut footprint);
        Ok(footprint.checked_total()?)
    }

    /// Lays everything out in `region`.
    ///
    /// # Arguments
    ///
    /// * `region` - At least [`Topology::footprint`] bytes, starting at a multiple of
    ///   [`REGION_ALIGN`]. Need not be zeroed.
    ///
    /// # Returns
    ///
    /// Each thread's memory and both ends of every link.
    ///
    /// # Errors
    ///
    /// As [`Topology::footprint`], plus [`TopologyError::Carve`] if `region` is too small or
    /// misaligned and [`TopologyError::ServerFormat`] if a server's memory cannot be formatted.
    pub fn format<'a>(&self, region: &'a mut [u8]) -> Result<ThreadMemory<'a>, TopologyError> {
        const _: () = assert!(ServerLayout::ALIGN <= REGION_ALIGN);
        self.footprint()?;
        let mut carver = Carver::new(region);
        let ingress_server = ServerMemory::format(
            carver.take_bytes(self.ingress_server.footprint()?, ServerLayout::ALIGN)?,
            &self.ingress_server,
        )?;
        let ingress_response = carver.take_bytes(ingress::RESPONSE_BYTES, 64)?;
        let admin_server = ServerMemory::format(
            carver.take_bytes(admin::LAYOUT.footprint()?, ServerLayout::ALIGN)?,
            &admin::LAYOUT,
        )?;
        let admin_response = carver.take_bytes(admin::RESPONSE_BYTES, 64)?;
        let (requests_out, requests_in) =
            slot_link::format::<TxMeta>(&mut carver, &self.request_link)?;
        let (identities_out, identities_in) = ring::format::<IdentityChange>(
            &mut carver,
            &RingLayout {
                depth: IDENTITY_RING_DEPTH,
            },
        )?;
        let (traces_out, traces_in) = match &self.trace_ring {
            Some(trace_ring) => {
                let (out, into) = ring::format::<TraceRecord>(&mut carver, trace_ring)?;
                (Some(out), Some(into))
            }
            None => (None, None),
        };
        let sender_tables = self.sender.format(&mut carver)?;
        Ok(ThreadMemory {
            ingress_server,
            ingress_response,
            admin_server,
            admin_response,
            requests_out,
            requests_in,
            identities_out,
            identities_in,
            traces_out,
            traces_in,
            sender_tables,
        })
    }
}

#[cfg(test)]
mod tests {
    use {super::*, crate::messages::REQUEST_SLOT_SIZE};

    fn topology(trace_ring: Option<RingLayout>) -> Topology {
        Topology {
            ingress_server: ServerLayout {
                max_connections: 4,
                connection_scratch_bytes: 32 * 1024,
            },
            request_link: SlotLinkLayout {
                slot_count: 8,
                slot_size: REQUEST_SLOT_SIZE,
            },
            trace_ring,
            sender: SenderLayout {
                dedup_capacity: 64,
                payload_slots: 16,
                leader_window: 10,
                extra_destinations: 2,
            },
        }
    }

    fn region(len: usize) -> &'static mut [u8] {
        let slab = vec![0u8; len + REGION_ALIGN].leak();
        let offset = slab.as_ptr().align_offset(REGION_ALIGN);
        &mut slab[offset..offset + len]
    }

    #[test]
    fn the_footprint_is_exactly_what_format_carves() {
        for trace_ring in [None, Some(RingLayout { depth: 16 })] {
            let topology = topology(trace_ring);
            let footprint = topology.footprint().unwrap();
            let memory = topology.format(region(footprint)).unwrap();
            assert_eq!(memory.ingress_response.len(), ingress::RESPONSE_BYTES);
            assert_eq!(memory.admin_response.len(), admin::RESPONSE_BYTES);
            assert_eq!(memory.traces_in.is_some(), trace_ring.is_some());
            // One byte less does not fit.
            assert!(matches!(
                topology.format(region(footprint - 1)),
                Err(TopologyError::Carve(CarveError::TooSmall { .. })
                    | TopologyError::ServerFormat(_))
            ));
        }
    }

    #[test]
    fn the_links_connect_their_two_ends() {
        let topology = topology(Some(RingLayout { depth: 16 }));
        let mut memory = topology
            .format(region(topology.footprint().unwrap()))
            .unwrap();
        let mut slot = memory.requests_out.claim().unwrap();
        slot.buf_mut()[0] = 1;
        let meta = TxMeta {
            signature: Default::default(),
            signer: Default::default(),
            recent_blockhash: Default::default(),
            durable_nonce: false,
            x_request_id: None,
            x_subscription_id: None,
            policy_count: 0,
        };
        slot.publish(1, meta);
        assert_eq!(memory.requests_in.pop().unwrap().meta, meta);
        let change = IdentityChange {
            seed: [1; 32],
            pubkey: Default::default(),
        };
        memory.identities_out.push(change).unwrap();
        assert_eq!(memory.identities_in.pop(), Some(change));
    }

    #[test]
    fn bad_link_sizes_are_refused_before_carving() {
        let mut bad = topology(None);
        bad.request_link.slot_count = 3;
        assert!(matches!(
            bad.footprint(),
            Err(TopologyError::Link(LinkError::DepthNotPowerOfTwo(3)))
        ));
        let mut bad = topology(Some(RingLayout { depth: 5 }));
        bad.request_link.slot_count = 8;
        assert!(matches!(
            bad.footprint(),
            Err(TopologyError::Link(LinkError::DepthNotPowerOfTwo(5)))
        ));
    }

    #[test]
    fn a_dedup_capacity_not_a_power_of_two_is_an_error_not_a_panic() {
        for capacity in [0, 3, 50_000] {
            let mut bad = topology(None);
            bad.sender.dedup_capacity = capacity;
            assert!(
                matches!(bad.footprint(), Err(TopologyError::DedupCapacity(c)) if c == capacity)
            );
            assert!(matches!(
                bad.format(region(4096)),
                Err(TopologyError::DedupCapacity(_))
            ));
        }
    }

    #[test]
    fn misaligned_region_is_refused() {
        let topology = topology(None);
        let footprint = topology.footprint().unwrap();
        let region = region(footprint + 64);
        assert!(matches!(
            topology.format(&mut region[64..]),
            Err(TopologyError::Carve(CarveError::Misaligned))
        ));
    }
}
