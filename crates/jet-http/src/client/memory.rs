//! The client's memory: one slot per connection, each with a request buffer and a response
//! buffer, laid out in one region the caller provides.

use {
    super::{
        connection::Connection,
        error::{ClientFormatError, ClientParamsError},
    },
    crate::{
        error::RegionTooSmall,
        layout::{ArrayPlacement, Formatter, Layout, MAX_ALIGNMENT, Placement, Table},
    },
    std::mem::size_of,
};

/// Most connections one [`Client`](super::Client) may hold.
pub const MAX_CLIENT_CONNECTIONS: usize = 1 << 16;
/// Smallest `request_bytes`: room for a minimal request head.
pub const MIN_REQUEST_BYTES: usize = super::MIN_HEAD_BYTES;
/// Smallest `response_bytes`: room for a minimal response head.
pub const MIN_RESPONSE_BYTES: usize = 64;
/// Largest `request_bytes` or `response_bytes`.
pub const MAX_BUFFER_BYTES: usize = 1 << 30;

/// Where each connection's buffers start: cache-line aligned, so neighbours never share a
/// line.
const BUFFER_ALIGNMENT: usize = 64;

/// The sizes that decide how much memory a [`Client`](super::Client) needs. Compute the size
/// with [`ClientParams::footprint`] before allocating, then hand the region to
/// [`ClientMemory::format`].
///
/// For jet2's trace drain: one connection per request in flight (the drain keeps up to 10),
/// `request_bytes` at least the largest NDJSON batch plus
/// [`ClientConfig::max_head_bytes`](super::ClientConfig::max_head_bytes), and a small
/// `response_bytes`, since an insert's reply is a few hundred bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ClientParams {
    /// Most connections open at once, which is also the most requests in flight.
    pub max_connections: usize,
    /// Bytes each connection has for the request being sent: the head area
    /// ([`ClientConfig::max_head_bytes`](super::ClientConfig::max_head_bytes)) and then the
    /// body.
    pub request_bytes: usize,
    /// Bytes each connection has for a response, head and body together. A larger response
    /// fails with [`RequestError::ResponseTooLarge`](super::RequestError::ResponseTooLarge).
    pub response_bytes: usize,
}

impl Default for ClientParams {
    /// 10 connections, each with 1 MiB for the request and 16 KiB for the response.
    fn default() -> Self {
        Self {
            max_connections: 10,
            request_bytes: 1 << 20,
            response_bytes: 16 * 1024,
        }
    }
}

impl ClientParams {
    /// The alignment the region given to [`ClientMemory::format`] must start at.
    pub const ALIGNMENT: usize = MAX_ALIGNMENT;

    /// Checks that memory can be formatted for these params.
    ///
    /// # Errors
    ///
    /// The first [`ClientParamsError`] that applies, in the order the variants are declared.
    pub const fn validate(&self) -> Result<(), ClientParamsError> {
        if self.max_connections == 0 {
            return Err(ClientParamsError::NoConnections);
        }
        if self.max_connections > MAX_CLIENT_CONNECTIONS {
            return Err(ClientParamsError::TooManyConnections);
        }
        if self.request_bytes < MIN_REQUEST_BYTES {
            return Err(ClientParamsError::RequestBufferTooSmall);
        }
        if self.request_bytes > MAX_BUFFER_BYTES {
            return Err(ClientParamsError::RequestBufferTooLarge);
        }
        if self.response_bytes < MIN_RESPONSE_BYTES {
            return Err(ClientParamsError::ResponseBufferTooSmall);
        }
        if self.response_bytes > MAX_BUFFER_BYTES {
            return Err(ClientParamsError::ResponseBufferTooLarge);
        }
        Ok(())
    }

    /// The exact number of bytes [`ClientMemory::format`] needs: about
    /// `max_connections * (request_bytes + response_bytes)`, plus a few hundred bytes per
    /// connection for its state.
    ///
    /// # Errors
    ///
    /// The [`ClientParamsError`] from [`ClientParams::validate`].
    pub const fn footprint(&self) -> Result<usize, ClientParamsError> {
        if let Err(error) = self.validate() {
            return Err(error);
        }
        Ok(self.place().0.footprint())
    }

    /// Bytes between the starts of two consecutive connections' buffers.
    const fn buffer_stride(&self) -> usize {
        round_up(self.request_bytes, BUFFER_ALIGNMENT)
            + round_up(self.response_bytes, BUFFER_ALIGNMENT)
    }

    /// Places every object of the client's memory; [`ClientParams::footprint`] and
    /// [`ClientMemory::format`] both use these placements.
    const fn place<'a>(&self) -> (Layout, ClientPlacements<'a>) {
        let connections = self.max_connections;
        let mut layout = Layout::new();
        let placements = ClientPlacements {
            buffers: layout.place(BUFFER_ALIGNMENT, connections * self.buffer_stride()),
            slots: layout.place_array(connections),
            ready_slots: layout.place_array(connections),
        };
        (layout, placements)
    }
}

/// Where each object of a [`ClientMemory`] sits in its region.
struct ClientPlacements<'a> {
    /// Every connection's buffers, [`ClientParams::buffer_stride`] bytes each.
    buffers: Placement,
    slots: ArrayPlacement<ConnectionSlot<'a>>,
    /// The ring of slot indices to drive on the next poll.
    ready_slots: ArrayPlacement<u32>,
}

/// Rounds `value` up to a multiple of `alignment`, a power of two.
const fn round_up(value: usize, alignment: usize) -> usize {
    (value + alignment - 1) & !(alignment - 1)
}

/// One connection's buffers and state.
pub(crate) struct ConnectionSlot<'a> {
    /// The head area, then the body of the request being sent.
    pub(crate) request: &'a mut [u8],
    /// The response being received.
    pub(crate) response: &'a mut [u8],
    pub(crate) connection: Connection,
    /// The slot is in the ready ring.
    queued: bool,
}

/// The client's state, laid out in memory the caller owns. Built only by
/// [`ClientMemory::format`], then handed to [`Client::new`](super::Client::new).
///
/// # Examples
///
/// ```ignore
/// let memory = ClientMemory::format(region, &params)?;
/// let client = Client::new(endpoint, ClientConfig::default(), memory)?;
/// ```
pub struct ClientMemory<'a> {
    params: ClientParams,
    slots: Table<'a, ConnectionSlot<'a>>,
    /// Slots to drive on the next poll, each at most once (its `queued` flag), so
    /// `max_connections` entries always suffice.
    ready_slots: Table<'a, u32>,
    ready_head: usize,
    ready_count: usize,
}

impl<'a> ClientMemory<'a> {
    /// Formats `region` for `params`.
    ///
    /// `region` holds at least [`ClientParams::footprint`] bytes, starts at a multiple of
    /// [`ClientParams::ALIGNMENT`], and is borrowed for as long as the client lives. Its
    /// previous contents do not matter; bytes past the footprint are left alone.
    ///
    /// # Errors
    ///
    /// [`ClientFormatError::Params`] for invalid params, [`ClientFormatError::Misaligned`]
    /// when `region` starts at the wrong address, [`ClientFormatError::TooSmall`] when it is
    /// shorter than the footprint. Nothing is written in any of these cases.
    pub fn format(region: &'a mut [u8], params: &ClientParams) -> Result<Self, ClientFormatError> {
        params.validate()?;
        let (layout, placements) = params.place();
        let needed = layout.footprint();
        let address = region.as_ptr().addr();
        if !address.is_multiple_of(ClientParams::ALIGNMENT) {
            return Err(ClientFormatError::Misaligned(address));
        }
        if region.len() < needed {
            return Err(RegionTooSmall {
                needed,
                available: region.len(),
            }
            .into());
        }
        let request_bytes = params.request_bytes;
        let response_bytes = params.response_bytes;
        let stride = params.buffer_stride();
        let mut formatter = Formatter::new(region, &layout);
        let mut buffers = formatter.bytes(placements.buffers);
        let slots = formatter.array(placements.slots, |_| {
            let (connection_buffers, rest) = std::mem::take(&mut buffers).split_at_mut(stride);
            buffers = rest;
            // The response buffer starts at the next cache line after the request buffer.
            let (request, response) =
                connection_buffers.split_at_mut(round_up(request_bytes, BUFFER_ALIGNMENT));
            ConnectionSlot {
                request: &mut request[..request_bytes],
                response: &mut response[..response_bytes],
                connection: Connection::new(),
                queued: false,
            }
        });
        let ready_slots = formatter.array(placements.ready_slots, |_| 0);
        Ok(Self {
            params: *params,
            slots,
            ready_slots,
            ready_head: 0,
            ready_count: 0,
        })
    }

    pub const fn params(&self) -> &ClientParams {
        &self.params
    }

    pub(crate) fn slots(&self) -> &[ConnectionSlot<'a>] {
        &self.slots
    }

    pub(crate) fn slots_mut(&mut self) -> &mut [ConnectionSlot<'a>] {
        &mut self.slots
    }

    /// Queues the slot at `connection_index` to be driven on the next poll, unless it is
    /// queued already.
    pub(crate) fn push_ready(&mut self, connection_index: usize) {
        let slot = &mut self.slots[connection_index];
        if slot.queued {
            return;
        }
        slot.queued = true;
        let capacity = self.ready_slots.len();
        // At most one entry per slot, so the ring never holds more than `capacity`.
        debug_assert!(self.ready_count < capacity);
        let tail = (self.ready_head + self.ready_count) % capacity;
        self.ready_slots[tail] = connection_index as u32;
        self.ready_count += 1;
    }

    /// Takes the oldest queued slot index and clears its queued flag; `None` when empty.
    pub(crate) fn pop_ready(&mut self) -> Option<usize> {
        if self.ready_count == 0 {
            return None;
        }
        let connection_index = self.ready_slots[self.ready_head] as usize;
        self.ready_head = (self.ready_head + 1) % self.ready_slots.len();
        self.ready_count -= 1;
        self.slots[connection_index].queued = false;
        Some(connection_index)
    }

    pub(crate) const fn ready_count(&self) -> usize {
        self.ready_count
    }
}

// Pins `ConnectionSlot`'s size in the footprint docs ("a few hundred bytes per connection").
const _: () = assert!(size_of::<ConnectionSlot<'static>>() <= 512);

#[cfg(test)]
mod tests {
    use {super::*, crate::layout::tests::aligned_region};

    const SMALL: ClientParams = ClientParams {
        max_connections: 3,
        request_bytes: 1000,
        response_bytes: 300,
    };

    fn formatted(params: &ClientParams) -> ClientMemory<'static> {
        ClientMemory::format(aligned_region(params.footprint().unwrap()), params).unwrap()
    }

    #[test]
    fn default_params_validate() {
        assert_eq!(ClientParams::default().validate(), Ok(()));
    }

    #[test]
    fn each_limit_is_inclusive_and_one_past_is_refused() {
        let cases = [
            (
                ClientParams {
                    max_connections: 0,
                    ..SMALL
                },
                ClientParamsError::NoConnections,
            ),
            (
                ClientParams {
                    max_connections: MAX_CLIENT_CONNECTIONS + 1,
                    ..SMALL
                },
                ClientParamsError::TooManyConnections,
            ),
            (
                ClientParams {
                    request_bytes: MIN_REQUEST_BYTES - 1,
                    ..SMALL
                },
                ClientParamsError::RequestBufferTooSmall,
            ),
            (
                ClientParams {
                    request_bytes: MAX_BUFFER_BYTES + 1,
                    ..SMALL
                },
                ClientParamsError::RequestBufferTooLarge,
            ),
            (
                ClientParams {
                    response_bytes: MIN_RESPONSE_BYTES - 1,
                    ..SMALL
                },
                ClientParamsError::ResponseBufferTooSmall,
            ),
            (
                ClientParams {
                    response_bytes: MAX_BUFFER_BYTES + 1,
                    ..SMALL
                },
                ClientParamsError::ResponseBufferTooLarge,
            ),
        ];
        for (params, error) in cases {
            assert_eq!(params.validate(), Err(error), "{params:?}");
            assert_eq!(params.footprint(), Err(error), "{params:?}");
        }
        let at_limits = ClientParams {
            max_connections: 1,
            request_bytes: MIN_REQUEST_BYTES,
            response_bytes: MIN_RESPONSE_BYTES,
        };
        assert_eq!(at_limits.validate(), Ok(()));
        let upper = ClientParams {
            max_connections: MAX_CLIENT_CONNECTIONS,
            request_bytes: MAX_BUFFER_BYTES,
            response_bytes: MAX_BUFFER_BYTES,
        };
        assert_eq!(upper.validate(), Ok(()));
    }

    #[test]
    fn buffers_have_the_requested_sizes_are_aligned_and_do_not_overlap() {
        let memory = formatted(&SMALL);
        let mut ranges = Vec::new();
        for slot in memory.slots() {
            assert_eq!(slot.request.len(), SMALL.request_bytes);
            assert_eq!(slot.response.len(), SMALL.response_bytes);
            for buffer in [&*slot.request, &*slot.response] {
                let start = buffer.as_ptr().addr();
                assert_eq!(start % BUFFER_ALIGNMENT, 0);
                ranges.push(start..start + buffer.len());
            }
        }
        ranges.sort_by_key(|range| range.start);
        for pair in ranges.windows(2) {
            assert!(pair[0].end <= pair[1].start, "{pair:?}");
        }
    }

    #[test]
    fn format_refuses_a_misaligned_or_short_region() {
        let footprint = SMALL.footprint().unwrap();
        let region = aligned_region(footprint + ClientParams::ALIGNMENT);
        assert!(matches!(
            ClientMemory::format(&mut region[1..], &SMALL),
            Err(ClientFormatError::Misaligned(_))
        ));
        assert_eq!(
            ClientMemory::format(&mut region[..footprint - 1], &SMALL).err(),
            Some(ClientFormatError::TooSmall(RegionTooSmall {
                needed: footprint,
                available: footprint - 1,
            }))
        );
        assert!(ClientMemory::format(&mut region[..footprint], &SMALL).is_ok());
    }

    #[test]
    fn ready_ring_keeps_order_and_queues_a_slot_once() {
        let mut memory = formatted(&SMALL);
        memory.push_ready(2);
        memory.push_ready(0);
        memory.push_ready(2);
        assert_eq!(memory.ready_count(), 2);
        assert_eq!(memory.pop_ready(), Some(2));
        memory.push_ready(1);
        memory.push_ready(2);
        assert_eq!(memory.pop_ready(), Some(0));
        assert_eq!(memory.pop_ready(), Some(1));
        assert_eq!(memory.pop_ready(), Some(2));
        assert_eq!(memory.pop_ready(), None);
    }

    #[test]
    fn ready_ring_wraps_around_when_full() {
        let mut memory = formatted(&SMALL);
        for round in 0..3 {
            for connection_index in 0..SMALL.max_connections {
                memory.push_ready((connection_index + round) % SMALL.max_connections);
            }
            for connection_index in 0..SMALL.max_connections {
                assert_eq!(
                    memory.pop_ready(),
                    Some((connection_index + round) % SMALL.max_connections)
                );
            }
        }
    }
}
