//! The server's memory: how much it needs, and how a caller-provided region is formatted
//! into connection slots and their buffers.
//!
//! This module never allocates. The caller allocates a region of at least
//! [`ServerParams::footprint`] bytes, aligned to [`ServerParams::ALIGNMENT`], from wherever it
//! keeps memory, and [`ServerMemory::format`] formats the server's state inside it.

use {
    crate::{
        connection::Buffers,
        driver::ConnectionSlot,
        error::{FormatError, ParamsError, RegionTooSmall},
        layout::{ArrayPlacement, Formatter, Layout, MAX_ALIGNMENT, Placement, Table},
        response::MIN_SEND_BYTES,
    },
    std::mem::size_of,
};

/// Most connections the params may ask for. Slot indices are stored as `u32` and used as poll
/// tokens below the two the server keeps for itself.
pub const MAX_CONNECTIONS: usize = 1 << 20;
/// Smallest `connection_scratch_bytes`: the send half must hold every response the server
/// writes on its own (refusals, `100 Continue`, the "response too large" fallback).
pub const MIN_CONNECTION_SCRATCH_BYTES: usize = 2 * MIN_SEND_BYTES;
/// Largest `connection_scratch_bytes`.
pub const MAX_CONNECTION_SCRATCH_BYTES: usize = 1 << 30;

/// Where each connection's buffers start: cache-line aligned, so neighbours never share a
/// line.
const BUFFER_ALIGNMENT: usize = 64;

/// The arguments that decide how much memory a server needs. Compute the size with
/// [`ServerParams::footprint`] before allocating, then hand the region to
/// [`ServerMemory::format`].
///
/// # Examples
///
/// ```ignore
/// let params = ServerParams::default();
/// let footprint = params.footprint()?;
/// let region: &mut [u8] = allocate_region(footprint, ServerParams::ALIGNMENT);
/// let memory = ServerMemory::format(region, &params)?;
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ServerParams {
    /// Most connections served at once. A client that connects while every slot is taken is
    /// closed without a response.
    pub max_connections: usize,
    /// Bytes of buffer each connection owns. The first half receives requests
    /// ([`ServerParams::receive_bytes`]); the second half holds the response being sent
    /// ([`ServerParams::send_bytes`]), which bounds the largest response.
    pub connection_scratch_bytes: usize,
}

impl Default for ServerParams {
    /// 1024 connections with 32 KiB each: 16 KiB to receive, 16 KiB to send.
    fn default() -> Self {
        Self {
            max_connections: 1024,
            connection_scratch_bytes: 32 * 1024,
        }
    }
}

impl ServerParams {
    /// The alignment the region given to [`ServerMemory::format`] must start at.
    pub const ALIGNMENT: usize = MAX_ALIGNMENT;

    /// Checks that memory can be formatted for these params.
    ///
    /// # Returns
    ///
    /// `Ok(())` when the params are usable.
    ///
    /// # Errors
    ///
    /// The first of [`ParamsError::NoConnections`], [`ParamsError::TooManyConnections`],
    /// [`ParamsError::ScratchTooSmall`], [`ParamsError::ScratchTooLarge`] that applies.
    pub const fn validate(&self) -> Result<(), ParamsError> {
        if self.max_connections == 0 {
            return Err(ParamsError::NoConnections);
        }
        if self.max_connections > MAX_CONNECTIONS {
            return Err(ParamsError::TooManyConnections);
        }
        if self.connection_scratch_bytes < MIN_CONNECTION_SCRATCH_BYTES {
            return Err(ParamsError::ScratchTooSmall);
        }
        if self.connection_scratch_bytes > MAX_CONNECTION_SCRATCH_BYTES {
            return Err(ParamsError::ScratchTooLarge);
        }
        Ok(())
    }

    /// The exact number of bytes [`ServerMemory::format`] needs for this params.
    ///
    /// Allocate a region of this many bytes, starting at a multiple of
    /// [`ServerParams::ALIGNMENT`]. About
    /// `max_connections * connection_scratch_bytes`, plus a few hundred bytes per connection
    /// for its state; 1024 connections of 32 KiB take a little over 32 MiB.
    ///
    /// # Returns
    ///
    /// The size in bytes.
    ///
    /// # Errors
    ///
    /// The [`ParamsError`] from [`ServerParams::validate`].
    pub const fn footprint(&self) -> Result<usize, ParamsError> {
        if let Err(error) = self.validate() {
            return Err(error);
        }
        Ok(self.place().0.footprint())
    }

    /// Bytes each connection has for receiving: half of `connection_scratch_bytes`, rounded
    /// down. A request's head and body must fit together.
    pub const fn receive_bytes(&self) -> usize {
        self.connection_scratch_bytes / 2
    }

    /// Bytes each connection has for the response being sent: the rest of
    /// `connection_scratch_bytes`. A response that does not fit is replaced by a `500`.
    pub const fn send_bytes(&self) -> usize {
        self.connection_scratch_bytes - self.receive_bytes()
    }

    /// Bytes between the starts of two consecutive connections' buffers.
    const fn buffer_stride(&self) -> usize {
        round_up(self.receive_bytes(), BUFFER_ALIGNMENT)
            + round_up(self.send_bytes(), BUFFER_ALIGNMENT)
    }

    /// Places every object of the server's memory. [`ServerParams::footprint`] reads the
    /// layout's footprint and [`ServerMemory::format`] formats at these placements, so the
    /// size computed is the size formatted.
    ///
    /// # Returns
    ///
    /// The [`Layout`] of valid params and each object's placement in it.
    const fn place<'a>(&self) -> (Layout, ServerPlacements<'a>) {
        let connections = self.max_connections;
        let mut layout = Layout::new();
        let placements = ServerPlacements {
            buffers: layout.place(BUFFER_ALIGNMENT, connections * self.buffer_stride()),
            slots: layout.place_array(connections),
            free_slots: layout.place_array(connections),
            ready_slots: layout.place_array(connections),
        };
        (layout, placements)
    }
}

/// Where each object of a [`ServerMemory`] sits in its region, as [`ServerParams::place`]
/// laid them out.
struct ServerPlacements<'a> {
    /// Every connection's buffers, [`ServerParams::buffer_stride`] bytes each, in slot order.
    buffers: Placement,
    /// One [`ConnectionSlot`] per connection.
    slots: ArrayPlacement<ConnectionSlot<'a>>,
    /// The stack of free slot indices.
    free_slots: ArrayPlacement<u32>,
    /// The ring of slot indices waiting for another turn.
    ready_slots: ArrayPlacement<u32>,
}

/// Rounds `value` up to a multiple of `alignment`, a power of two.
///
/// # Arguments
///
/// * `value` - The size to round; small enough not to overflow (validated layouts are).
/// * `alignment` - A power of two.
///
/// # Returns
///
/// The smallest multiple of `alignment` that is at least `value`.
const fn round_up(value: usize, alignment: usize) -> usize {
    (value + alignment - 1) & !(alignment - 1)
}

/// The server's state, laid out in memory the caller owns: one slot per connection with its
/// receive and send buffers, the list of free slots, and the queue of connections waiting
/// for another turn.
///
/// Built only by [`ServerMemory::format`], then handed to
/// [`Server::new`](crate::Server::new). The server allocates nothing more for its
/// connections.
///
/// # Examples
///
/// ```ignore
/// let memory = ServerMemory::format(region, &params)?;
/// let server = Server::new(listener, Config::default(), memory, handler)?;
/// ```
pub struct ServerMemory<'a> {
    params: ServerParams,
    slots: Table<'a, ConnectionSlot<'a>>,
    /// A stack: `free_slots[..free_count]` are the indices of unused slots.
    free_slots: Table<'a, u32>,
    free_count: usize,
    /// A ring of slot indices that used up their budget and wait for another turn. A slot is
    /// in it at most once (its `queued` flag), so `max_connections` entries always suffice.
    ready_slots: Table<'a, u32>,
    ready_head: usize,
    ready_count: usize,
}

impl<'a> ServerMemory<'a> {
    /// Formats `region` for `params`.
    ///
    /// Overwrites the start of `region`; its previous contents do not matter, so it need not
    /// be zeroed. Bytes past the footprint are left alone.
    ///
    /// # Arguments
    ///
    /// * `region` - At least [`ServerParams::footprint`] bytes, starting at a multiple of
    ///   [`ServerParams::ALIGNMENT`]. Borrowed for as long as the server lives.
    /// * `params` - The same params the footprint was computed from.
    ///
    /// # Returns
    ///
    /// The formatted memory, every slot free.
    ///
    /// # Errors
    ///
    /// [`FormatError::Params`] for invalid params, [`FormatError::Misaligned`] when
    /// `region` starts at the wrong address, [`FormatError::TooSmall`] when it is shorter
    /// than the footprint. Nothing is written in any of these cases.
    pub fn format(region: &'a mut [u8], params: &ServerParams) -> Result<Self, FormatError> {
        params.validate()?;
        let (layout, placements) = params.place();
        let needed = layout.footprint();
        let address = region.as_ptr().addr();
        if !address.is_multiple_of(ServerParams::ALIGNMENT) {
            return Err(FormatError::Misaligned(address));
        }
        if region.len() < needed {
            return Err(RegionTooSmall {
                needed,
                available: region.len(),
            }
            .into());
        }
        let connections = params.max_connections;
        let receive_bytes = params.receive_bytes();
        let send_bytes = params.send_bytes();
        let stride = params.buffer_stride();
        let mut formatter = Formatter::new(region, &layout);
        let mut buffers = formatter.bytes(placements.buffers);
        let slots = formatter.array(placements.slots, |_| {
            let (connection_buffers, rest) = std::mem::take(&mut buffers).split_at_mut(stride);
            buffers = rest;
            // The send half starts at the next cache line after the receive half.
            let (receive, send) =
                connection_buffers.split_at_mut(round_up(receive_bytes, BUFFER_ALIGNMENT));
            ConnectionSlot::new(Buffers {
                receive: &mut receive[..receive_bytes],
                send: &mut send[..send_bytes],
            })
        });
        // Highest index at the bottom, so slot 0 is handed out first.
        let free_slots = formatter.array(placements.free_slots, |position| {
            (connections - 1 - position) as u32
        });
        let ready_slots = formatter.array(placements.ready_slots, |_| 0);
        Ok(Self {
            params: *params,
            slots,
            free_slots,
            free_count: connections,
            ready_slots,
            ready_head: 0,
            ready_count: 0,
        })
    }

    /// The params this memory was formatted for.
    pub const fn params(&self) -> &ServerParams {
        &self.params
    }

    /// Takes a free slot.
    ///
    /// # Returns
    ///
    /// The slot's index, or `None` when every slot is in use.
    pub(crate) fn acquire(&mut self) -> Option<usize> {
        self.free_count = self.free_count.checked_sub(1)?;
        Some(self.free_slots[self.free_count] as usize)
    }

    /// Returns a slot taken with [`ServerMemory::acquire`]. Its connection must already be
    /// gone.
    ///
    /// # Arguments
    ///
    /// * `slot_index` - The slot to free.
    pub(crate) fn release(&mut self, slot_index: usize) {
        debug_assert!(self.slots[slot_index].session.is_none());
        debug_assert!(
            self.free_count < self.free_slots.len(),
            "slot released twice"
        );
        self.free_slots[self.free_count] = slot_index as u32;
        self.free_count += 1;
    }

    /// Number of slots, used or not.
    pub(crate) fn slot_count(&self) -> usize {
        self.slots.len()
    }

    /// The slot at `slot_index`.
    ///
    /// # Arguments
    ///
    /// * `slot_index` - Any value; a poll token from a stale or foreign source is tolerated.
    ///
    /// # Returns
    ///
    /// The slot, or `None` past the last one.
    pub(crate) fn slot_mut(&mut self, slot_index: usize) -> Option<&mut ConnectionSlot<'a>> {
        self.slots.get_mut(slot_index)
    }

    /// Queues a slot for another turn, unless it is queued already.
    ///
    /// # Arguments
    ///
    /// * `slot_index` - A valid slot index.
    pub(crate) fn push_ready(&mut self, slot_index: usize) {
        let slot = &mut self.slots[slot_index];
        if slot.queued {
            return;
        }
        slot.queued = true;
        let capacity = self.ready_slots.len();
        // At most one entry per slot, so the ring never holds more than `capacity`.
        debug_assert!(self.ready_count < capacity);
        let tail = (self.ready_head + self.ready_count) % capacity;
        self.ready_slots[tail] = slot_index as u32;
        self.ready_count += 1;
    }

    /// Takes the oldest queued slot and clears its queued flag.
    ///
    /// # Returns
    ///
    /// The slot index, or `None` when the queue is empty. The slot may have been closed, or
    /// even reused, since it was queued: check before driving it.
    pub(crate) fn pop_ready(&mut self) -> Option<usize> {
        if self.ready_count == 0 {
            return None;
        }
        let slot_index = self.ready_slots[self.ready_head] as usize;
        self.ready_head = (self.ready_head + 1) % self.ready_slots.len();
        self.ready_count -= 1;
        self.slots[slot_index].queued = false;
        Some(slot_index)
    }

    /// Slots waiting for another turn.
    pub(crate) const fn ready_count(&self) -> usize {
        self.ready_count
    }
}

// Pins `ConnectionSlot`'s size in the footprint docs ("a few hundred bytes per connection").
const _: () = assert!(size_of::<ConnectionSlot<'static>>() <= 512);

#[cfg(test)]
pub(crate) mod tests {
    use {super::*, crate::layout::tests::aligned_region};

    /// Formats fresh memory for `params`, leaked for the test.
    pub(crate) fn formatted(params: &ServerParams) -> ServerMemory<'static> {
        let region = aligned_region(params.footprint().unwrap());
        ServerMemory::format(region, params).unwrap()
    }

    const SMALL: ServerParams = ServerParams {
        max_connections: 4,
        connection_scratch_bytes: MIN_CONNECTION_SCRATCH_BYTES + 3,
    };

    #[test]
    fn default_is_1024_connections_of_32_kib() {
        let params = ServerParams::default();
        assert_eq!(params.max_connections, 1024);
        assert_eq!(params.connection_scratch_bytes, 32 * 1024);
        assert_eq!(params.receive_bytes(), 16 * 1024);
        assert_eq!(params.send_bytes(), 16 * 1024);
        assert_eq!(params.validate(), Ok(()));
        let footprint = params.footprint().unwrap();
        assert!(footprint >= 32 * 1024 * 1024);
        assert!(footprint <= 33 * 1024 * 1024);
    }

    #[test]
    fn odd_scratch_gives_the_extra_byte_to_send() {
        let params = ServerParams {
            max_connections: 1,
            connection_scratch_bytes: 1025,
        };
        assert_eq!((params.receive_bytes(), params.send_bytes()), (512, 513));
    }

    #[test]
    fn layout_limits_are_inclusive() {
        let at = |max_connections, connection_scratch_bytes| ServerParams {
            max_connections,
            connection_scratch_bytes,
        };
        assert_eq!(at(1, MIN_CONNECTION_SCRATCH_BYTES).validate(), Ok(()));
        assert_eq!(
            at(MAX_CONNECTIONS, MAX_CONNECTION_SCRATCH_BYTES).validate(),
            Ok(())
        );
        assert_eq!(at(0, 32768).validate(), Err(ParamsError::NoConnections));
        assert_eq!(
            at(MAX_CONNECTIONS + 1, 32768).validate(),
            Err(ParamsError::TooManyConnections)
        );
        assert_eq!(
            at(1, MIN_CONNECTION_SCRATCH_BYTES - 1).validate(),
            Err(ParamsError::ScratchTooSmall)
        );
        assert_eq!(
            at(1, MAX_CONNECTION_SCRATCH_BYTES + 1).validate(),
            Err(ParamsError::ScratchTooLarge)
        );
        assert_eq!(at(0, 32768).footprint(), Err(ParamsError::NoConnections));
    }

    #[test]
    fn largest_layout_footprint_does_not_overflow() {
        let params = ServerParams {
            max_connections: MAX_CONNECTIONS,
            connection_scratch_bytes: MAX_CONNECTION_SCRATCH_BYTES,
        };
        assert!(params.footprint().unwrap() >= MAX_CONNECTIONS * MAX_CONNECTION_SCRATCH_BYTES);
    }

    #[test]
    fn region_of_exactly_the_footprint_formats_and_one_byte_less_is_refused() {
        let needed = SMALL.footprint().unwrap();
        let region = aligned_region(needed);
        assert!(ServerMemory::format(region, &SMALL).is_ok());
        let short = aligned_region(needed - 1);
        assert_eq!(
            ServerMemory::format(short, &SMALL).err(),
            Some(FormatError::TooSmall(RegionTooSmall {
                needed,
                available: needed - 1,
            }))
        );
    }

    #[test]
    fn larger_region_is_accepted() {
        let region = aligned_region(SMALL.footprint().unwrap() + 1000);
        assert!(ServerMemory::format(region, &SMALL).is_ok());
    }

    #[test]
    fn misaligned_region_is_refused() {
        let region = aligned_region(SMALL.footprint().unwrap() + 1);
        let address = region[1..].as_ptr().addr();
        assert_eq!(
            ServerMemory::format(&mut region[1..], &SMALL).err(),
            Some(FormatError::Misaligned(address))
        );
    }

    #[test]
    fn invalid_layout_is_refused_before_touching_the_region() {
        let region = aligned_region(64);
        let params = ServerParams {
            max_connections: 0,
            ..SMALL
        };
        assert_eq!(
            ServerMemory::format(region, &params).err(),
            Some(FormatError::Params(ParamsError::NoConnections))
        );
    }

    #[test]
    fn every_slot_has_disjoint_aligned_buffers_of_the_layout_sizes() {
        let mut memory = formatted(&SMALL);
        let mut ranges = Vec::new();
        for slot_index in 0..SMALL.max_connections {
            let slot = memory.slot_mut(slot_index).unwrap();
            assert_eq!(slot.buffers.receive.len(), SMALL.receive_bytes());
            assert_eq!(slot.buffers.send.len(), SMALL.send_bytes());
            for buffer in [&*slot.buffers.receive, &*slot.buffers.send] {
                let start = buffer.as_ptr().addr();
                assert!(start.is_multiple_of(BUFFER_ALIGNMENT));
                ranges.push(start..start + buffer.len());
            }
        }
        ranges.sort_by_key(|range| range.start);
        for pair in ranges.windows(2) {
            assert!(pair[0].end <= pair[1].start, "{pair:?} overlap");
        }
    }

    #[test]
    fn slots_are_handed_out_lowest_first_until_exhausted_then_reused() {
        let mut memory = formatted(&SMALL);
        let taken: Vec<_> = (0..4).map(|_| memory.acquire().unwrap()).collect();
        assert_eq!(taken, vec![0, 1, 2, 3]);
        assert_eq!(memory.acquire(), None);
        memory.release(2);
        assert_eq!(memory.acquire(), Some(2));
        assert_eq!(memory.acquire(), None);
        assert_eq!(memory.slot_count(), 4);
    }

    #[test]
    fn ready_queue_is_fifo_and_holds_each_slot_once() {
        let mut memory = formatted(&SMALL);
        memory.push_ready(2);
        memory.push_ready(0);
        memory.push_ready(2);
        assert_eq!(memory.ready_count(), 2);
        assert_eq!(memory.pop_ready(), Some(2));
        // Popped, so it may be queued again.
        memory.push_ready(2);
        assert_eq!(memory.pop_ready(), Some(0));
        assert_eq!(memory.pop_ready(), Some(2));
        assert_eq!(memory.pop_ready(), None);
    }

    #[test]
    fn ready_queue_wraps_around_at_capacity() {
        let mut memory = formatted(&SMALL);
        for round in 0..3 {
            for slot_index in 0..4 {
                memory.push_ready((slot_index + round) % 4);
            }
            assert_eq!(memory.ready_count(), 4);
            let order: Vec<_> = std::iter::from_fn(|| memory.pop_ready()).collect();
            assert_eq!(
                order,
                (0..4)
                    .map(|slot_index| (slot_index + round) % 4)
                    .collect::<Vec<_>>()
            );
        }
    }

    #[test]
    fn slot_lookup_past_the_end_is_none() {
        let mut memory = formatted(&SMALL);
        assert!(memory.slot_mut(4).is_none());
        assert!(memory.slot_mut(usize::MAX).is_none());
    }
}
