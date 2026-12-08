//! The server's memory: how much it needs, and how a caller-provided region is formatted
//! into connection slots and their buffers.
//!
//! This module never allocates. The caller reserves
//! [`ServerLayout::footprint`] bytes, aligned to [`ServerLayout::ALIGN`], from wherever it
//! keeps memory, and [`ServerMemory::format`] lays the server's state out inside them.

use {
    crate::{
        carve::{Carver, Footprint, Placed, REGION_ALIGN},
        connection::Buffers,
        driver::ConnectionSlot,
        error::{FormatError, LayoutError, RegionTooSmall},
        response::MIN_SEND_BYTES,
    },
    std::mem::size_of,
};

/// Most connections a layout may ask for. Slot indices are stored as `u32` and used as poll
/// tokens below the two the server keeps for itself.
pub const MAX_CONNECTIONS: usize = 1 << 20;
/// Smallest `connection_scratch_bytes`: the send half must hold every response the server
/// writes on its own (refusals, `100 Continue`, the "response too large" fallback).
pub const MIN_CONNECTION_SCRATCH_BYTES: usize = 2 * MIN_SEND_BYTES;
/// Largest `connection_scratch_bytes`.
pub const MAX_CONNECTION_SCRATCH_BYTES: usize = 1 << 30;

/// Where each connection's buffers start: cache-line aligned, so neighbours never share a
/// line.
const BUFFER_ALIGN: usize = 64;

/// The arguments that decide how much memory a server needs. Compute the size with
/// [`ServerLayout::footprint`] before allocating, then hand the region to
/// [`ServerMemory::format`].
///
/// # Examples
///
/// ```ignore
/// let layout = ServerLayout::default();
/// let footprint = layout.footprint()?;
/// let region: &mut [u8] = reserve(footprint, ServerLayout::ALIGN);
/// let memory = ServerMemory::format(region, &layout)?;
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ServerLayout {
    /// Most connections served at once. A client that connects while every slot is taken is
    /// closed without a response.
    pub max_connections: usize,
    /// Bytes of buffer each connection owns. The first half receives requests
    /// ([`ServerLayout::receive_bytes`]); the second half holds the response being sent
    /// ([`ServerLayout::send_bytes`]), which bounds the largest response.
    pub connection_scratch_bytes: usize,
}

impl Default for ServerLayout {
    /// 1024 connections with 32 KiB each: 16 KiB to receive, 16 KiB to send.
    fn default() -> Self {
        Self {
            max_connections: 1024,
            connection_scratch_bytes: 32 * 1024,
        }
    }
}

impl ServerLayout {
    /// The alignment the region given to [`ServerMemory::format`] must start at.
    pub const ALIGN: usize = REGION_ALIGN;

    /// Checks that the layout can be formatted.
    ///
    /// # Returns
    ///
    /// `Ok(())` when the layout is usable.
    ///
    /// # Errors
    ///
    /// The first of [`LayoutError::NoConnections`], [`LayoutError::TooManyConnections`],
    /// [`LayoutError::ScratchTooSmall`], [`LayoutError::ScratchTooLarge`] that applies.
    pub const fn validate(&self) -> Result<(), LayoutError> {
        if self.max_connections == 0 {
            return Err(LayoutError::NoConnections);
        }
        if self.max_connections > MAX_CONNECTIONS {
            return Err(LayoutError::TooManyConnections);
        }
        if self.connection_scratch_bytes < MIN_CONNECTION_SCRATCH_BYTES {
            return Err(LayoutError::ScratchTooSmall);
        }
        if self.connection_scratch_bytes > MAX_CONNECTION_SCRATCH_BYTES {
            return Err(LayoutError::ScratchTooLarge);
        }
        Ok(())
    }

    /// The exact number of bytes [`ServerMemory::format`] needs for this layout.
    ///
    /// Reserve this many bytes, starting at a multiple of [`ServerLayout::ALIGN`]. About
    /// `max_connections * connection_scratch_bytes`, plus a few hundred bytes per connection
    /// for its state; 1024 connections of 32 KiB take a little over 32 MiB.
    ///
    /// # Returns
    ///
    /// The size in bytes.
    ///
    /// # Errors
    ///
    /// The [`LayoutError`] from [`ServerLayout::validate`].
    pub const fn footprint(&self) -> Result<usize, LayoutError> {
        if let Err(error) = self.validate() {
            return Err(error);
        }
        Ok(self.plan().total())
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
        round_up(self.receive_bytes(), BUFFER_ALIGN) + round_up(self.send_bytes(), BUFFER_ALIGN)
    }

    /// The footprint of the steps [`ServerMemory::format`] takes, in the same order.
    ///
    /// # Returns
    ///
    /// The [`Footprint`] of a valid layout.
    const fn plan(&self) -> Footprint {
        let connections = self.max_connections;
        Footprint::new()
            .bytes(connections * self.buffer_stride(), BUFFER_ALIGN)
            .slice::<ConnectionSlot<'static>>(connections)
            .slice::<u32>(connections)
            .slice::<u32>(connections)
    }
}

/// Rounds `value` up to a multiple of `align`, a power of two.
///
/// # Arguments
///
/// * `value` - The size to round; small enough not to overflow (validated layouts are).
/// * `align` - A power of two.
///
/// # Returns
///
/// The smallest multiple of `align` that is at least `value`.
const fn round_up(value: usize, align: usize) -> usize {
    (value + align - 1) & !(align - 1)
}

/// The server's state, laid out in memory the caller owns: one slot per connection with its
/// receive and send buffers, the list of free slots, and the queue of connections waiting
/// for another turn.
///
/// Built only by [`ServerMemory::format`], then handed to
/// [`Server::new`](crate::Server::new). The server allocates nothing more for its
/// connections; a TLS session still allocates inside `rustls`.
///
/// # Examples
///
/// ```ignore
/// let memory = ServerMemory::format(region, &layout)?;
/// let server = Server::new(listener, Config::default(), memory, handler)?;
/// ```
pub struct ServerMemory<'a> {
    layout: ServerLayout,
    slots: Placed<'a, ConnectionSlot<'a>>,
    /// A stack: `free_slots[..free_count]` are the indices of unused slots.
    free_slots: Placed<'a, u32>,
    free_count: usize,
    /// A ring of slot indices that used up their budget and wait for another turn. A slot is
    /// in it at most once (its `queued` flag), so `max_connections` entries always suffice.
    ready_slots: Placed<'a, u32>,
    ready_head: usize,
    ready_count: usize,
}

impl<'a> ServerMemory<'a> {
    /// Formats `region` for `layout`.
    ///
    /// Overwrites the start of `region`; its previous contents do not matter, so it need not
    /// be zeroed. Bytes past the footprint are left alone.
    ///
    /// # Arguments
    ///
    /// * `region` - At least [`ServerLayout::footprint`] bytes, starting at a multiple of
    ///   [`ServerLayout::ALIGN`]. Borrowed for as long as the server lives.
    /// * `layout` - The same layout the footprint was computed from.
    ///
    /// # Returns
    ///
    /// The formatted memory, every slot free.
    ///
    /// # Errors
    ///
    /// [`FormatError::Layout`] for an invalid layout, [`FormatError::Misaligned`] when
    /// `region` starts at the wrong address, [`FormatError::TooSmall`] when it is shorter
    /// than the footprint. Nothing is written in any of these cases.
    pub fn format(region: &'a mut [u8], layout: &ServerLayout) -> Result<Self, FormatError> {
        let needed = layout.footprint()?;
        let address = region.as_ptr().addr();
        if !address.is_multiple_of(ServerLayout::ALIGN) {
            return Err(FormatError::Misaligned(address));
        }
        if region.len() < needed {
            return Err(RegionTooSmall {
                needed,
                available: region.len(),
            }
            .into());
        }
        let connections = layout.max_connections;
        let receive_bytes = layout.receive_bytes();
        let send_bytes = layout.send_bytes();
        let stride = layout.buffer_stride();
        // Same steps, same order as `ServerLayout::plan`.
        let mut carver = Carver::new(&mut region[..needed]);
        let mut buffers = carver.bytes(connections * stride, BUFFER_ALIGN);
        let slots = carver.slice(connections, |_| {
            let (connection_buffers, rest) = std::mem::take(&mut buffers).split_at_mut(stride);
            buffers = rest;
            // The send half starts at the next cache line after the receive half.
            let (receive, send) =
                connection_buffers.split_at_mut(round_up(receive_bytes, BUFFER_ALIGN));
            ConnectionSlot::new(Buffers {
                receive: &mut receive[..receive_bytes],
                send: &mut send[..send_bytes],
            })
        });
        // Highest index at the bottom, so slot 0 is handed out first.
        let free_slots = carver.slice(connections, |position| (connections - 1 - position) as u32);
        let ready_slots = carver.slice(connections, |_| 0u32);
        debug_assert_eq!(carver.remaining_len(), 0, "footprint and format disagree");
        Ok(Self {
            layout: *layout,
            slots,
            free_slots,
            free_count: connections,
            ready_slots,
            ready_head: 0,
            ready_count: 0,
        })
    }

    /// The layout this memory was formatted for.
    pub const fn layout(&self) -> &ServerLayout {
        &self.layout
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
    use {super::*, crate::carve::tests::aligned_region};

    /// Formats fresh memory for `layout`, leaked for the test.
    pub(crate) fn formatted(layout: &ServerLayout) -> ServerMemory<'static> {
        let region = aligned_region(layout.footprint().unwrap());
        ServerMemory::format(region, layout).unwrap()
    }

    const SMALL: ServerLayout = ServerLayout {
        max_connections: 4,
        connection_scratch_bytes: MIN_CONNECTION_SCRATCH_BYTES + 3,
    };

    #[test]
    fn default_is_1024_connections_of_32_kib() {
        let layout = ServerLayout::default();
        assert_eq!(layout.max_connections, 1024);
        assert_eq!(layout.connection_scratch_bytes, 32 * 1024);
        assert_eq!(layout.receive_bytes(), 16 * 1024);
        assert_eq!(layout.send_bytes(), 16 * 1024);
        assert_eq!(layout.validate(), Ok(()));
        let footprint = layout.footprint().unwrap();
        assert!(footprint >= 32 * 1024 * 1024);
        assert!(footprint <= 33 * 1024 * 1024);
    }

    #[test]
    fn odd_scratch_gives_the_extra_byte_to_send() {
        let layout = ServerLayout {
            max_connections: 1,
            connection_scratch_bytes: 1025,
        };
        assert_eq!((layout.receive_bytes(), layout.send_bytes()), (512, 513));
    }

    #[test]
    fn layout_limits_are_inclusive() {
        let at = |max_connections, connection_scratch_bytes| ServerLayout {
            max_connections,
            connection_scratch_bytes,
        };
        assert_eq!(at(1, MIN_CONNECTION_SCRATCH_BYTES).validate(), Ok(()));
        assert_eq!(
            at(MAX_CONNECTIONS, MAX_CONNECTION_SCRATCH_BYTES).validate(),
            Ok(())
        );
        assert_eq!(at(0, 32768).validate(), Err(LayoutError::NoConnections));
        assert_eq!(
            at(MAX_CONNECTIONS + 1, 32768).validate(),
            Err(LayoutError::TooManyConnections)
        );
        assert_eq!(
            at(1, MIN_CONNECTION_SCRATCH_BYTES - 1).validate(),
            Err(LayoutError::ScratchTooSmall)
        );
        assert_eq!(
            at(1, MAX_CONNECTION_SCRATCH_BYTES + 1).validate(),
            Err(LayoutError::ScratchTooLarge)
        );
        assert_eq!(at(0, 32768).footprint(), Err(LayoutError::NoConnections));
    }

    #[test]
    fn largest_layout_footprint_does_not_overflow() {
        let layout = ServerLayout {
            max_connections: MAX_CONNECTIONS,
            connection_scratch_bytes: MAX_CONNECTION_SCRATCH_BYTES,
        };
        assert!(layout.footprint().unwrap() >= MAX_CONNECTIONS * MAX_CONNECTION_SCRATCH_BYTES);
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
        let layout = ServerLayout {
            max_connections: 0,
            ..SMALL
        };
        assert_eq!(
            ServerMemory::format(region, &layout).err(),
            Some(FormatError::Layout(LayoutError::NoConnections))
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
                assert!(start.is_multiple_of(BUFFER_ALIGN));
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
