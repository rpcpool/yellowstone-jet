//! A link between two threads that carries data in fixed-size slots, in memory the caller
//! formatted. Ported from ztpu's `link/slot_link.zig` (excelsior's frame link).
//!
//! The data is written once, in place, into a slot of a pool the two threads share; a small
//! descriptor naming the slot crosses on one ring; the slot comes back on another ring when
//! the consumer is done with it.
//!
//! ```text
//!                   claim: pops its free stack, no atomic
//!   Producer ───────────────────────────────────► [ free stack ]  (producer-private)
//!     │   ▲                                              ▲
//!     │   │ claim refills from the return ring           │
//!     │   └──────────── return ring (SPSC, slot) ◄──── release ──┐
//!     │                                                          │
//!     └── publish ──► descriptor ring (SPSC, Descriptor) ──► pop ──► Consumer
//!
//!   shared: slots[slot_count][slot_size]
//! ```
//!
//! * **Bounded and backpressured, without wake-ups.** [`LinkProducer::claim`] returns
//!   `None` when every slot is out: the consumer has not caught up. The caller refuses the
//!   work (an HTTP or JSON-RPC error) instead of waiting. Neither end sleeps.
//! * **Neither ring can be full when pushed to.** Both have `slot_count` entries: a
//!   descriptor on the ring holds a slot that has not been released, and a slot is on the
//!   return ring at most once, between its release and the producer taking it back.
//! * **The consumer may release out of order.**
//! * **Happens-before:** the producer's writes to a slot come before its descriptor's
//!   `Release` publish, which the consumer's `Acquire` pop pairs with; the consumer's reads
//!   come before the return entry's `Release` push, which the producer's `Acquire` pop
//!   pairs with, before it writes the slot again.
//!
//! ```
//! use jet2::{
//!     carve::{Carver, Footprint, REGION_ALIGN},
//!     link::slot_link::{self, SlotLinkLayout},
//! };
//!
//! let layout = SlotLinkLayout { slot_count: 4, slot_size: 64 };
//! let mut footprint = Footprint::default();
//! layout.add_to::<u32>(&mut footprint);
//! let mut slab = vec![0u8; footprint.total() + REGION_ALIGN];
//! let offset = slab.as_ptr().align_offset(REGION_ALIGN);
//! let mut carver = Carver::new(&mut slab[offset..offset + footprint.total()]);
//! let (mut producer, mut consumer) = slot_link::format::<u32>(&mut carver, &layout).unwrap();
//!
//! // Producer thread: refuse the work when `claim` returns `None`.
//! let mut slot = producer.claim().expect("a slot is free");
//! slot.buf_mut()[..5].copy_from_slice(b"hello");
//! slot.publish(5, 42);
//!
//! // Consumer thread.
//! let received = consumer.pop().unwrap();
//! assert_eq!((consumer.payload(&received), received.meta), (&b"hello"[..], 42));
//! consumer.release(received.slot);
//! ```

use {
    crate::{
        carve::{Carver, Footprint},
        link::{
            CACHE_LINE, LinkError,
            ring::{self, RingConsumer, RingLayout, RingProducer},
        },
    },
    std::{marker::PhantomData, ptr::NonNull},
};

/// What crosses the descriptor ring: which slot, how many of its bytes are used, and the
/// link's own metadata.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Received<M> {
    /// The slot holding the bytes; give it back with [`LinkConsumer::release`].
    pub slot: u32,
    /// Bytes of the slot the producer filled, from its start.
    pub len: u32,
    /// The link's own metadata.
    pub meta: M,
}

/// How big a slot link is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SlotLinkLayout {
    /// Number of slots: a power of two, at least 1.
    pub slot_count: u32,
    /// Bytes per slot: a multiple of 64, at least 64.
    pub slot_size: u32,
}

impl SlotLinkLayout {
    /// Checks the sizes.
    ///
    /// # Errors
    ///
    /// [`LinkError::DepthNotPowerOfTwo`] or [`LinkError::BadSlotSize`].
    pub const fn validate(&self) -> Result<(), LinkError> {
        if !self.slot_count.is_power_of_two() {
            return Err(LinkError::DepthNotPowerOfTwo(self.slot_count));
        }
        if self.slot_size == 0 || !self.slot_size.is_multiple_of(64) {
            return Err(LinkError::BadSlotSize(self.slot_size));
        }
        Ok(())
    }

    /// Adds this link's pieces to `footprint`, in the order [`format()`] takes them.
    ///
    /// # Arguments
    ///
    /// * `footprint` - The running total for the region.
    pub fn add_to<M>(&self, footprint: &mut Footprint) {
        let rings = RingLayout {
            depth: self.slot_count,
        };
        rings.add_to::<Received<M>>(footprint);
        rings.add_to::<u32>(footprint);
        footprint
            .add_slice::<u32>(self.slot_count as usize)
            .add_bytes(
                self.slot_count as usize * self.slot_size as usize,
                CACHE_LINE,
            );
    }
}

/// Lays a slot link out in the next pieces of `carver` and returns its two ends.
///
/// # Arguments
///
/// * `carver` - Hands out the link's rings, free stack and slots; sized with
///   [`SlotLinkLayout::add_to`].
/// * `layout` - Slot count and size.
///
/// # Returns
///
/// The producer, with every slot free, and the consumer. Each may move to its own thread.
///
/// # Errors
///
/// [`LinkError::DepthNotPowerOfTwo`], [`LinkError::BadSlotSize`],
/// [`LinkError::EntryTooAligned`], or [`LinkError::Carve`] if the region is too small.
pub fn format<'a, M: Copy + 'a>(
    carver: &mut Carver<'a>,
    layout: &SlotLinkLayout,
) -> Result<(LinkProducer<'a, M>, LinkConsumer<'a, M>), LinkError> {
    layout.validate()?;
    let rings = RingLayout {
        depth: layout.slot_count,
    };
    let (descriptors_out, descriptors_in) = ring::format::<Received<M>>(carver, &rings)?;
    let (returns_out, returns_in) = ring::format::<u32>(carver, &rings)?;
    let free = carver.take_slice::<u32>(layout.slot_count as usize, 0)?;
    for (slot, entry) in free.iter_mut().enumerate() {
        // Popped from the top: slot 0 is claimed first.
        *entry = layout.slot_count - 1 - slot as u32;
    }
    let slots_len = layout.slot_count as usize * layout.slot_size as usize;
    let slots = carver.take_bytes(slots_len, CACHE_LINE)?;
    let slots = NonNull::new(slots.as_mut_ptr()).ok_or(LinkError::NullRegion)?;
    Ok((
        LinkProducer {
            descriptors: descriptors_out,
            returns: returns_in,
            free_top: free.len(),
            free,
            slots,
            slot_size: layout.slot_size as usize,
            region: PhantomData,
        },
        LinkConsumer {
            descriptors: descriptors_in,
            returns: returns_out,
            slots,
            slot_count: layout.slot_count,
            slot_size: layout.slot_size as usize,
            region: PhantomData,
        },
    ))
}

/// The sending end of a slot link. Owned by one thread at a time.
pub struct LinkProducer<'a, M> {
    descriptors: RingProducer<'a, Received<M>>,
    returns: RingConsumer<'a, u32>,
    /// `free[..free_top]` are slots this end may write.
    free: &'a mut [u32],
    free_top: usize,
    slots: NonNull<u8>,
    slot_size: usize,
    region: PhantomData<&'a mut [u8]>,
}

// SAFETY: the producer writes only slots on its free stack, which the consumer does not
// touch until they are published.
unsafe impl<M: Send> Send for LinkProducer<'_, M> {}

impl<'a, M: Copy> LinkProducer<'a, M> {
    /// Takes a free slot to write into, taking released slots back first if none is free.
    ///
    /// # Returns
    ///
    /// The slot, or `None` when every slot is in flight: the consumer has not caught up,
    /// so refuse the work. Dropping the returned [`ClaimedSlot`] without publishing gives
    /// the slot back.
    pub fn claim(&mut self) -> Option<ClaimedSlot<'_, 'a, M>> {
        if self.free_top == 0 {
            while let Some(slot) = self.returns.pop() {
                self.free[self.free_top] = slot;
                self.free_top += 1;
            }
        }
        if self.free_top == 0 {
            return None;
        }
        self.free_top -= 1;
        let slot = self.free[self.free_top];
        Some(ClaimedSlot {
            producer: self,
            slot,
            published: false,
        })
    }

    /// The slot size: the most bytes a [`ClaimedSlot`] holds.
    pub const fn slot_size(&self) -> usize {
        self.slot_size
    }
}

/// A slot claimed by [`LinkProducer::claim`]: write into it, then
/// [`publish`](ClaimedSlot::publish) it. Dropped unpublished, it goes back to the free
/// stack.
pub struct ClaimedSlot<'p, 'a, M: Copy> {
    producer: &'p mut LinkProducer<'a, M>,
    slot: u32,
    published: bool,
}

impl<M: Copy> ClaimedSlot<'_, '_, M> {
    /// The slot's bytes, [`LinkProducer::slot_size`] of them, holding whatever was last
    /// written.
    pub const fn buf_mut(&mut self) -> &mut [u8] {
        let start = self.slot as usize * self.producer.slot_size;
        // SAFETY: `slot` came off the free stack, so this end owns its bytes exclusively
        // until it is published; `start + slot_size` stays inside the slots piece.
        unsafe {
            std::slice::from_raw_parts_mut(
                self.producer.slots.as_ptr().add(start),
                self.producer.slot_size,
            )
        }
    }

    /// Hands the slot to the consumer.
    ///
    /// # Arguments
    ///
    /// * `len` - Bytes of the slot that hold data, from its start.
    /// * `meta` - The link's metadata for this slot.
    ///
    /// # Panics
    ///
    /// Panics if `len` exceeds the slot size.
    pub fn publish(mut self, len: usize, meta: M) {
        assert!(
            len <= self.producer.slot_size,
            "published {len} bytes into a {}-byte slot",
            self.producer.slot_size
        );
        let received = Received {
            slot: self.slot,
            len: len as u32,
            meta,
        };
        // The descriptor ring holds every slot at once, so it cannot be full.
        let pushed = self.producer.descriptors.push(received);
        debug_assert!(pushed.is_ok(), "descriptor ring sized to the slot count");
        self.published = true;
    }
}

impl<M: Copy> Drop for ClaimedSlot<'_, '_, M> {
    fn drop(&mut self) {
        if !self.published {
            let producer = &mut *self.producer;
            producer.free[producer.free_top] = self.slot;
            producer.free_top += 1;
        }
    }
}

/// The receiving end of a slot link. Owned by one thread at a time.
pub struct LinkConsumer<'a, M> {
    descriptors: RingConsumer<'a, Received<M>>,
    returns: RingProducer<'a, u32>,
    slots: NonNull<u8>,
    slot_count: u32,
    slot_size: usize,
    region: PhantomData<&'a mut [u8]>,
}

// SAFETY: the consumer reads only published slots and gives each back exactly once.
unsafe impl<M: Send> Send for LinkConsumer<'_, M> {}

impl<M: Copy> LinkConsumer<'_, M> {
    /// Takes the next published slot, if any.
    ///
    /// # Returns
    ///
    /// Its descriptor, or `None` when nothing is waiting. Read it with
    /// [`LinkConsumer::payload`] or [`LinkConsumer::slot_bytes`], then
    /// [`release`](LinkConsumer::release) it.
    pub fn pop(&mut self) -> Option<Received<M>> {
        self.descriptors.pop()
    }

    /// The bytes the producer filled in a slot.
    ///
    /// # Arguments
    ///
    /// * `received` - A descriptor from [`LinkConsumer::pop`], not yet released.
    ///
    /// # Returns
    ///
    /// `received.len` bytes from the slot's start.
    pub fn payload(&self, received: &Received<M>) -> &[u8] {
        &self.slot_bytes(received.slot)[..received.len as usize]
    }

    /// The whole of a slot, for data the producer placed past `len` (see the link's own
    /// layout).
    ///
    /// # Arguments
    ///
    /// * `slot` - A slot from a descriptor not yet released.
    ///
    /// # Returns
    ///
    /// The slot's [`SlotLinkLayout::slot_size`] bytes.
    ///
    /// # Panics
    ///
    /// Panics if `slot` is out of range.
    pub fn slot_bytes(&self, slot: u32) -> &[u8] {
        assert!(slot < self.slot_count, "slot {slot} out of range");
        let start = slot as usize * self.slot_size;
        // SAFETY: the slot was published and not released, so the producer does not write
        // it; the shared borrow of `self` ends before `release` can run.
        unsafe { std::slice::from_raw_parts(self.slots.as_ptr().add(start), self.slot_size) }
    }

    /// Gives a slot back to the producer. Call it once per popped descriptor, after the
    /// last read of its bytes.
    ///
    /// # Arguments
    ///
    /// * `slot` - The descriptor's slot.
    ///
    /// # Panics
    ///
    /// Panics if `slot` is out of range.
    pub fn release(&mut self, slot: u32) {
        assert!(slot < self.slot_count, "slot {slot} out of range");
        // A slot is on the return ring at most once, so the ring cannot be full.
        let pushed = self.returns.push(slot);
        debug_assert!(pushed.is_ok(), "return ring sized to the slot count");
    }
}

#[cfg(test)]
mod tests {
    use {
        super::*,
        crate::carve::{Footprint, REGION_ALIGN},
        std::thread,
    };

    fn link<M: Copy + 'static>(slot_count: u32, slot_size: u32) -> (LinkProducer<'static, M>, LinkConsumer<'static, M>) {
        let layout = SlotLinkLayout {
            slot_count,
            slot_size,
        };
        let mut footprint = Footprint::default();
        layout.add_to::<M>(&mut footprint);
        let len = footprint.total();
        let slab = vec![0u8; len + REGION_ALIGN].leak();
        let offset = slab.as_ptr().align_offset(REGION_ALIGN);
        let mut carver = Carver::new(&mut slab[offset..offset + len]);
        format(&mut carver, &layout).unwrap()
    }

    fn send(producer: &mut LinkProducer<'_, u64>, bytes: &[u8], meta: u64) -> bool {
        let Some(mut slot) = producer.claim() else {
            return false;
        };
        slot.buf_mut()[..bytes.len()].copy_from_slice(bytes);
        slot.publish(bytes.len(), meta);
        true
    }

    #[test]
    fn bytes_and_meta_reach_the_consumer() {
        let (mut producer, mut consumer) = link::<u64>(4, 64);
        assert!(send(&mut producer, b"abc", 7));
        let received = consumer.pop().unwrap();
        assert_eq!(consumer.payload(&received), b"abc");
        assert_eq!(received.meta, 7);
        assert_eq!(consumer.slot_bytes(received.slot).len(), 64);
        consumer.release(received.slot);
        assert_eq!(consumer.pop(), None);
    }

    #[test]
    fn every_slot_in_flight_refuses_the_next_claim_until_one_is_released() {
        let (mut producer, mut consumer) = link::<u64>(2, 64);
        assert!(send(&mut producer, b"a", 1));
        assert!(send(&mut producer, b"b", 2));
        assert!(!send(&mut producer, b"c", 3), "backpressure: consumer behind");
        let first = consumer.pop().unwrap();
        // Popped but not released: still in flight.
        assert!(!send(&mut producer, b"c", 3));
        consumer.release(first.slot);
        assert!(send(&mut producer, b"c", 3));
    }

    #[test]
    fn dropping_a_claimed_slot_unpublished_gives_it_back() {
        let (mut producer, mut consumer) = link::<u64>(1, 64);
        drop(producer.claim().unwrap());
        assert!(send(&mut producer, b"x", 1));
        assert_eq!(consumer.pop().unwrap().meta, 1);
    }

    #[test]
    fn out_of_order_releases_are_reused() {
        let (mut producer, mut consumer) = link::<u64>(4, 64);
        for meta in 0..4 {
            assert!(send(&mut producer, &[meta as u8], meta));
        }
        let received: Vec<_> = std::iter::from_fn(|| consumer.pop()).collect();
        consumer.release(received[2].slot);
        consumer.release(received[0].slot);
        assert!(send(&mut producer, b"y", 10));
        assert!(send(&mut producer, b"z", 11));
        assert!(!send(&mut producer, b"w", 12));
    }

    #[test]
    fn a_full_slot_can_be_published_and_one_byte_more_panics() {
        let (mut producer, mut consumer) = link::<u64>(1, 64);
        assert!(send(&mut producer, &[9; 64], 0));
        let received = consumer.pop().unwrap();
        assert_eq!(consumer.payload(&received), &[9; 64]);
        consumer.release(received.slot);
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let slot = producer.claim().unwrap();
            slot.publish(65, 0);
        }));
        assert!(result.is_err());
    }

    #[test]
    fn bad_layouts_are_refused() {
        let mut footprint = Footprint::default();
        footprint.add_bytes(4096, 64);
        let slab = vec![0u8; footprint.total() + REGION_ALIGN].leak();
        let offset = slab.as_ptr().align_offset(REGION_ALIGN);
        let mut carver = Carver::new(&mut slab[offset..offset + footprint.total()]);
        let bad_count = SlotLinkLayout {
            slot_count: 3,
            slot_size: 64,
        };
        assert!(matches!(
            format::<u64>(&mut carver, &bad_count),
            Err(LinkError::DepthNotPowerOfTwo(3))
        ));
        let bad_size = SlotLinkLayout {
            slot_count: 2,
            slot_size: 100,
        };
        assert!(matches!(
            format::<u64>(&mut carver, &bad_size),
            Err(LinkError::BadSlotSize(100))
        ));
        let too_big = SlotLinkLayout {
            slot_count: 1024,
            slot_size: 4096,
        };
        assert!(matches!(
            format::<u64>(&mut carver, &too_big),
            Err(LinkError::Carve(_))
        ));
    }

    #[test]
    #[should_panic(expected = "out of range")]
    fn releasing_an_out_of_range_slot_panics() {
        let (_producer, mut consumer) = link::<u64>(2, 64);
        consumer.release(2);
    }

    #[test]
    fn slots_cross_threads_intact_under_contention() {
        const COUNT: u64 = 100_000;
        let (mut producer, mut consumer) = link::<u64>(8, 64);
        let sender = thread::spawn(move || {
            let mut next = 0u64;
            while next < COUNT {
                if send(&mut producer, &next.to_le_bytes(), next) {
                    next += 1;
                }
            }
        });
        let mut expected = 0u64;
        while expected < COUNT {
            if let Some(received) = consumer.pop() {
                assert_eq!(received.meta, expected);
                assert_eq!(consumer.payload(&received), expected.to_le_bytes());
                consumer.release(received.slot);
                expected += 1;
            }
        }
        sender.join().unwrap();
    }
}
