//! A link between two threads that carries data in fixed-size slots, in memory the plan
//! formats. Ported from ztpu's `link/slot_link.zig` (excelsior's frame link).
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
//! * **A slot can be wiped.** [`LinkConsumer::release_wiped`] zeroes a slot before giving
//!   it back, for data that must not stay in the link's memory (a secret key); a
//!   [`ClaimedSlot`] dropped unpublished is zeroed too.
//! * **Happens-before:** the producer's writes to a slot come before its descriptor's
//!   `Release` publish, which the consumer's `Acquire` pop pairs with; the consumer's reads
//!   come before the return entry's `Release` push, which the producer's `Acquire` pop
//!   pairs with, before it writes the slot again.
//!
//! ```
//! use jet2::{
//!     link::slot_link::{SlotLink, SlotLinkParams},
//!     mem::region::Region,
//! };
//!
//! let params = SlotLinkParams { slot_count: 4, slot_size: 64 };
//! let mut region = Region::map(SlotLink::<u32>::footprint(&params)?)?;
//! let (mut producer, mut consumer) = SlotLink::<u32>::new(region.bytes_mut(), &params)?.join();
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
//! # Ok::<(), Box<dyn std::error::Error>>(())
//! ```

use {
    crate::{
        link::{
            CACHE_LINE, LinkError,
            ring::{Ring, RingConsumer, RingParams, RingProducer},
        },
        mem::layout::{Formatter, Layout, LayoutError, Placement},
    },
    std::{marker::PhantomData, ptr::NonNull},
    zeroize::Zeroize,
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

/// The sizes a slot link is built from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SlotLinkParams {
    /// Number of slots: a power of two, at least 1.
    pub slot_count: u32,
    /// Bytes per slot: a multiple of 64, at least 64.
    pub slot_size: u32,
}

/// Where a slot link's parts go inside its memory, from its start.
#[derive(Debug, Clone, Copy)]
struct SlotLinkPlacements {
    /// The descriptor ring, producer to consumer.
    descriptors: Placement,
    /// The return ring, consumer to producer.
    returns: Placement,
    /// The producer's free stack: one `u32` per slot.
    free: Placement,
    /// The slots: `slot_count * slot_size` bytes.
    slots: Placement,
}

/// Places a slot link's parts. [`SlotLink::footprint`] and [`SlotLink::new`] both use it,
/// so the size computed is the size formatted.
///
/// # Arguments
///
/// * `params` - Slot count and size.
///
/// # Returns
///
/// The layout of the link's parts (its footprint and alignment) and their placements.
///
/// # Errors
///
/// [`LinkError::DepthNotPowerOfTwo`], [`LinkError::BadSlotSize`],
/// [`LinkError::EntryTooAligned`], or [`LinkError::Layout`] if the size overflows `usize`.
fn place_slot_link<M: Copy>(
    params: SlotLinkParams,
) -> Result<(Layout, SlotLinkPlacements), LinkError> {
    if !params.slot_count.is_power_of_two() {
        return Err(LinkError::DepthNotPowerOfTwo(params.slot_count));
    }
    if params.slot_size == 0 || !params.slot_size.is_multiple_of(64) {
        return Err(LinkError::BadSlotSize(params.slot_size));
    }
    let rings = RingParams {
        depth: params.slot_count,
    };
    let slots_len = (params.slot_count as usize)
        .checked_mul(params.slot_size as usize)
        .ok_or(LayoutError::Overflow)?;
    let mut layout = Layout::new();
    let descriptors = layout.place(
        Ring::<Received<M>>::ALIGNMENT,
        Ring::<Received<M>>::footprint(&rings)?,
    )?;
    let returns = layout.place(Ring::<u32>::ALIGNMENT, Ring::<u32>::footprint(&rings)?)?;
    let free = layout.place_array::<u32>(params.slot_count as usize)?;
    let slots = layout.place(CACHE_LINE, slots_len)?;
    Ok((
        layout,
        SlotLinkPlacements {
            descriptors,
            returns,
            free,
            slots,
        },
    ))
}

/// A formatted slot link: both rings empty, every slot free, not joined yet. Holds the
/// borrow of its memory until [`SlotLink::join`] hands it to the two ends.
///
/// # Examples
///
/// ```ignore
/// let link = SlotLink::<TxMeta>::new(mem, &SlotLinkParams { slot_count: 1024, slot_size })?;
/// let (requests_out, requests_in) = link.join();
/// let mut slot = requests_out.claim().ok_or(Busy)?;
/// ```
pub struct SlotLink<'a, M> {
    descriptors: Ring<'a, Received<M>>,
    returns: Ring<'a, u32>,
    /// Every slot, the top of the stack last: slot 0 is claimed first.
    free: &'a mut [u32],
    slots: NonNull<u8>,
    slot_count: u32,
    slot_size: usize,
    region: PhantomData<&'a mut [u8]>,
}

// SAFETY: a formatted link owns its memory's borrow exclusively; moving it moves that
// ownership, and the metadata it will carry may move with it.
unsafe impl<M: Send> Send for SlotLink<'_, M> {}

impl<'a, M: Copy + 'a> SlotLink<'a, M> {
    /// The alignment a link's memory must start at: a cache line, as its rings and slots
    /// are.
    pub const ALIGNMENT: usize = CACHE_LINE;

    /// The bytes a link of `params` needs, from its start at [`SlotLink::ALIGNMENT`].
    ///
    /// # Arguments
    ///
    /// * `params` - Slot count and size.
    ///
    /// # Returns
    ///
    /// The link's footprint: its two rings, the free stack and the slots.
    ///
    /// # Errors
    ///
    /// [`LinkError::DepthNotPowerOfTwo`] if the slot count is 0 or not a power of two,
    /// [`LinkError::BadSlotSize`] if the slot size is 0 or not a multiple of 64,
    /// [`LinkError::EntryTooAligned`] if `M` needs more than a cache line, or
    /// [`LinkError::Layout`] if the size overflows `usize`.
    pub fn footprint(params: &SlotLinkParams) -> Result<usize, LinkError> {
        Ok(place_slot_link::<M>(*params)?.0.footprint())
    }

    /// Formats a link in `mem`: both rings empty and every slot on the free stack.
    ///
    /// # Arguments
    ///
    /// * `mem` - At least [`SlotLink::footprint`]`(params)` bytes, starting at a multiple of
    ///   [`SlotLink::ALIGNMENT`]. Its contents do not matter.
    /// * `params` - Slot count and size.
    ///
    /// # Returns
    ///
    /// The formatted link; [`SlotLink::join`] it to get its two ends.
    ///
    /// # Errors
    ///
    /// As [`SlotLink::footprint`], plus [`LinkError::Format`] if `mem` is too small or
    /// misaligned. Nothing is written on an error.
    pub fn new(mem: &'a mut [u8], params: &SlotLinkParams) -> Result<Self, LinkError> {
        let (layout, placements) = place_slot_link::<M>(*params)?;
        let rings = RingParams {
            depth: params.slot_count,
        };
        let mut formatter = Formatter::new(mem, &layout)?;
        let descriptors = Ring::new(formatter.bytes(placements.descriptors)?, &rings)?;
        let returns = Ring::new(formatter.bytes(placements.returns)?, &rings)?;
        let free = formatter.array::<u32>(placements.free, 0)?;
        for (stack_index, entry) in free.iter_mut().enumerate() {
            // Popped from the top: slot 0 is claimed first.
            *entry = params.slot_count - 1 - stack_index as u32;
        }
        let slots = NonNull::from(formatter.bytes(placements.slots)?).cast::<u8>();
        Ok(Self {
            descriptors,
            returns,
            free,
            slots,
            slot_count: params.slot_count,
            slot_size: params.slot_size as usize,
            region: PhantomData,
        })
    }

    /// Joins the link: turns it into its producer, with every slot free, and its consumer.
    ///
    /// Consumes the link, so each end exists exactly once.
    ///
    /// # Returns
    ///
    /// The producer and the consumer. Each may move to its own thread.
    pub const fn join(self) -> (LinkProducer<'a, M>, LinkConsumer<'a, M>) {
        let (descriptors_out, descriptors_in) = self.descriptors.join();
        let (returns_out, returns_in) = self.returns.join();
        (
            LinkProducer {
                descriptors: descriptors_out,
                returns: returns_in,
                free_top: self.free.len(),
                free: self.free,
                slots: self.slots,
                slot_size: self.slot_size,
                region: PhantomData,
            },
            LinkConsumer {
                descriptors: descriptors_in,
                returns: returns_out,
                slots: self.slots,
                slot_count: self.slot_count,
                slot_size: self.slot_size,
                region: PhantomData,
            },
        )
    }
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
    /// so refuse the work. Dropping the returned [`ClaimedSlot`] without publishing zeroes
    /// the slot and gives it back.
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
/// [`publish`](ClaimedSlot::publish) it. Dropped unpublished, it is zeroed, so nothing
/// written into it stays behind, and goes back to the free stack.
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
        // until it is published; `start + slot_size` stays inside the slots placement.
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
            // The caller may have written a secret before giving up (or panicking).
            // Unpublished drops are rare: every caller publishes right after writing.
            self.buf_mut().zeroize();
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

    /// The whole of a slot, for data the producer wrote past `len` (where depends on the
    /// link's messages).
    ///
    /// # Arguments
    ///
    /// * `slot` - A slot from a descriptor not yet released.
    ///
    /// # Returns
    ///
    /// The slot's [`SlotLinkParams::slot_size`] bytes.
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

    /// Zeroes a slot, all [`SlotLinkParams::slot_size`] bytes of it, then gives it back to
    /// the producer: [`LinkConsumer::release`] for data that must not stay in the link's
    /// memory, such as a secret key. Call it in place of `release`, once per popped
    /// descriptor, after the last read of its bytes.
    ///
    /// # Arguments
    ///
    /// * `slot` - The descriptor's slot.
    ///
    /// # Panics
    ///
    /// Panics if `slot` is out of range.
    pub fn release_wiped(&mut self, slot: u32) {
        assert!(slot < self.slot_count, "slot {slot} out of range");
        let start = slot as usize * self.slot_size;
        // SAFETY: the slot was published and not released, so the producer does not touch
        // it, and `&mut self` rules out a `payload` borrow of it still alive.
        let bytes = unsafe {
            std::slice::from_raw_parts_mut(self.slots.as_ptr().add(start), self.slot_size)
        };
        // Volatile writes: the compiler cannot drop them as stores nobody reads. They come
        // before `release`'s `Release` push, so the producer sees zeros when it reuses it.
        bytes.zeroize();
        self.release(slot);
    }
}

/// A slot link formatted in a region of exactly its footprint, leaked for the test's life,
/// and joined.
///
/// # Arguments
///
/// * `slot_count` - Number of slots: a power of two.
/// * `slot_size` - Bytes per slot: a multiple of 64.
///
/// # Returns
///
/// The link's producer and consumer.
///
/// # Panics
///
/// Panics if the sizes are invalid or the region cannot be mapped.
#[cfg(test)]
pub(crate) fn leaked_slot_link<M: Copy + 'static>(
    slot_count: u32,
    slot_size: u32,
) -> (LinkProducer<'static, M>, LinkConsumer<'static, M>) {
    let params = SlotLinkParams {
        slot_count,
        slot_size,
    };
    let footprint = SlotLink::<M>::footprint(&params).unwrap();
    let region = crate::mem::region::Region::map(footprint).unwrap().leak();
    SlotLink::<M>::new(&mut region[..footprint], &params)
        .unwrap()
        .join()
}

#[cfg(test)]
mod tests {
    use {
        super::*,
        crate::mem::{layout::FormatError, region::Region},
        std::{mem::size_of, thread},
    };

    /// A joined slot link; see [`leaked_slot_link`].
    ///
    /// # Arguments
    ///
    /// * `slot_count` - Number of slots: a power of two.
    /// * `slot_size` - Bytes per slot: a multiple of 64.
    ///
    /// # Returns
    ///
    /// The link's producer and consumer.
    fn link<M: Copy + 'static>(
        slot_count: u32,
        slot_size: u32,
    ) -> (LinkProducer<'static, M>, LinkConsumer<'static, M>) {
        leaked_slot_link(slot_count, slot_size)
    }

    /// Claims a slot, writes `bytes` into it and publishes it with `meta`.
    ///
    /// # Arguments
    ///
    /// * `producer` - The link's producer.
    /// * `bytes` - The payload: at most the slot size.
    /// * `meta` - The descriptor's metadata.
    ///
    /// # Returns
    ///
    /// `false` when every slot is in flight: nothing was sent.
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
        assert!(
            !send(&mut producer, b"c", 3),
            "backpressure: consumer behind"
        );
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
    fn a_claimed_slot_dropped_unpublished_is_zeroed() {
        let (mut producer, _consumer) = link::<u64>(1, 64);
        let mut slot = producer.claim().unwrap();
        slot.buf_mut().fill(0xA5);
        drop(slot);
        // One slot: the next claim is the same one.
        assert!(
            producer
                .claim()
                .unwrap()
                .buf_mut()
                .iter()
                .all(|&byte| byte == 0)
        );
    }

    #[test]
    fn release_wiped_zeroes_the_whole_slot_and_release_leaves_it() {
        let (mut producer, mut consumer) = link::<u64>(1, 64);
        let mut slot = producer.claim().unwrap();
        // Past `len` too: the whole slot is wiped, not only the payload.
        slot.buf_mut().fill(0xA5);
        slot.publish(32, 1);
        let received = consumer.pop().unwrap();
        consumer.release_wiped(received.slot);
        let mut slot = producer.claim().unwrap();
        assert!(slot.buf_mut().iter().all(|&byte| byte == 0));

        // A plain release leaves the bytes as they were.
        slot.buf_mut().fill(0x5A);
        slot.publish(64, 2);
        let received = consumer.pop().unwrap();
        consumer.release(received.slot);
        assert!(
            producer
                .claim()
                .unwrap()
                .buf_mut()
                .iter()
                .all(|&byte| byte == 0x5A)
        );
    }

    #[test]
    #[should_panic(expected = "slot 1 out of range")]
    fn releasing_wiped_an_out_of_range_slot_panics() {
        let (_producer, mut consumer) = link::<u64>(1, 64);
        consumer.release_wiped(1);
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
    fn the_first_claim_is_slot_zero() {
        let (mut producer, mut consumer) = link::<u64>(4, 64);
        assert!(send(&mut producer, b"a", 0));
        assert_eq!(consumer.pop().unwrap().slot, 0);
    }

    #[test]
    fn bad_params_are_refused() {
        let mut region = Region::map(4096).unwrap();
        let bad_count = SlotLinkParams {
            slot_count: 3,
            slot_size: 64,
        };
        assert!(matches!(
            SlotLink::<u64>::footprint(&bad_count),
            Err(LinkError::DepthNotPowerOfTwo(3))
        ));
        assert!(matches!(
            SlotLink::<u64>::new(region.bytes_mut(), &bad_count),
            Err(LinkError::DepthNotPowerOfTwo(3))
        ));
        for slot_size in [0, 100] {
            let bad_size = SlotLinkParams {
                slot_count: 2,
                slot_size,
            };
            assert!(matches!(
                SlotLink::<u64>::footprint(&bad_size),
                Err(LinkError::BadSlotSize(size)) if size == slot_size
            ));
            assert!(matches!(
                SlotLink::<u64>::new(region.bytes_mut(), &bad_size),
                Err(LinkError::BadSlotSize(size)) if size == slot_size
            ));
        }
        let too_big = SlotLinkParams {
            slot_count: 1024,
            slot_size: 4096,
        };
        assert!(matches!(
            SlotLink::<u64>::new(region.bytes_mut(), &too_big),
            Err(LinkError::Format(FormatError::TooSmall { .. }))
        ));
    }

    #[test]
    fn the_footprint_is_both_rings_the_free_stack_and_the_slots() {
        let params = SlotLinkParams {
            slot_count: 4,
            slot_size: 64,
        };
        let descriptors = Ring::<Received<u64>>::footprint(&RingParams { depth: 4 }).unwrap();
        let returns = Ring::<u32>::footprint(&RingParams { depth: 4 }).unwrap();
        // Each ring starts on a cache line; the slots start on the next one past the stack.
        let returns_start = descriptors.next_multiple_of(CACHE_LINE);
        let free_start = returns_start + returns;
        let slots_start = (free_start + 4 * size_of::<u32>()).next_multiple_of(CACHE_LINE);
        assert_eq!(
            SlotLink::<u64>::footprint(&params).unwrap(),
            slots_start + 4 * 64
        );
    }

    #[test]
    fn memory_of_exactly_the_footprint_fits_and_one_byte_short_is_refused() {
        let params = SlotLinkParams {
            slot_count: 2,
            slot_size: 64,
        };
        let footprint = SlotLink::<u64>::footprint(&params).unwrap();
        let mut region = Region::map(footprint).unwrap();
        assert!(matches!(
            SlotLink::<u64>::new(&mut region.bytes_mut()[..footprint - 1], &params),
            Err(LinkError::Format(FormatError::TooSmall { needed, available }))
                if needed == footprint && available == footprint - 1
        ));
        let (mut producer, mut consumer) =
            SlotLink::<u64>::new(&mut region.bytes_mut()[..footprint], &params)
                .unwrap()
                .join();
        // The last byte of the last slot is inside the memory.
        assert!(send(&mut producer, b"a", 1));
        assert!(send(&mut producer, &[7; 64], 2));
        consumer.pop().unwrap();
        let last = consumer.pop().unwrap();
        assert_eq!((last.slot, consumer.payload(&last)), (1, &[7; 64][..]));
    }

    #[test]
    fn memory_not_at_the_link_alignment_is_refused() {
        let params = SlotLinkParams {
            slot_count: 2,
            slot_size: 64,
        };
        let mut region = Region::map(8192).unwrap();
        assert!(matches!(
            SlotLink::<u64>::new(&mut region.bytes_mut()[64..], &params),
            Err(LinkError::Format(FormatError::Misaligned { alignment, .. }))
                if alignment == SlotLink::<u64>::ALIGNMENT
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
