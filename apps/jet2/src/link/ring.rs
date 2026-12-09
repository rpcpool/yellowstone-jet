//! A bounded single-producer single-consumer ring of small `Copy` values, in memory the
//! caller formatted. Ported from ztpu's `link/ring.zig`.
//!
//! ```text
//!   produced  ── own cache line, written only by the producer
//!   consumed  ── own cache line, written only by the consumer
//!   entries[depth]
//! ```
//!
//! Sequence numbers count up forever (`u64`: no wrap in practice); an entry lives at
//! `seq & (depth - 1)`. Each end keeps its own position and a cached copy of the other
//! end's, and reads the shared counter only when the cache says full (producer) or empty
//! (consumer), so a busy ring costs about one shared cache-line transfer per batch.
//!
//! **Happens-before:** the producer writes the entry, then stores `produced` with
//! `Release`; the consumer loads it with `Acquire` before reading the entry. The consumer
//! stores `consumed` with `Release` after reading; the producer's `Acquire` load of it
//! comes before it overwrites that entry.
//!
//! Neither end blocks or wakes the other: a full ring makes [`RingProducer::push`] hand the
//! value back, an empty one makes [`RingConsumer::pop`] return `None`. Threads busy-poll.
//!
//! ```
//! use jet2::{carve::{Carver, Footprint, REGION_ALIGN}, link::ring::{self, RingLayout}};
//!
//! let layout = RingLayout { depth: 4 };
//! let mut footprint = Footprint::default();
//! layout.add_to::<u64>(&mut footprint);
//! let mut slab = vec![0u8; footprint.total() + REGION_ALIGN];
//! let offset = slab.as_ptr().align_offset(REGION_ALIGN);
//! let mut carver = Carver::new(&mut slab[offset..offset + footprint.total()]);
//!
//! let (mut producer, mut consumer) = ring::format::<u64>(&mut carver, &layout).unwrap();
//! assert!(producer.push(7).is_ok());
//! assert_eq!(consumer.pop(), Some(7));
//! assert_eq!(consumer.pop(), None);
//! ```

use {
    crate::{
        carve::{Carver, Footprint},
        link::{CACHE_LINE, LinkError},
    },
    std::{
        marker::PhantomData,
        mem::{MaybeUninit, align_of, size_of},
        ptr::NonNull,
        sync::atomic::{AtomicU64, Ordering},
    },
};

/// One counter on a cache line of its own, so the two ends never share a line.
#[repr(C, align(128))]
struct PaddedCounter(AtomicU64);

/// The two shared positions, each on its own cache line.
#[repr(C)]
struct RingHeader {
    /// Entries ever pushed; written only by the producer.
    produced: PaddedCounter,
    /// Entries ever popped; written only by the consumer.
    consumed: PaddedCounter,
}

/// How big a ring is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RingLayout {
    /// Entries the ring holds: a power of two, at least 1.
    pub depth: u32,
}

impl RingLayout {
    /// Checks the depth.
    ///
    /// # Errors
    ///
    /// [`LinkError::DepthNotPowerOfTwo`] if `depth` is 0 or not a power of two.
    pub const fn validate(&self) -> Result<(), LinkError> {
        if !self.depth.is_power_of_two() {
            return Err(LinkError::DepthNotPowerOfTwo(self.depth));
        }
        Ok(())
    }

    /// Adds this ring's pieces to `footprint`, in the order [`format()`] takes them.
    ///
    /// # Arguments
    ///
    /// * `footprint` - The running total for the region.
    pub fn add_to<T>(&self, footprint: &mut Footprint) {
        footprint
            .add_bytes(size_of::<RingHeader>(), align_of::<RingHeader>())
            .add_slice::<MaybeUninit<T>>(self.depth as usize);
    }
}

/// Lays a ring out in the next pieces of `carver` and returns its two ends.
///
/// # Arguments
///
/// * `carver` - Hands out the ring's header and entries; sized with [`RingLayout::add_to`].
/// * `layout` - The ring's depth.
///
/// # Returns
///
/// The producer and the consumer. Each may move to its own thread.
///
/// # Errors
///
/// [`LinkError::DepthNotPowerOfTwo`], [`LinkError::EntryTooAligned`] if `T` needs more
/// than a cache line, or [`LinkError::Carve`] if the region is too small.
pub fn format<'a, T: Copy + 'a>(
    carver: &mut Carver<'a>,
    layout: &RingLayout,
) -> Result<(RingProducer<'a, T>, RingConsumer<'a, T>), LinkError> {
    layout.validate()?;
    if align_of::<T>() > CACHE_LINE {
        return Err(LinkError::EntryTooAligned(align_of::<T>()));
    }
    let header_bytes = carver.take_bytes(size_of::<RingHeader>(), align_of::<RingHeader>())?;
    let header = header_bytes.as_mut_ptr().cast::<RingHeader>();
    // SAFETY: `header_bytes` is exactly one `RingHeader`, aligned for it, and borrowed
    // exclusively for `'a`.
    unsafe {
        header.write(RingHeader {
            produced: PaddedCounter(AtomicU64::new(0)),
            consumed: PaddedCounter(AtomicU64::new(0)),
        });
    }
    let entries = carver.take_slice::<MaybeUninit<T>>(layout.depth as usize, MaybeUninit::uninit())?;
    let header = NonNull::new(header).ok_or(LinkError::NullRegion)?;
    let entries = NonNull::new(entries.as_mut_ptr()).ok_or(LinkError::NullRegion)?;
    let depth = u64::from(layout.depth);
    Ok((
        RingProducer {
            header,
            entries,
            depth,
            produced: 0,
            consumed_cache: 0,
            region: PhantomData,
        },
        RingConsumer {
            header,
            entries,
            depth,
            consumed: 0,
            produced_cache: 0,
            region: PhantomData,
        },
    ))
}

/// The pushing end of a ring. Owned by one thread at a time.
pub struct RingProducer<'a, T> {
    header: NonNull<RingHeader>,
    entries: NonNull<MaybeUninit<T>>,
    depth: u64,
    /// This end's position: entries pushed so far.
    produced: u64,
    /// The consumer's position as last read; it only grows, so a stale copy is safe.
    consumed_cache: u64,
    region: PhantomData<&'a mut [u8]>,
}

// SAFETY: the producer is the only writer of `produced` and of the entries it has not yet
// published; it may move to another thread with the values it carries.
unsafe impl<T: Send> Send for RingProducer<'_, T> {}

impl<T: Copy> RingProducer<'_, T> {
    /// Pushes `value` if the ring has room.
    ///
    /// # Arguments
    ///
    /// * `value` - The value to send.
    ///
    /// # Returns
    ///
    /// `Ok(())`, or `Err(value)` when the ring is full: the consumer has not caught up.
    ///
    /// # Errors
    ///
    /// Hands `value` back when the ring is full.
    pub fn push(&mut self, value: T) -> Result<(), T> {
        if self.produced - self.consumed_cache == self.depth {
            // SAFETY: the header lives for `'a`; `consumed` is only read here.
            self.consumed_cache = unsafe { self.header.as_ref() }
                .consumed
                .0
                .load(Ordering::Acquire);
            if self.produced - self.consumed_cache == self.depth {
                return Err(value);
            }
        }
        let index = (self.produced & (self.depth - 1)) as usize;
        // SAFETY: `index < depth`; the consumer is done with this entry (it consumed past
        // it, per the `Acquire` load above), so the producer has it exclusively.
        unsafe { self.entries.as_ptr().add(index).write(MaybeUninit::new(value)) };
        self.produced += 1;
        // SAFETY: as above. `Release` publishes the entry written just before.
        unsafe { self.header.as_ref() }
            .produced
            .0
            .store(self.produced, Ordering::Release);
        Ok(())
    }
}

/// The popping end of a ring. Owned by one thread at a time.
pub struct RingConsumer<'a, T> {
    header: NonNull<RingHeader>,
    entries: NonNull<MaybeUninit<T>>,
    depth: u64,
    /// This end's position: entries popped so far.
    consumed: u64,
    /// The producer's position as last read; it only grows, so a stale copy is safe.
    produced_cache: u64,
    region: PhantomData<&'a mut [u8]>,
}

// SAFETY: the consumer is the only writer of `consumed` and only reads published entries;
// it may move to another thread with the values it receives.
unsafe impl<T: Send> Send for RingConsumer<'_, T> {}

impl<T: Copy> RingConsumer<'_, T> {
    /// Pops the oldest value, if any.
    ///
    /// # Returns
    ///
    /// The value, or `None` when the ring is empty.
    pub fn pop(&mut self) -> Option<T> {
        self.pop_entry(false)
    }

    /// Pops the oldest value, if any, and zeroes its entry before handing it back to the
    /// producer: for values that must not stay in the ring's memory, such as secret keys.
    /// The returned copy is the caller's to wipe.
    ///
    /// # Returns
    ///
    /// The value, or `None` when the ring is empty.
    pub fn pop_wiped(&mut self) -> Option<T> {
        self.pop_entry(true)
    }

    /// [`RingConsumer::pop`], zeroing the entry first when `wipe` is set.
    ///
    /// # Arguments
    ///
    /// * `wipe` - Zero the entry after reading it.
    ///
    /// # Returns
    ///
    /// The value, or `None` when the ring is empty.
    fn pop_entry(&mut self, wipe: bool) -> Option<T> {
        if self.consumed == self.produced_cache {
            // SAFETY: the header lives for `'a`; `produced` is only read here.
            self.produced_cache = unsafe { self.header.as_ref() }
                .produced
                .0
                .load(Ordering::Acquire);
            if self.consumed == self.produced_cache {
                return None;
            }
        }
        let index = (self.consumed & (self.depth - 1)) as usize;
        // SAFETY: `index < depth`, and the producer published this entry before its
        // `Release` store that the `Acquire` load above observed.
        let entry = unsafe { self.entries.as_ptr().add(index) };
        // SAFETY: as above.
        let value = unsafe { entry.read().assume_init() };
        if wipe {
            // SAFETY: the entry is ours until the `Release` store below hands it back, and
            // any bytes are a valid `MaybeUninit`. Volatile, so the wipe is not elided.
            unsafe { entry.write_volatile(MaybeUninit::zeroed()) };
        }
        self.consumed += 1;
        // SAFETY: as above. `Release` orders the read before the producer reuses the entry.
        unsafe { self.header.as_ref() }
            .consumed
            .0
            .store(self.consumed, Ordering::Release);
        Some(value)
    }
}

#[cfg(test)]
mod tests {
    use {
        super::*,
        crate::carve::{CarveError, REGION_ALIGN},
        std::thread,
    };

    /// A region sized for one ring of `depth` `T`s, from a leaked `Vec`.
    fn carver_for<T>(depth: u32) -> Carver<'static> {
        let mut footprint = Footprint::default();
        RingLayout { depth }.add_to::<T>(&mut footprint);
        let len = footprint.total();
        let slab = vec![0u8; len + REGION_ALIGN].leak();
        let offset = slab.as_ptr().align_offset(REGION_ALIGN);
        Carver::new(&mut slab[offset..offset + len])
    }

    fn ring<T: Copy + 'static>(depth: u32) -> (RingProducer<'static, T>, RingConsumer<'static, T>) {
        format(&mut carver_for::<T>(depth), &RingLayout { depth }).unwrap()
    }

    /// A ring of `depth` `[u8; 32]`s and its region, so a test can look at the entries.
    fn ring_with_region(
        depth: u32,
    ) -> (
        RingProducer<'static, [u8; 32]>,
        RingConsumer<'static, [u8; 32]>,
        &'static [u8],
    ) {
        let mut footprint = Footprint::default();
        RingLayout { depth }.add_to::<[u8; 32]>(&mut footprint);
        let len = footprint.total();
        let slab = vec![0u8; len + REGION_ALIGN].leak();
        let offset = slab.as_ptr().align_offset(REGION_ALIGN);
        let region = &mut slab[offset..offset + len];
        // SAFETY (test only): the view is read after the ring's writes, on this thread.
        let view = unsafe { std::slice::from_raw_parts(region.as_ptr(), len) };
        let (producer, consumer) =
            format(&mut Carver::new(region), &RingLayout { depth }).unwrap();
        (producer, consumer, view)
    }

    /// Whether `needle` appears anywhere in `haystack`.
    fn contains(haystack: &[u8], needle: &[u8]) -> bool {
        haystack.windows(needle.len()).any(|window| window == needle)
    }

    #[test]
    fn pop_wiped_zeroes_the_entry_and_pop_leaves_it() {
        let (mut producer, mut consumer, region) = ring_with_region(4);
        let secret = [0xA5; 32];
        let kept = [0x5A; 32];
        producer.push(secret).unwrap();
        producer.push(kept).unwrap();
        assert_eq!(consumer.pop_wiped(), Some(secret));
        assert!(!contains(region, &secret));
        assert_eq!(consumer.pop(), Some(kept));
        assert!(contains(region, &kept));
        assert_eq!(consumer.pop_wiped(), None);
    }

    #[test]
    fn a_wiped_entry_is_reused_by_the_producer() {
        let (mut producer, mut consumer) = ring::<u32>(1);
        producer.push(1).unwrap();
        assert_eq!(producer.push(2), Err(2));
        assert_eq!(consumer.pop_wiped(), Some(1));
        producer.push(2).unwrap();
        assert_eq!(consumer.pop_wiped(), Some(2));
    }

    #[test]
    fn values_come_out_in_order() {
        let (mut producer, mut consumer) = ring::<u32>(8);
        for value in 0..5 {
            producer.push(value).unwrap();
        }
        for value in 0..5 {
            assert_eq!(consumer.pop(), Some(value));
        }
        assert_eq!(consumer.pop(), None);
    }

    #[test]
    fn exactly_full_ring_refuses_one_more_and_takes_it_after_a_pop() {
        let (mut producer, mut consumer) = ring::<u32>(4);
        for value in 0..4 {
            producer.push(value).unwrap();
        }
        assert_eq!(producer.push(99), Err(99));
        assert_eq!(consumer.pop(), Some(0));
        producer.push(4).unwrap();
        assert_eq!(producer.push(100), Err(100));
        for value in 1..=4 {
            assert_eq!(consumer.pop(), Some(value));
        }
    }

    #[test]
    fn wraps_around_many_times() {
        let (mut producer, mut consumer) = ring::<u64>(2);
        for value in 0..1000 {
            producer.push(value).unwrap();
            assert_eq!(consumer.pop(), Some(value));
        }
        assert_eq!(consumer.pop(), None);
    }

    #[test]
    fn depth_of_one_holds_one_value() {
        let (mut producer, mut consumer) = ring::<u8>(1);
        producer.push(1).unwrap();
        assert_eq!(producer.push(2), Err(2));
        assert_eq!(consumer.pop(), Some(1));
        producer.push(2).unwrap();
        assert_eq!(consumer.pop(), Some(2));
    }

    #[test]
    fn depth_not_a_power_of_two_is_refused() {
        let mut carver = carver_for::<u8>(4);
        assert!(matches!(
            format::<u8>(&mut carver, &RingLayout { depth: 3 }),
            Err(LinkError::DepthNotPowerOfTwo(3))
        ));
        assert!(matches!(
            format::<u8>(&mut carver, &RingLayout { depth: 0 }),
            Err(LinkError::DepthNotPowerOfTwo(0))
        ));
    }

    #[test]
    fn region_too_small_is_refused() {
        let mut carver = carver_for::<u8>(4);
        assert!(matches!(
            format::<u64>(&mut carver, &RingLayout { depth: 1024 }),
            Err(LinkError::Carve(CarveError::TooSmall { .. }))
        ));
    }

    #[test]
    fn values_cross_threads_in_order_under_contention() {
        const COUNT: u64 = 200_000;
        let (mut producer, mut consumer) = ring::<u64>(64);
        let pusher = thread::spawn(move || {
            let mut next = 0;
            while next < COUNT {
                if producer.push(next).is_ok() {
                    next += 1;
                }
            }
        });
        let mut expected = 0;
        while expected < COUNT {
            if let Some(value) = consumer.pop() {
                assert_eq!(value, expected);
                expected += 1;
            }
        }
        pusher.join().unwrap();
        assert_eq!(consumer.pop(), None);
    }
}
