//! A bounded single-producer single-consumer ring of small `Copy` values, in memory the
//! plan formats. Ported from ztpu's `link/ring.zig`.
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
//! use jet2::{
//!     link::ring::{Ring, RingParams},
//!     mem::region::Region,
//! };
//!
//! let params = RingParams { depth: 4 };
//! let mut region = Region::map(Ring::<u64>::footprint(&params)?)?;
//! let ring = Ring::<u64>::new(region.bytes_mut(), &params)?;
//!
//! let (mut producer, mut consumer) = ring.join();
//! assert!(producer.push(7).is_ok());
//! assert_eq!(consumer.pop(), Some(7));
//! assert_eq!(consumer.pop(), None);
//! # Ok::<(), Box<dyn std::error::Error>>(())
//! ```

use {
    crate::{
        link::{CACHE_LINE, LinkError},
        mem::layout::{Formatter, Layout, Placement},
    },
    std::{
        marker::PhantomData,
        mem::{MaybeUninit, align_of},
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

/// The sizes a ring is built from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RingParams {
    /// Entries the ring holds: a power of two, at least 1.
    pub depth: u32,
}

/// Where a ring's parts go inside its memory, from its start.
#[derive(Debug, Clone, Copy)]
struct RingPlacements {
    /// The [`RingHeader`].
    header: Placement,
    /// `depth` entries.
    entries: Placement,
}

/// Places a ring's parts. [`Ring::footprint`] and [`Ring::new`] both use it, so the size
/// computed is the size formatted.
///
/// # Arguments
///
/// * `params` - The ring's depth.
///
/// # Returns
///
/// The layout of the ring's parts (its footprint and alignment) and their placements.
///
/// # Errors
///
/// [`LinkError::DepthNotPowerOfTwo`], [`LinkError::EntryTooAligned`] if `T` needs more than
/// a cache line, or [`LinkError::Layout`] if the size overflows `usize`.
fn place_ring<T>(params: RingParams) -> Result<(Layout, RingPlacements), LinkError> {
    if !params.depth.is_power_of_two() {
        return Err(LinkError::DepthNotPowerOfTwo(params.depth));
    }
    if align_of::<T>() > CACHE_LINE {
        return Err(LinkError::EntryTooAligned(align_of::<T>()));
    }
    let mut layout = Layout::new();
    let header = layout.place_array::<RingHeader>(1)?;
    let entries = layout.place_array::<MaybeUninit<T>>(params.depth as usize)?;
    Ok((layout, RingPlacements { header, entries }))
}

/// A formatted ring: empty, not joined yet. Holds the borrow of its memory until
/// [`Ring::join`] hands it to the two ends.
///
/// # Examples
///
/// ```ignore
/// let ring = Ring::<IdentityChange>::new(mem, &RingParams { depth: 4 })?;
/// let (identities_out, identities_in) = ring.join();
/// identities_out.push(change)?;
/// ```
pub struct Ring<'a, T> {
    header: NonNull<RingHeader>,
    entries: NonNull<MaybeUninit<T>>,
    depth: u64,
    region: PhantomData<&'a mut [u8]>,
}

// SAFETY: a formatted ring owns its memory's borrow exclusively; moving it moves that
// ownership, and the values it will carry may move with it.
unsafe impl<T: Send> Send for Ring<'_, T> {}

impl<'a, T: Copy + 'a> Ring<'a, T> {
    /// The alignment a ring's memory must start at: a cache line, as its counters are.
    pub const ALIGNMENT: usize = CACHE_LINE;

    /// The bytes a ring of `params` needs, from its start at [`Ring::ALIGNMENT`].
    ///
    /// # Arguments
    ///
    /// * `params` - The ring's depth.
    ///
    /// # Returns
    ///
    /// The ring's footprint: its counters, then `depth` entries of `T`.
    ///
    /// # Errors
    ///
    /// [`LinkError::DepthNotPowerOfTwo`] if `depth` is 0 or not a power of two,
    /// [`LinkError::EntryTooAligned`] if `T` needs more than a cache line, or
    /// [`LinkError::Layout`] if the size overflows `usize`.
    pub fn footprint(params: &RingParams) -> Result<usize, LinkError> {
        Ok(place_ring::<T>(*params)?.0.footprint())
    }

    /// Formats a ring in `mem`: both counters at 0, so the ring is empty.
    ///
    /// # Arguments
    ///
    /// * `mem` - At least [`Ring::footprint`]`(params)` bytes, starting at a multiple of
    ///   [`Ring::ALIGNMENT`]. Its contents do not matter.
    /// * `params` - The ring's depth.
    ///
    /// # Returns
    ///
    /// The formatted ring; [`Ring::join`] it to get its two ends.
    ///
    /// # Errors
    ///
    /// As [`Ring::footprint`], plus [`LinkError::Format`] if `mem` is too small or
    /// misaligned. Nothing is written on an error.
    pub fn new(mem: &'a mut [u8], params: &RingParams) -> Result<Self, LinkError> {
        let (layout, placements) = place_ring::<T>(*params)?;
        let mut formatter = Formatter::new(mem, &layout)?;
        let header = NonNull::from(formatter.bytes(placements.header)?).cast::<RingHeader>();
        // SAFETY: the placement is exactly one `RingHeader`, at its alignment (the memory
        // starts at the layout's largest alignment, which `Formatter::new` checked), and
        // borrowed exclusively for `'a`.
        unsafe {
            header.write(RingHeader {
                produced: PaddedCounter(AtomicU64::new(0)),
                consumed: PaddedCounter(AtomicU64::new(0)),
            });
        }
        let entries =
            formatter.array::<MaybeUninit<T>>(placements.entries, MaybeUninit::uninit())?;
        Ok(Self {
            header,
            entries: NonNull::from(entries).cast(),
            depth: u64::from(params.depth),
            region: PhantomData,
        })
    }

    /// Joins the ring: turns it into its producer and its consumer.
    ///
    /// Consumes the ring, so each end exists exactly once.
    ///
    /// # Returns
    ///
    /// The producer and the consumer. Each may move to its own thread.
    pub const fn join(self) -> (RingProducer<'a, T>, RingConsumer<'a, T>) {
        (
            RingProducer {
                header: self.header,
                entries: self.entries,
                depth: self.depth,
                produced: 0,
                consumed_cache: 0,
                region: PhantomData,
            },
            RingConsumer {
                header: self.header,
                entries: self.entries,
                depth: self.depth,
                consumed: 0,
                produced_cache: 0,
                region: PhantomData,
            },
        )
    }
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
        unsafe {
            self.entries
                .as_ptr()
                .add(index)
                .write(MaybeUninit::new(value))
        };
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
        let value = unsafe { self.entries.as_ptr().add(index).read().assume_init() };
        self.consumed += 1;
        // SAFETY: as above. `Release` orders the read before the producer reuses the entry.
        unsafe { self.header.as_ref() }
            .consumed
            .0
            .store(self.consumed, Ordering::Release);
        Some(value)
    }
}

/// A ring of `depth` `T`s formatted in a region of exactly its footprint, leaked for the
/// test's life, and joined.
///
/// # Arguments
///
/// * `depth` - The ring's depth: a power of two.
///
/// # Returns
///
/// The ring's producer and consumer.
///
/// # Panics
///
/// Panics if `depth` is not a power of two or the region cannot be mapped.
#[cfg(test)]
pub(crate) fn leaked_ring<T: Copy + 'static>(
    depth: u32,
) -> (RingProducer<'static, T>, RingConsumer<'static, T>) {
    let params = RingParams { depth };
    let footprint = Ring::<T>::footprint(&params).unwrap();
    let region = crate::mem::region::Region::map(footprint).unwrap().leak();
    Ring::<T>::new(&mut region[..footprint], &params)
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

    /// A joined ring of `depth` `T`s; see [`leaked_ring`].
    ///
    /// # Arguments
    ///
    /// * `depth` - The ring's depth: a power of two.
    ///
    /// # Returns
    ///
    /// The ring's producer and consumer.
    fn ring<T: Copy + 'static>(depth: u32) -> (RingProducer<'static, T>, RingConsumer<'static, T>) {
        leaked_ring(depth)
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
    fn the_footprint_is_the_counters_then_the_entries() {
        let footprint = Ring::<u64>::footprint(&RingParams { depth: 4 }).unwrap();
        assert_eq!(footprint, size_of::<RingHeader>() + 4 * size_of::<u64>());
        assert_eq!(size_of::<RingHeader>(), 2 * CACHE_LINE);
    }

    #[test]
    fn depth_not_a_power_of_two_is_refused() {
        for depth in [0, 3] {
            let params = RingParams { depth };
            assert!(matches!(
                Ring::<u8>::footprint(&params),
                Err(LinkError::DepthNotPowerOfTwo(d)) if d == depth
            ));
            let mut region = Region::map(4096).unwrap();
            assert!(matches!(
                Ring::<u8>::new(region.bytes_mut(), &params),
                Err(LinkError::DepthNotPowerOfTwo(d)) if d == depth
            ));
        }
    }

    #[test]
    fn an_entry_aligned_past_a_cache_line_is_refused() {
        #[derive(Clone, Copy)]
        #[repr(align(256))]
        struct OverAligned;
        let params = RingParams { depth: 1 };
        assert!(matches!(
            Ring::<OverAligned>::footprint(&params),
            Err(LinkError::EntryTooAligned(256))
        ));
    }

    #[test]
    fn memory_of_exactly_the_footprint_fits_and_one_byte_short_is_refused() {
        let params = RingParams { depth: 4 };
        let footprint = Ring::<u64>::footprint(&params).unwrap();
        let mut region = Region::map(footprint).unwrap();
        assert!(matches!(
            Ring::<u64>::new(&mut region.bytes_mut()[..footprint - 1], &params),
            Err(LinkError::Format(FormatError::TooSmall { needed, available }))
                if needed == footprint && available == footprint - 1
        ));
        let (mut producer, mut consumer) =
            Ring::<u64>::new(&mut region.bytes_mut()[..footprint], &params)
                .unwrap()
                .join();
        producer.push(5).unwrap();
        assert_eq!(consumer.pop(), Some(5));
    }

    #[test]
    fn memory_not_at_the_ring_alignment_is_refused() {
        let params = RingParams { depth: 4 };
        let mut region = Region::map(4096).unwrap();
        assert!(matches!(
            Ring::<u64>::new(&mut region.bytes_mut()[64..], &params),
            Err(LinkError::Format(FormatError::Misaligned { alignment, .. }))
                if alignment == Ring::<u64>::ALIGNMENT
        ));
    }

    #[test]
    fn new_formats_an_empty_ring_over_old_contents() {
        let params = RingParams { depth: 2 };
        let mut region = Region::map(4096).unwrap();
        region.bytes_mut().fill(0xFF);
        let (mut producer, mut consumer) = Ring::<u64>::new(region.bytes_mut(), &params)
            .unwrap()
            .join();
        assert_eq!(consumer.pop(), None);
        producer.push(1).unwrap();
        producer.push(2).unwrap();
        assert_eq!(producer.push(3), Err(3));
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
