//! Carving one caller-provided region into the byte buffers and typed tables the server
//! needs, and computing beforehand exactly how many bytes that takes.
//!
//! [`Footprint`] and [`Carver`] must be driven through the same steps in the same order:
//! the footprint is then exactly what the carver consumes, because both align every piece
//! the same way from a region that starts at a multiple of [`REGION_ALIGN`].

use std::{
    marker::PhantomData,
    mem::{align_of, size_of},
    ops::{Deref, DerefMut},
    ptr::{self, NonNull},
};

/// Largest alignment a piece may ask for. A region handed to [`Carver::new`] starts at a
/// multiple of it, so padding inside the region does not depend on where it was allocated.
pub(crate) const REGION_ALIGN: usize = 64;

/// The bytes a sequence of [`Carver`] reservations takes, computed without any memory.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Footprint {
    bytes: usize,
}

impl Footprint {
    /// An empty footprint.
    pub(crate) const fn new() -> Self {
        Self { bytes: 0 }
    }

    /// Adds the bytes [`Carver::bytes`]`(len, align)` takes, padding included.
    ///
    /// # Arguments
    ///
    /// * `len` - Bytes reserved.
    /// * `align` - A power of two, at most [`REGION_ALIGN`].
    ///
    /// # Returns
    ///
    /// The footprint grown by the reservation.
    ///
    /// # Panics
    ///
    /// Panics if `align` is invalid or the total overflows `usize`.
    pub(crate) const fn bytes(self, len: usize, align: usize) -> Self {
        assert!(
            align.is_power_of_two() && align <= REGION_ALIGN,
            "invalid alignment"
        );
        let start = align_up(self.bytes, align);
        match start.checked_add(len) {
            Some(bytes) => Self { bytes },
            None => panic!("footprint overflows usize"),
        }
    }

    /// Adds the bytes [`Carver::slice`]`::<T>(count, ..)` takes.
    ///
    /// # Arguments
    ///
    /// * `count` - Number of `T` elements.
    ///
    /// # Returns
    ///
    /// The footprint grown by the table.
    ///
    /// # Panics
    ///
    /// Panics if `T` needs more than [`REGION_ALIGN`] alignment or the total overflows.
    pub(crate) const fn slice<T>(self, count: usize) -> Self {
        match size_of::<T>().checked_mul(count) {
            Some(len) => self.bytes(len, align_of::<T>()),
            None => panic!("footprint overflows usize"),
        }
    }

    /// The total in bytes.
    pub(crate) const fn total(self) -> usize {
        self.bytes
    }
}

/// Rounds `value` up to a multiple of `align`, a power of two.
///
/// # Arguments
///
/// * `value` - The offset to round.
/// * `align` - A power of two.
///
/// # Returns
///
/// The smallest multiple of `align` that is at least `value`.
///
/// # Panics
///
/// Panics if the result overflows `usize`.
const fn align_up(value: usize, align: usize) -> usize {
    match value.checked_add(align - 1) {
        Some(sum) => sum & !(align - 1),
        None => panic!("footprint overflows usize"),
    }
}

/// Hands out consecutive, aligned pieces of one region.
///
/// # Examples
///
/// ```ignore
/// let mut carver = Carver::new(region);
/// let buffers = carver.bytes(4096, 64);
/// let table = carver.slice(16, |index| index as u32);
/// ```
pub(crate) struct Carver<'a> {
    remaining: &'a mut [u8],
}

impl<'a> Carver<'a> {
    /// Starts carving `region`.
    ///
    /// # Arguments
    ///
    /// * `region` - Memory starting at a multiple of [`REGION_ALIGN`].
    ///
    /// # Returns
    ///
    /// A carver over all of `region`.
    ///
    /// # Panics
    ///
    /// Panics if `region` is misaligned; callers check it first.
    pub(crate) fn new(region: &'a mut [u8]) -> Self {
        assert!(
            region.as_ptr().addr().is_multiple_of(REGION_ALIGN),
            "region must start at a multiple of {REGION_ALIGN}"
        );
        Self { remaining: region }
    }

    /// Reserves `len` bytes starting at a multiple of `align`.
    ///
    /// # Arguments
    ///
    /// * `len` - Bytes to reserve.
    /// * `align` - A power of two, at most [`REGION_ALIGN`].
    ///
    /// # Returns
    ///
    /// The reserved bytes, with whatever contents the region had.
    ///
    /// # Panics
    ///
    /// Panics if the piece does not fit, which means the region is smaller than the
    /// [`Footprint`] of the same steps: callers check the size first.
    pub(crate) fn bytes(&mut self, len: usize, align: usize) -> &'a mut [u8] {
        assert!(
            align.is_power_of_two() && align <= REGION_ALIGN,
            "invalid alignment"
        );
        // Bytes from the current position to the next multiple of `align`.
        let padding = self.remaining.as_ptr().addr().wrapping_neg() & (align - 1);
        let needed = padding
            .checked_add(len)
            .expect("piece size overflows usize");
        assert!(
            needed <= self.remaining.len(),
            "piece of {needed} bytes does not fit in the {} left",
            self.remaining.len()
        );
        let remaining = std::mem::take(&mut self.remaining);
        let (_padding, rest) = remaining.split_at_mut(padding);
        let (piece, rest) = rest.split_at_mut(len);
        self.remaining = rest;
        piece
    }

    /// Reserves a table of `count` values of `T`, each built by `init` from its index.
    ///
    /// # Arguments
    ///
    /// * `count` - Number of elements.
    /// * `init` - Called once per index, in order, to build each element.
    ///
    /// # Returns
    ///
    /// The table. Dropping it drops the elements; the memory stays the region's.
    ///
    /// # Panics
    ///
    /// Panics as [`Carver::bytes`] does, or if `T` needs more than [`REGION_ALIGN`]
    /// alignment. If `init` panics, the elements built so far are leaked, not dropped.
    pub(crate) fn slice<T>(
        &mut self,
        count: usize,
        mut init: impl FnMut(usize) -> T,
    ) -> Placed<'a, T> {
        let len = size_of::<T>()
            .checked_mul(count)
            .expect("table size overflows usize");
        let bytes = self.bytes(len, align_of::<T>());
        let first = bytes.as_mut_ptr().cast::<T>();
        for index in 0..count {
            // SAFETY: `bytes` is exclusively ours for 'a, starts at a multiple of
            // `align_of::<T>()` and holds `count * size_of::<T>()` bytes, so element `index`
            // is in bounds and aligned. Nothing was there to drop: `write` does not read it.
            unsafe { first.add(index).write(init(index)) };
        }
        let elements = ptr::slice_from_raw_parts_mut(first, count);
        Placed {
            // SAFETY: `first` comes from a slice, so it is not null.
            elements: unsafe { NonNull::new_unchecked(elements) },
            region: PhantomData,
        }
    }

    /// Bytes not reserved yet.
    pub(crate) const fn remaining_len(&self) -> usize {
        self.remaining.len()
    }
}

/// A table of `T` built inside a region by [`Carver::slice`]. Owns the elements, borrows the
/// memory.
pub(crate) struct Placed<'a, T> {
    /// All elements initialized; exclusively ours for 'a.
    elements: NonNull<[T]>,
    region: PhantomData<&'a mut [T]>,
}

// SAFETY: `Placed` owns its elements like a `Box<[T]>` does, in memory borrowed exclusively.
unsafe impl<T: Send> Send for Placed<'_, T> {}
// SAFETY: as above; shared access only hands out `&[T]`.
unsafe impl<T: Sync> Sync for Placed<'_, T> {}

impl<T> Deref for Placed<'_, T> {
    type Target = [T];

    fn deref(&self) -> &[T] {
        // SAFETY: the elements are initialized and borrowed through `self`.
        unsafe { self.elements.as_ref() }
    }
}

impl<T> DerefMut for Placed<'_, T> {
    fn deref_mut(&mut self) -> &mut [T] {
        // SAFETY: the elements are initialized and exclusively borrowed through `self`.
        unsafe { self.elements.as_mut() }
    }
}

impl<T> Drop for Placed<'_, T> {
    fn drop(&mut self) {
        // SAFETY: the elements are initialized, owned by `self`, and never used again.
        unsafe { ptr::drop_in_place(self.elements.as_ptr()) };
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use {super::*, std::cell::Cell};

    /// A `len`-byte region starting at a multiple of [`REGION_ALIGN`], leaked for the test.
    pub(crate) fn aligned_region(len: usize) -> &'static mut [u8] {
        let memory = vec![0u8; len + REGION_ALIGN].leak();
        let offset = memory.as_ptr().align_offset(REGION_ALIGN);
        &mut memory[offset..offset + len]
    }

    #[repr(align(32))]
    struct Aligned32(#[allow(dead_code)] u8);

    #[test]
    fn footprint_pads_each_piece_to_its_alignment() {
        let footprint = Footprint::new().bytes(3, 1).bytes(8, 8).slice::<u32>(2);
        // 3 bytes, pad to 8, 8 bytes (16), 2 x u32 (24).
        assert_eq!(footprint.total(), 24);
    }

    #[test]
    fn carver_consumes_exactly_the_footprint() {
        let footprint = Footprint::new()
            .bytes(5, 1)
            .slice::<u64>(3)
            .bytes(100, 64)
            .slice::<Aligned32>(2)
            .slice::<u8>(1);
        let region = aligned_region(footprint.total());
        let mut carver = Carver::new(region);
        let _ = carver.bytes(5, 1);
        let _ = carver.slice(3, |index| index as u64);
        let _ = carver.bytes(100, 64);
        let _ = carver.slice(2, |_| Aligned32(0));
        let _ = carver.slice(1, |_| 0u8);
        assert_eq!(carver.remaining_len(), 0);
    }

    #[test]
    fn pieces_are_aligned_and_disjoint() {
        let region = aligned_region(1024);
        let start = region.as_ptr().addr();
        let mut carver = Carver::new(region);
        let first = carver.bytes(3, 1);
        let second = carver.bytes(10, 64);
        assert_eq!(first.as_ptr().addr(), start);
        assert_eq!(second.as_ptr().addr(), start + 64);
        let table = carver.slice(4, |index| index as u64);
        assert!(table.as_ptr().addr().is_multiple_of(align_of::<u64>()));
        assert!(table.as_ptr().addr() >= second.as_ptr().addr() + 10);
    }

    #[test]
    fn slice_builds_elements_from_their_index() {
        let mut carver = Carver::new(aligned_region(64));
        let mut table = carver.slice(4, |index| index as u16 * 10);
        assert_eq!(&*table, &[0, 10, 20, 30]);
        table[1] = 7;
        assert_eq!(table[1], 7);
    }

    #[test]
    fn dropping_a_table_drops_every_element_once() {
        thread_local!(static DROPS: Cell<usize> = const { Cell::new(0) });
        struct Counted;
        impl Drop for Counted {
            fn drop(&mut self) {
                DROPS.with(|drops| drops.set(drops.get() + 1));
            }
        }
        let mut carver = Carver::new(aligned_region(64));
        let table = carver.slice(5, |_| Counted);
        assert_eq!(DROPS.with(Cell::get), 0);
        drop(table);
        assert_eq!(DROPS.with(Cell::get), 5);
    }

    #[test]
    fn empty_tables_and_zero_sized_types_take_no_bytes() {
        let mut carver = Carver::new(aligned_region(0));
        assert!(carver.slice(0, |_| 0u64).is_empty());
        assert_eq!(carver.slice(3, |_| ()).len(), 3);
        assert_eq!(carver.bytes(0, 1).len(), 0);
        assert_eq!(Footprint::new().slice::<()>(1000).total(), 0);
    }

    #[test]
    #[should_panic(expected = "does not fit")]
    fn piece_larger_than_the_region_panics() {
        let mut carver = Carver::new(aligned_region(16));
        let _ = carver.bytes(17, 1);
    }

    #[test]
    #[should_panic(expected = "does not fit")]
    fn padding_counts_toward_the_fit() {
        let mut carver = Carver::new(aligned_region(64));
        let _ = carver.bytes(1, 1);
        // 63 bytes left, but padding to 64 takes all of them.
        let _ = carver.bytes(1, 64);
    }

    #[test]
    #[should_panic(expected = "must start at a multiple")]
    fn misaligned_region_panics() {
        let region = aligned_region(65);
        let _ = Carver::new(&mut region[1..]);
    }

    #[test]
    #[should_panic(expected = "invalid alignment")]
    fn alignment_above_the_region_alignment_panics() {
        let _ = Footprint::new().bytes(1, REGION_ALIGN * 2);
    }

    #[test]
    #[should_panic(expected = "invalid alignment")]
    fn alignment_that_is_not_a_power_of_two_panics() {
        let mut carver = Carver::new(aligned_region(64));
        let _ = carver.bytes(1, 3);
    }

    #[test]
    #[should_panic(expected = "overflows")]
    fn footprint_overflow_panics() {
        let _ = Footprint::new().bytes(usize::MAX, 1).bytes(1, 2);
    }

    #[test]
    #[should_panic(expected = "overflows")]
    fn table_size_overflow_panics() {
        let _ = Footprint::new().slice::<u64>(usize::MAX);
    }
}
