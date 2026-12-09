//! Laying the server's buffers and tables out in one caller-provided region, and computing
//! beforehand exactly how many bytes that takes.
//!
//! A [`Layout`] places objects one after another and gives each its [`Placement`] (offset
//! and size); a [`Formatter`] then hands out the bytes of those placements, in the order
//! they were made. Every placement is aligned from a region that starts at a multiple of
//! [`MAX_ALIGNMENT`], so the formatter needs nothing but the placements.

use std::{
    marker::PhantomData,
    mem::{align_of, size_of},
    ops::{Deref, DerefMut},
    ptr::{self, NonNull},
};

/// Largest alignment an object may ask for. A region handed to [`Formatter::new`] starts at a
/// multiple of it, so padding inside the region does not depend on where it was allocated.
pub(crate) const MAX_ALIGNMENT: usize = 64;

/// One object's place in a region: its offset from the region's start and its size.
///
/// Made by [`Layout::place`]; turned into bytes by [`Formatter::bytes`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Placement {
    /// Bytes from the region's start to the object's first byte.
    pub(crate) offset: usize,
    /// The object's footprint in bytes.
    pub(crate) size: usize,
}

/// The placement of an array of `count` values of `T`, made by [`Layout::place_array`] and
/// formatted by [`Formatter::array`]. The element type travels with it, so the array is
/// formatted as the type it was placed for.
#[derive(Debug)]
pub(crate) struct ArrayPlacement<T> {
    placement: Placement,
    count: usize,
    element: PhantomData<fn() -> T>,
}

impl<T> ArrayPlacement<T> {
    /// The array's offset and size in the region.
    #[cfg(test)]
    pub(crate) const fn placement(&self) -> Placement {
        self.placement
    }
}

// Derived `Clone`/`Copy` would require `T: Copy`; the placement holds no `T`.
impl<T> Clone for ArrayPlacement<T> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<T> Copy for ArrayPlacement<T> {}

/// Places objects one after another, each at its alignment, and keeps the footprint;
/// computed without any memory.
///
/// # Examples
///
/// ```ignore
/// let mut layout = Layout::new();
/// let buffers = layout.place(64, 4096);
/// let table = layout.place_array::<u32>(16);
/// let region = allocate_region(layout.footprint(), MAX_ALIGNMENT);
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Layout {
    footprint: usize,
}

impl Layout {
    /// An empty layout: nothing placed yet.
    pub(crate) const fn new() -> Self {
        Self { footprint: 0 }
    }

    /// Places one object: the next offset at `alignment`, `size` bytes long.
    ///
    /// Call it once per object, in the order the objects will be formatted.
    ///
    /// # Arguments
    ///
    /// * `alignment` - A power of two, at most [`MAX_ALIGNMENT`].
    /// * `size` - The object's footprint in bytes; 0 takes no room.
    ///
    /// # Returns
    ///
    /// The object's [`Placement`]. The layout's footprint moves to its end.
    ///
    /// # Panics
    ///
    /// Panics if `alignment` is invalid or the footprint overflows `usize`.
    pub(crate) const fn place(&mut self, alignment: usize, size: usize) -> Placement {
        assert!(
            alignment.is_power_of_two() && alignment <= MAX_ALIGNMENT,
            "invalid alignment"
        );
        let offset = align_up(self.footprint, alignment);
        match offset.checked_add(size) {
            Some(footprint) => self.footprint = footprint,
            None => panic!("footprint overflows usize"),
        }
        Placement { offset, size }
    }

    /// Places an array of `count` values of `T`.
    ///
    /// # Arguments
    ///
    /// * `count` - Number of `T` elements.
    ///
    /// # Returns
    ///
    /// The array's [`ArrayPlacement`], at `align_of::<T>()`.
    ///
    /// # Panics
    ///
    /// Panics if `T` needs more than [`MAX_ALIGNMENT`] alignment or the footprint overflows.
    pub(crate) const fn place_array<T>(&mut self, count: usize) -> ArrayPlacement<T> {
        let size = match size_of::<T>().checked_mul(count) {
            Some(size) => size,
            None => panic!("footprint overflows usize"),
        };
        ArrayPlacement {
            placement: self.place(align_of::<T>(), size),
            count,
            element: PhantomData,
        }
    }

    /// The bytes every object placed so far needs, from the region's start.
    pub(crate) const fn footprint(self) -> usize {
        self.footprint
    }
}

/// Rounds `value` up to a multiple of `alignment`, a power of two.
///
/// # Arguments
///
/// * `value` - The offset to round.
/// * `alignment` - A power of two.
///
/// # Returns
///
/// The smallest multiple of `alignment` that is at least `value`.
///
/// # Panics
///
/// Panics if the result overflows `usize`.
const fn align_up(value: usize, alignment: usize) -> usize {
    match value.checked_add(alignment - 1) {
        Some(sum) => sum & !(alignment - 1),
        None => panic!("footprint overflows usize"),
    }
}

/// Hands out the bytes of each [`Placement`] of one [`Layout`], in placement order.
///
/// Each object is formatted in the bytes it is given; placements never overlap, so the
/// borrows can live side by side.
///
/// # Examples
///
/// ```ignore
/// let mut formatter = Formatter::new(region, &layout);
/// let buffers = formatter.bytes(buffers_placement);
/// let table = formatter.array(table_placement, |index| index as u32);
/// ```
pub(crate) struct Formatter<'a> {
    /// The region's bytes from `offset` on.
    rest: &'a mut [u8],
    /// Offset in the region of `rest`'s first byte: the end of the last placement taken.
    offset: usize,
}

impl<'a> Formatter<'a> {
    /// Starts handing out `region` for the placements of `layout`.
    ///
    /// # Arguments
    ///
    /// * `region` - At least [`Layout::footprint`] bytes, starting at a multiple of
    ///   [`MAX_ALIGNMENT`].
    /// * `layout` - The layout whose placements will be asked for.
    ///
    /// # Returns
    ///
    /// A formatter positioned at the region's start.
    ///
    /// # Panics
    ///
    /// Panics if `region` is misaligned or shorter than the footprint; callers check both
    /// first.
    pub(crate) fn new(region: &'a mut [u8], layout: &Layout) -> Self {
        assert!(
            region.as_ptr().addr().is_multiple_of(MAX_ALIGNMENT),
            "region must start at a multiple of {MAX_ALIGNMENT}"
        );
        assert!(
            region.len() >= layout.footprint(),
            "region of {} bytes is shorter than the footprint of {}",
            region.len(),
            layout.footprint()
        );
        Self {
            rest: region,
            offset: 0,
        }
    }

    /// Takes the bytes of `placement`, skipping any padding before it.
    ///
    /// # Arguments
    ///
    /// * `placement` - From the formatter's [`Layout`], at or past the end of the previous
    ///   placement taken.
    ///
    /// # Returns
    ///
    /// Exactly `placement.size` bytes, holding whatever the region held.
    ///
    /// # Panics
    ///
    /// Panics if `placement` starts before the previous one's end, or ends past the region:
    /// both mean it did not come from this formatter's layout, in order.
    pub(crate) fn bytes(&mut self, placement: Placement) -> &'a mut [u8] {
        assert!(
            placement.offset >= self.offset,
            "placement at {} taken after one ending at {}",
            placement.offset,
            self.offset
        );
        let padding = placement.offset - self.offset;
        let end = padding
            .checked_add(placement.size)
            .expect("placement end overflows usize");
        assert!(
            end <= self.rest.len(),
            "placement at {} of {} bytes does not fit in the region",
            placement.offset,
            placement.size
        );
        let rest = std::mem::take(&mut self.rest);
        let (_padding, rest) = rest.split_at_mut(padding);
        let (object, rest) = rest.split_at_mut(placement.size);
        self.rest = rest;
        self.offset = placement.offset + placement.size;
        object
    }

    /// Takes the bytes of `placement` as an array of `T`, each element built by `init` from
    /// its index.
    ///
    /// # Arguments
    ///
    /// * `placement` - From [`Layout::place_array`]`::<T>` on the formatter's layout, at or
    ///   past the end of the previous placement taken.
    /// * `init` - Called once per index, in order, to build each element.
    ///
    /// # Returns
    ///
    /// The array as a [`Table`]. Dropping it drops the elements; the memory stays the
    /// region's.
    ///
    /// # Panics
    ///
    /// Panics as [`Formatter::bytes`] does. If `init` panics, the elements built so far are
    /// leaked, not dropped.
    pub(crate) fn array<T>(
        &mut self,
        placement: ArrayPlacement<T>,
        mut init: impl FnMut(usize) -> T,
    ) -> Table<'a, T> {
        let bytes = self.bytes(placement.placement);
        let first = bytes.as_mut_ptr().cast::<T>();
        for index in 0..placement.count {
            // SAFETY: `bytes` is exclusively ours for 'a and holds `count * size_of::<T>()`
            // bytes; its offset is a multiple of `align_of::<T>()` (`place_array`) in a
            // region aligned to `MAX_ALIGNMENT` (`new`), so element `index` is in bounds and
            // aligned. Nothing was there to drop: `write` does not read it.
            unsafe { first.add(index).write(init(index)) };
        }
        let elements = ptr::slice_from_raw_parts_mut(first, placement.count);
        Table {
            // SAFETY: `first` comes from a slice, so it is not null.
            elements: unsafe { NonNull::new_unchecked(elements) },
            region: PhantomData,
        }
    }
}

/// An array of `T` formatted inside a region by [`Formatter::array`]. Owns the elements,
/// borrows the memory.
pub(crate) struct Table<'a, T> {
    /// All elements initialized; exclusively ours for 'a.
    elements: NonNull<[T]>,
    region: PhantomData<&'a mut [T]>,
}

// SAFETY: `Table` owns its elements like a `Box<[T]>` does, in memory borrowed exclusively.
unsafe impl<T: Send> Send for Table<'_, T> {}
// SAFETY: as above; shared access only hands out `&[T]`.
unsafe impl<T: Sync> Sync for Table<'_, T> {}

impl<T> Deref for Table<'_, T> {
    type Target = [T];

    fn deref(&self) -> &[T] {
        // SAFETY: the elements are initialized and borrowed through `self`.
        unsafe { self.elements.as_ref() }
    }
}

impl<T> DerefMut for Table<'_, T> {
    fn deref_mut(&mut self) -> &mut [T] {
        // SAFETY: the elements are initialized and exclusively borrowed through `self`.
        unsafe { self.elements.as_mut() }
    }
}

impl<T> Drop for Table<'_, T> {
    fn drop(&mut self) {
        // SAFETY: the elements are initialized, owned by `self`, and never used again.
        unsafe { ptr::drop_in_place(self.elements.as_ptr()) };
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use {super::*, std::cell::Cell};

    /// A `len`-byte region starting at a multiple of [`MAX_ALIGNMENT`], leaked for the test.
    pub(crate) fn aligned_region(len: usize) -> &'static mut [u8] {
        let memory = vec![0u8; len + MAX_ALIGNMENT].leak();
        let offset = memory.as_ptr().align_offset(MAX_ALIGNMENT);
        &mut memory[offset..offset + len]
    }

    #[repr(align(32))]
    struct Aligned32(#[allow(dead_code)] u8);

    #[test]
    fn place_pads_each_object_to_its_alignment() {
        let mut layout = Layout::new();
        let a = layout.place(1, 3);
        let b = layout.place(8, 8);
        let c = layout.place_array::<u32>(2);
        let d = layout.place(64, 1);
        assert_eq!(a, Placement { offset: 0, size: 3 });
        assert_eq!(b, Placement { offset: 8, size: 8 });
        assert_eq!(
            c.placement(),
            Placement {
                offset: 16,
                size: 8
            }
        );
        assert_eq!(
            d,
            Placement {
                offset: 64,
                size: 1
            }
        );
        assert_eq!(layout.footprint(), 65);
    }

    #[test]
    fn empty_objects_take_no_room() {
        let mut layout = Layout::new();
        layout.place(8, 0);
        let next = layout.place(8, 8);
        assert_eq!(next.offset, 0);
        assert_eq!(layout.footprint(), 8);
        assert_eq!(Layout::new().footprint(), 0);
    }

    #[test]
    fn formatter_hands_out_each_placement_at_its_offset() {
        let mut layout = Layout::new();
        let byte = layout.place(1, 5);
        let values = layout.place_array::<u64>(3);
        let line = layout.place(64, 100);
        let wide = layout.place_array::<Aligned32>(2);
        let last = layout.place_array::<u8>(1);
        let region = aligned_region(layout.footprint());
        let start = region.as_ptr().addr();
        let mut formatter = Formatter::new(region, &layout);
        assert_eq!(formatter.bytes(byte).as_ptr().addr(), start);
        let table = formatter.array(values, |index| index as u64);
        assert_eq!(table.as_ptr().addr(), start + values.placement().offset);
        assert_eq!(&*table, &[0, 1, 2]);
        let line_bytes = formatter.bytes(line);
        assert_eq!(line_bytes.as_ptr().addr(), start + line.offset);
        assert!(line_bytes.as_ptr().addr().is_multiple_of(64));
        assert_eq!(line_bytes.len(), 100);
        let wide_table = formatter.array(wide, |_| Aligned32(0));
        assert!(wide_table.as_ptr().addr().is_multiple_of(32));
        let last_table = formatter.array(last, |_| 7u8);
        assert_eq!(
            last_table.as_ptr().addr() + 1,
            start + layout.footprint(),
            "the last placement ends at the footprint"
        );
    }

    #[test]
    fn placements_may_be_skipped() {
        let mut layout = Layout::new();
        let _skipped = layout.place(8, 8);
        let kept = layout.place(8, 8);
        let region = aligned_region(layout.footprint());
        let start = region.as_ptr().addr();
        let mut formatter = Formatter::new(region, &layout);
        assert_eq!(formatter.bytes(kept).as_ptr().addr(), start + 8);
    }

    #[test]
    fn array_builds_elements_from_their_index() {
        let mut layout = Layout::new();
        let placement = layout.place_array::<u16>(4);
        let mut formatter = Formatter::new(aligned_region(layout.footprint()), &layout);
        let mut table = formatter.array(placement, |index| index as u16 * 10);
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
        let mut layout = Layout::new();
        let placement = layout.place_array::<Counted>(5);
        let mut formatter = Formatter::new(aligned_region(64), &layout);
        let table = formatter.array(placement, |_| Counted);
        assert_eq!(DROPS.with(Cell::get), 0);
        drop(table);
        assert_eq!(DROPS.with(Cell::get), 5);
    }

    #[test]
    fn empty_arrays_and_zero_sized_types_take_no_bytes() {
        let mut layout = Layout::new();
        let empty = layout.place_array::<u64>(0);
        let units = layout.place_array::<()>(3);
        let nothing = layout.place(1, 0);
        assert_eq!(layout.footprint(), 0);
        let mut formatter = Formatter::new(aligned_region(0), &layout);
        assert!(formatter.array(empty, |_| 0u64).is_empty());
        assert_eq!(formatter.array(units, |_| ()).len(), 3);
        assert_eq!(formatter.bytes(nothing).len(), 0);
    }

    #[test]
    #[should_panic(expected = "taken after one ending at")]
    fn placement_taken_out_of_order_panics() {
        let mut layout = Layout::new();
        let first = layout.place(8, 8);
        let second = layout.place(8, 8);
        let mut formatter = Formatter::new(aligned_region(layout.footprint()), &layout);
        let _ = formatter.bytes(second);
        let _ = formatter.bytes(first);
    }

    #[test]
    #[should_panic(expected = "taken after one ending at")]
    fn placement_taken_twice_panics() {
        let mut layout = Layout::new();
        let only = layout.place(8, 8);
        let mut formatter = Formatter::new(aligned_region(layout.footprint()), &layout);
        let _ = formatter.bytes(only);
        let _ = formatter.bytes(only);
    }

    #[test]
    #[should_panic(expected = "does not fit in the region")]
    fn placement_from_a_bigger_layout_panics() {
        let small = Layout::new();
        let mut big = Layout::new();
        let placement = big.place(1, 17);
        let mut formatter = Formatter::new(aligned_region(16), &small);
        let _ = formatter.bytes(placement);
    }

    #[test]
    #[should_panic(expected = "shorter than the footprint")]
    fn region_shorter_than_the_footprint_panics() {
        let mut layout = Layout::new();
        layout.place(64, 100);
        let _ = Formatter::new(aligned_region(99), &layout);
    }

    #[test]
    fn region_of_exactly_the_footprint_is_accepted() {
        let mut layout = Layout::new();
        let only = layout.place(64, 100);
        let mut formatter = Formatter::new(aligned_region(100), &layout);
        assert_eq!(formatter.bytes(only).len(), 100);
    }

    #[test]
    #[should_panic(expected = "must start at a multiple")]
    fn misaligned_region_panics() {
        let region = aligned_region(65);
        let _ = Formatter::new(&mut region[1..], &Layout::new());
    }

    #[test]
    #[should_panic(expected = "invalid alignment")]
    fn alignment_above_the_max_alignment_panics() {
        let _ = Layout::new().place(MAX_ALIGNMENT * 2, 1);
    }

    #[test]
    #[should_panic(expected = "invalid alignment")]
    fn alignment_that_is_not_a_power_of_two_panics() {
        let _ = Layout::new().place(3, 1);
    }

    #[test]
    #[should_panic(expected = "invalid alignment")]
    fn zero_alignment_panics() {
        let _ = Layout::new().place(0, 1);
    }

    #[test]
    #[should_panic(expected = "overflows")]
    fn footprint_overflow_panics() {
        let mut layout = Layout::new();
        layout.place(1, usize::MAX);
        layout.place(2, 1);
    }

    #[test]
    #[should_panic(expected = "overflows")]
    fn array_size_overflow_panics() {
        let _ = Layout::new().place_array::<u64>(usize::MAX);
    }
}
