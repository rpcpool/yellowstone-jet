//! Where each object goes, worked out before any memory exists, and how the region's bytes
//! are then handed to each object in that same order.
//!
//! A [`Layout`] places objects one after another: [`Layout::place`] gives each its
//! [`Placement`] (offset and size) from its alignment and footprint, and the layout keeps
//! the [`Layout::footprint`] so far and the [`Layout::max_align`] the region must start at.
//! Nothing is allocated; the result is plain numbers.
//!
//! Once a region exists, a [`Formatter`] splits it at those placements into disjoint
//! `&mut` bytes ([`Formatter::bytes`]) or initialized arrays ([`Formatter::array`]), which
//! each object's `new` formats. Rust can't hand out several `&mut` into one slice by
//! offset, so the formatter walks the placements in the order they were made.
//!
//! ```
//! use jet2::mem::{layout::{Formatter, Layout}, region::Region};
//!
//! let mut layout = Layout::default();
//! let counters = layout.place_array::<u64>(16)?;
//! let scratch = layout.place(64, 100)?;
//! let mut region = Region::map(layout.footprint())?;
//!
//! let mut formatter = Formatter::new(region.bytes_mut(), &layout)?;
//! let counters: &mut [u64] = formatter.array(counters, 0)?;
//! let scratch: &mut [u8] = formatter.bytes(scratch)?;
//! assert_eq!((counters.len(), scratch.len()), (16, 100));
//! # Ok::<(), Box<dyn std::error::Error>>(())
//! ```

use std::mem::{align_of, size_of};

/// Why an object could not be placed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum LayoutError {
    /// The alignment asked for is 0 or not a power of two.
    #[error("alignment {0} is not a power of two")]
    BadAlignment(usize),
    /// The footprint overflows `usize`.
    #[error("the footprint overflows usize")]
    Overflow,
}

/// Why a [`Formatter`] refused memory or a placement.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum FormatError {
    /// The memory, or an array in it, does not start at a multiple of `alignment`.
    #[error("address {address:#x} is not aligned to {alignment}")]
    Misaligned {
        /// The address that is misaligned.
        address: usize,
        /// The alignment it needs.
        alignment: usize,
    },
    /// The memory is shorter than the layout's footprint, or than a placement's end.
    #[error("memory has {available} bytes, {needed} are needed")]
    TooSmall {
        /// Bytes needed from the memory's start.
        needed: usize,
        /// The memory's length.
        available: usize,
    },
    /// A placement starts before the end of the one taken before it: placements must be
    /// formatted in the order the [`Layout`] made them.
    #[error("placement at offset {offset} comes before the previous one's end, {previous_end}")]
    OutOfOrder {
        /// The refused placement's offset.
        offset: usize,
        /// Where the previous placement ended.
        previous_end: usize,
    },
}

/// One object's place in a region: its offset from the region's start and its size.
///
/// Made by [`Layout::place`]; turned into bytes by [`Formatter::bytes`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Placement {
    /// Bytes from the region's start to the object's first byte.
    pub offset: usize,
    /// The object's footprint in bytes.
    pub size: usize,
}

/// Places objects one after another, each at its alignment, and keeps the total.
///
/// Every object reports its alignment and footprint; [`Layout::place`] gives it the next
/// offset at that alignment. The region must then be at least [`Layout::footprint`] bytes,
/// starting at a multiple of [`Layout::max_align`].
///
/// # Examples
///
/// ```ignore
/// let mut layout = Layout::default();
/// let link = layout.place(SlotLink::<TxMeta>::ALIGNMENT, SlotLink::<TxMeta>::footprint(&params)?)?;
/// let tables = layout.place(SenderTables::ALIGNMENT, SenderTables::footprint(&sender)?)?;
/// let region = Region::map(layout.footprint())?;
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Layout {
    /// Bytes from the region's start to the end of the last object placed.
    footprint: usize,
    /// The largest alignment asked for; at least 1.
    max_align: usize,
}

impl Default for Layout {
    /// An empty layout: footprint 0, alignment 1.
    fn default() -> Self {
        Self::new()
    }
}

impl Layout {
    /// An empty layout: nothing placed yet.
    ///
    /// # Returns
    ///
    /// A layout with a footprint of 0 and a [`Layout::max_align`] of 1.
    pub const fn new() -> Self {
        Self {
            footprint: 0,
            max_align: 1,
        }
    }

    /// The bytes every object placed so far needs, from the region's start.
    ///
    /// # Returns
    ///
    /// The end of the last object placed; map at least this many bytes.
    pub const fn footprint(&self) -> usize {
        self.footprint
    }

    /// The largest alignment of any object placed so far.
    ///
    /// # Returns
    ///
    /// The alignment the region's start must meet; 1 for an empty layout.
    pub const fn max_align(&self) -> usize {
        self.max_align
    }

    /// Places one object: the next offset at `alignment`, `size` bytes long.
    ///
    /// Call it once per object, in the order the objects will be formatted.
    ///
    /// # Arguments
    ///
    /// * `alignment` - The object's alignment: a power of two.
    /// * `size` - The object's footprint in bytes; 0 takes no room.
    ///
    /// # Returns
    ///
    /// The object's [`Placement`]. The layout's footprint moves to its end.
    ///
    /// # Errors
    ///
    /// [`LayoutError::BadAlignment`] if `alignment` is 0 or not a power of two;
    /// [`LayoutError::Overflow`] if the footprint would overflow `usize`. The layout is left
    /// unchanged in both cases.
    pub const fn place(&mut self, alignment: usize, size: usize) -> Result<Placement, LayoutError> {
        if !alignment.is_power_of_two() {
            return Err(LayoutError::BadAlignment(alignment));
        }
        let Some(offset) = round_up(self.footprint, alignment) else {
            return Err(LayoutError::Overflow);
        };
        let Some(end) = offset.checked_add(size) else {
            return Err(LayoutError::Overflow);
        };
        self.footprint = end;
        if alignment > self.max_align {
            self.max_align = alignment;
        }
        Ok(Placement { offset, size })
    }

    /// Places an array of `len` values of `T`, at `T`'s alignment.
    ///
    /// # Arguments
    ///
    /// * `len` - Number of elements.
    ///
    /// # Returns
    ///
    /// The array's [`Placement`]: `len * size_of::<T>()` bytes. Format it with
    /// [`Formatter::array`]`::<T>`.
    ///
    /// # Errors
    ///
    /// [`LayoutError::Overflow`] if the array's size or the footprint would overflow
    /// `usize`.
    pub const fn place_array<T>(&mut self, len: usize) -> Result<Placement, LayoutError> {
        match size_of::<T>().checked_mul(len) {
            Some(size) => self.place(align_of::<T>(), size),
            None => Err(LayoutError::Overflow),
        }
    }
}

/// Rounds `value` up to a multiple of `alignment`.
///
/// # Arguments
///
/// * `value` - The offset to round.
/// * `alignment` - A power of two.
///
/// # Returns
///
/// The smallest multiple of `alignment` at least `value`, or `None` on overflow.
const fn round_up(value: usize, alignment: usize) -> Option<usize> {
    // `alignment` is a power of two, so `alignment - 1` is a mask of the low bits.
    match value.checked_add(alignment - 1) {
        Some(sum) => Some(sum & !(alignment - 1)),
        None => None,
    }
}

/// Hands out the bytes of each [`Placement`] of one [`Layout`], in placement order, as
/// disjoint `&mut` slices that live as long as the memory's borrow.
///
/// Each object's `new` formats the bytes it is given; the placements never overlap, so they can
/// go to different threads.
///
/// # Examples
///
/// ```ignore
/// let mut formatter = Formatter::new(region.bytes_mut(), &layout)?;
/// let link = SlotLink::<TxMeta>::new(formatter.bytes(link_placement)?, &params)?;
/// let dedup = formatter.array(dedup_placement, DedupBucket::EMPTY)?;
/// ```
pub struct Formatter<'a> {
    /// The memory not handed out yet.
    rest: &'a mut [u8],
    /// Offset of `rest`'s first byte from the memory's start: the end of the last
    /// placement handed out.
    offset: usize,
}

impl<'a> Formatter<'a> {
    /// Starts handing out `mem` for the placements of `layout`.
    ///
    /// # Arguments
    ///
    /// * `mem` - At least [`Layout::footprint`] bytes, starting at a multiple of
    ///   [`Layout::max_align`]. Its contents do not matter.
    /// * `layout` - The layout whose placements will be asked for.
    ///
    /// # Returns
    ///
    /// A formatter at the memory's start.
    ///
    /// # Errors
    ///
    /// [`FormatError::Misaligned`] if `mem` does not start at a multiple of
    /// [`Layout::max_align`]; [`FormatError::TooSmall`] if it is shorter than
    /// [`Layout::footprint`].
    pub fn new(mem: &'a mut [u8], layout: &Layout) -> Result<Self, FormatError> {
        let address = mem.as_ptr().addr();
        if !address.is_multiple_of(layout.max_align) {
            return Err(FormatError::Misaligned {
                address,
                alignment: layout.max_align,
            });
        }
        if mem.len() < layout.footprint {
            return Err(FormatError::TooSmall {
                needed: layout.footprint,
                available: mem.len(),
            });
        }
        Ok(Self {
            rest: mem,
            offset: 0,
        })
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
    /// Exactly `placement.size` bytes, holding whatever the memory held.
    ///
    /// # Errors
    ///
    /// [`FormatError::OutOfOrder`] if `placement` starts before the previous one's end;
    /// [`FormatError::TooSmall`] if it ends past the memory. Nothing is handed out in
    /// either case.
    pub fn bytes(&mut self, placement: Placement) -> Result<&'a mut [u8], FormatError> {
        let padding = self.padding_before(placement)?;
        let rest = std::mem::take(&mut self.rest);
        let (_padding, rest) = rest.split_at_mut(padding);
        let (object, rest) = rest.split_at_mut(placement.size);
        self.rest = rest;
        self.offset = placement.offset + placement.size;
        Ok(object)
    }

    /// Takes the bytes of `placement` as an array of `T`, every element set to `init`.
    ///
    /// # Arguments
    ///
    /// * `placement` - From [`Layout::place_array`]`::<T>` on the formatter's layout, at or
    ///   past the end of the previous placement taken.
    /// * `init` - The value every element starts as.
    ///
    /// # Returns
    ///
    /// `placement.size / size_of::<T>()` elements, initialized.
    ///
    /// # Errors
    ///
    /// As [`Formatter::bytes`], plus [`FormatError::Misaligned`] if the placement's address
    /// is not a multiple of `align_of::<T>()`. Nothing is handed out on an error.
    ///
    /// # Panics
    ///
    /// Panics if `placement.size` is not a multiple of `size_of::<T>()`: a placement made
    /// for another type. Fails to compile for a zero-sized `T`.
    pub fn array<T: Copy>(
        &mut self,
        placement: Placement,
        init: T,
    ) -> Result<&'a mut [T], FormatError> {
        const { assert!(size_of::<T>() > 0, "a zero-sized array has no placement") };
        assert!(
            placement.size.is_multiple_of(size_of::<T>()),
            "a placement of {} bytes is not an array of {}-byte elements",
            placement.size,
            size_of::<T>()
        );
        let padding = self.padding_before(placement)?;
        let address = self.rest.as_ptr().addr() + padding;
        if !address.is_multiple_of(align_of::<T>()) {
            return Err(FormatError::Misaligned {
                address,
                alignment: align_of::<T>(),
            });
        }
        let len = placement.size / size_of::<T>();
        let first = self.bytes(placement)?.as_mut_ptr().cast::<T>();
        for element_index in 0..len {
            // SAFETY: the object's bytes hold `len` elements of `T` and start at `align_of::<T>()`
            // (checked above); writing never reads the old bytes, and `T: Copy` has no drop.
            unsafe { first.add(element_index).write(init) };
        }
        // SAFETY: every element was just initialized, and the object's exclusive borrow for
        // `'a` moves into the returned slice.
        Ok(unsafe { std::slice::from_raw_parts_mut(first, len) })
    }

    /// Checks that `placement` can be taken next.
    ///
    /// # Arguments
    ///
    /// * `placement` - The placement about to be taken.
    ///
    /// # Returns
    ///
    /// The padding bytes between the previous placement's end and `placement`'s start.
    ///
    /// # Errors
    ///
    /// As [`Formatter::bytes`].
    const fn padding_before(&self, placement: Placement) -> Result<usize, FormatError> {
        if placement.offset < self.offset {
            return Err(FormatError::OutOfOrder {
                offset: placement.offset,
                previous_end: self.offset,
            });
        }
        let available = self.offset + self.rest.len();
        // A placement from another layout may overflow; report it as past the end.
        let needed = placement.offset.saturating_add(placement.size);
        if needed > available {
            return Err(FormatError::TooSmall { needed, available });
        }
        Ok(placement.offset - self.offset)
    }
}

#[cfg(test)]
mod tests {
    use {super::*, crate::mem::region::Region};

    #[test]
    fn place_aligns_each_object_and_never_overlaps() {
        let mut layout = Layout::default();
        let a = layout.place(8, 3).unwrap();
        let b = layout.place(64, 10).unwrap();
        let c = layout.place(4096, 1).unwrap();
        assert_eq!(a, Placement { offset: 0, size: 3 });
        assert_eq!(
            b,
            Placement {
                offset: 64,
                size: 10
            }
        );
        assert_eq!(
            c,
            Placement {
                offset: 4096,
                size: 1
            }
        );
        assert_eq!(layout.footprint(), 4097);
        assert_eq!(layout.max_align(), 4096);
    }

    #[test]
    fn an_empty_layout_has_no_footprint_and_alignment_one() {
        let layout = Layout::default();
        assert_eq!((layout.footprint(), layout.max_align()), (0, 1));
        assert_eq!(layout, Layout::new());
    }

    #[test]
    fn a_zero_size_object_takes_no_room() {
        let mut layout = Layout::default();
        layout.place(8, 0).unwrap();
        let next = layout.place(8, 8).unwrap();
        assert_eq!(next.offset, 0);
        assert_eq!(layout.footprint(), 8);
    }

    #[test]
    fn an_alignment_not_a_power_of_two_is_refused_and_changes_nothing() {
        let mut layout = Layout::default();
        layout.place(1, 5).unwrap();
        let before = layout;
        assert_eq!(layout.place(0, 1), Err(LayoutError::BadAlignment(0)));
        assert_eq!(layout.place(3, 1), Err(LayoutError::BadAlignment(3)));
        assert_eq!(layout, before);
    }

    #[test]
    fn a_footprint_of_exactly_usize_max_fits_and_one_more_byte_overflows() {
        let mut layout = Layout::default();
        layout.place(1, usize::MAX - 1).unwrap();
        // Rounding `usize::MAX - 1` up to 4 overflows.
        assert_eq!(layout.place(4, 0), Err(LayoutError::Overflow));
        layout.place(1, 1).unwrap();
        assert_eq!(layout.footprint(), usize::MAX);
        let before = layout;
        assert_eq!(layout.place(1, 1), Err(LayoutError::Overflow));
        assert_eq!(layout, before);
    }

    #[test]
    fn place_array_uses_the_element_alignment_and_size() {
        let mut layout = Layout::default();
        layout.place(1, 3).unwrap();
        let array = layout.place_array::<u64>(2).unwrap();
        assert_eq!(
            array,
            Placement {
                offset: 8,
                size: 16
            }
        );
        assert_eq!(layout.max_align(), align_of::<u64>());
        assert_eq!(
            layout.place_array::<u64>(usize::MAX),
            Err(LayoutError::Overflow)
        );
    }

    #[test]
    fn the_formatter_hands_out_each_placement_aligned_and_initialized() {
        let mut layout = Layout::default();
        let byte = layout.place(1, 1).unwrap();
        let values = layout.place_array::<u64>(4).unwrap();
        let line = layout.place(128, 10).unwrap();
        let mut region = Region::map(layout.footprint()).unwrap();
        let base = region.bytes().as_ptr().addr();
        let mut formatter = Formatter::new(region.bytes_mut(), &layout).unwrap();
        assert_eq!(formatter.bytes(byte).unwrap().len(), 1);
        let values = formatter.array(values, 7u64).unwrap();
        assert_eq!(values, &[7, 7, 7, 7]);
        assert_eq!(values.as_ptr().addr(), base + 8);
        let line = formatter.bytes(line).unwrap();
        assert_eq!((line.as_ptr().addr(), line.len()), (base + 128, 10));
    }

    #[test]
    fn memory_of_exactly_the_footprint_fits_and_one_byte_short_is_refused() {
        let mut layout = Layout::default();
        let only = layout.place(64, 100).unwrap();
        let mut region = Region::map(100).unwrap();
        assert_eq!(
            Formatter::new(&mut region.bytes_mut()[..99], &layout).err(),
            Some(FormatError::TooSmall {
                needed: 100,
                available: 99
            })
        );
        let mut formatter = Formatter::new(&mut region.bytes_mut()[..100], &layout).unwrap();
        assert_eq!(formatter.bytes(only).unwrap().len(), 100);
    }

    #[test]
    fn memory_not_at_the_max_alignment_is_refused() {
        let mut layout = Layout::default();
        layout.place(64, 1).unwrap();
        let mut region = Region::map(128).unwrap();
        let base = region.bytes().as_ptr().addr();
        assert_eq!(
            Formatter::new(&mut region.bytes_mut()[32..], &layout).err(),
            Some(FormatError::Misaligned {
                address: base + 32,
                alignment: 64
            })
        );
        assert!(Formatter::new(&mut region.bytes_mut()[64..], &layout).is_ok());
    }

    #[test]
    fn a_placement_before_the_previous_end_is_refused() {
        let mut layout = Layout::default();
        let first = layout.place(8, 8).unwrap();
        let second = layout.place(8, 8).unwrap();
        let mut region = Region::map(layout.footprint()).unwrap();
        let mut formatter = Formatter::new(region.bytes_mut(), &layout).unwrap();
        formatter.bytes(second).unwrap();
        assert_eq!(
            formatter.bytes(first),
            Err(FormatError::OutOfOrder {
                offset: 0,
                previous_end: 16
            })
        );
        // The same placement twice overlaps itself.
        assert_eq!(
            formatter.bytes(second),
            Err(FormatError::OutOfOrder {
                offset: 8,
                previous_end: 16
            })
        );
    }

    #[test]
    fn a_placement_past_the_end_of_the_memory_is_refused() {
        let layout = Layout::default();
        let mut region = Region::map(64).unwrap();
        let mut formatter = Formatter::new(&mut region.bytes_mut()[..64], &layout).unwrap();
        assert_eq!(
            formatter.bytes(Placement {
                offset: 60,
                size: 5
            }),
            Err(FormatError::TooSmall {
                needed: 65,
                available: 64
            })
        );
        assert_eq!(
            formatter.bytes(Placement {
                offset: 1,
                size: usize::MAX
            }),
            Err(FormatError::TooSmall {
                needed: usize::MAX,
                available: 64
            })
        );
        // Refused placements hand nothing out: the last four bytes are still there.
        assert_eq!(
            formatter
                .bytes(Placement {
                    offset: 60,
                    size: 4
                })
                .unwrap()
                .len(),
            4
        );
    }

    #[test]
    fn an_array_at_a_misaligned_offset_is_refused() {
        let layout = Layout::default();
        let mut region = Region::map(64).unwrap();
        let base = region.bytes().as_ptr().addr();
        let mut formatter = Formatter::new(region.bytes_mut(), &layout).unwrap();
        assert_eq!(
            formatter.array(Placement { offset: 1, size: 8 }, 0u64),
            Err(FormatError::Misaligned {
                address: base + 1,
                alignment: align_of::<u64>()
            })
        );
        // Nothing was handed out: the aligned array right after still fits.
        assert_eq!(
            formatter
                .array(Placement { offset: 8, size: 8 }, 3u64)
                .unwrap(),
            &[3]
        );
    }

    #[test]
    #[should_panic(expected = "is not an array of 8-byte elements")]
    fn an_array_of_a_placement_made_for_another_type_panics() {
        let layout = Layout::default();
        let mut region = Region::map(64).unwrap();
        let mut formatter = Formatter::new(region.bytes_mut(), &layout).unwrap();
        let _ = formatter.array(
            Placement {
                offset: 0,
                size: 12,
            },
            0u64,
        );
    }

    #[test]
    fn round_up_rounds_to_the_next_multiple() {
        assert_eq!(round_up(0, 64), Some(0));
        assert_eq!(round_up(1, 64), Some(64));
        assert_eq!(round_up(64, 64), Some(64));
        assert_eq!(round_up(usize::MAX, 64), None);
    }
}
