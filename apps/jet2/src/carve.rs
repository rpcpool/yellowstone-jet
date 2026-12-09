//! Laying objects out in one region the caller reserved, and sizing that region first.
//!
//! Every thread's memory is placed at startup: [`Footprint`] adds up what each object needs,
//! the caller reserves that many bytes aligned to [`REGION_ALIGN`], and [`Carver`] hands the
//! same pieces out, in the same order, as initialized typed slices. Nothing is allocated
//! afterwards.
//!
//! ```
//! use jet2::carve::{Carver, Footprint, REGION_ALIGN};
//!
//! let mut footprint = Footprint::default();
//! footprint.add_slice::<u64>(16).add_bytes(100, 64);
//! let mut slab = vec![0u8; footprint.total() + REGION_ALIGN];
//! let offset = slab.as_ptr().align_offset(REGION_ALIGN);
//! let region = &mut slab[offset..offset + footprint.total()];
//!
//! let mut carver = Carver::new(region);
//! let counters: &mut [u64] = carver.take_slice(16, 0).unwrap();
//! let bytes: &mut [u8] = carver.take_bytes(100, 64).unwrap();
//! assert_eq!((counters.len(), bytes.len()), (16, 100));
//! ```

use std::mem::{align_of, size_of};

/// The alignment a region given to [`Carver::new`] must start at. Every piece is aligned to
/// at most this, so offsets computed by [`Footprint`] match the addresses [`Carver`] hands
/// out.
pub const REGION_ALIGN: usize = 4096;

/// The region is shorter than the pieces asked of it, or starts misaligned.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum CarveError {
    /// The region does not start at a multiple of [`REGION_ALIGN`].
    #[error("region does not start at a multiple of {REGION_ALIGN} bytes")]
    Misaligned,
    /// The next piece needs `needed` bytes from the current offset; only `available` remain.
    #[error("region too small: the next piece needs {needed} bytes, {available} remain")]
    TooSmall { needed: usize, available: usize },
    /// A piece asked for an alignment above [`REGION_ALIGN`] or not a power of two.
    #[error("alignment {0} is not a power of two up to {REGION_ALIGN}")]
    BadAlign(usize),
    /// The size overflowed `usize`.
    #[error("size overflows usize")]
    Overflow,
}

/// Rounds `value` up to a multiple of `align`, a power of two.
///
/// # Arguments
///
/// * `value` - The offset or size to round.
/// * `align` - A power of two.
///
/// # Returns
///
/// The smallest multiple of `align` that is at least `value`, or `None` on overflow.
pub const fn round_up(value: usize, align: usize) -> Option<usize> {
    match value.checked_add(align - 1) {
        Some(sum) => Some(sum & !(align - 1)),
        None => None,
    }
}

/// Adds up the bytes a sequence of pieces needs, laid out as [`Carver`] lays them out.
///
/// Call [`Footprint::add_bytes`] and [`Footprint::add_slice`] in the same order, with the
/// same arguments, as the [`Carver`] calls that follow.
///
/// # Examples
///
/// ```
/// use jet2::carve::Footprint;
///
/// let mut footprint = Footprint::default();
/// footprint.add_bytes(10, 1).add_bytes(1, 64);
/// assert_eq!(footprint.total(), 65);
/// ```
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Footprint {
    total: usize,
    overflowed: bool,
}

impl Footprint {
    /// Adds a piece of `len` bytes starting at a multiple of `align`.
    ///
    /// # Arguments
    ///
    /// * `len` - The piece's length in bytes.
    /// * `align` - Its alignment: a power of two up to [`REGION_ALIGN`].
    ///
    /// # Returns
    ///
    /// `self`, to chain calls.
    ///
    /// # Panics
    ///
    /// Panics if `align` is not a power of two up to [`REGION_ALIGN`]: a layout bug.
    pub fn add_bytes(&mut self, len: usize, align: usize) -> &mut Self {
        assert!(
            align.is_power_of_two() && align <= REGION_ALIGN,
            "alignment {align} is not a power of two up to {REGION_ALIGN}"
        );
        match round_up(self.total, align).and_then(|start| start.checked_add(len)) {
            Some(end) => self.total = end,
            None => self.overflowed = true,
        }
        self
    }

    /// Adds a slice of `len` values of `T`.
    ///
    /// # Arguments
    ///
    /// * `len` - The number of elements.
    ///
    /// # Returns
    ///
    /// `self`, to chain calls.
    pub fn add_slice<T>(&mut self, len: usize) -> &mut Self {
        match size_of::<T>().checked_mul(len) {
            Some(bytes) => self.add_bytes(bytes, align_of::<T>()),
            None => {
                self.overflowed = true;
                self
            }
        }
    }

    /// The bytes every piece added so far needs, from a region start aligned to
    /// [`REGION_ALIGN`].
    ///
    /// # Returns
    ///
    /// The total; see [`Footprint::checked_total`] to detect overflow.
    ///
    /// # Panics
    ///
    /// Panics if the sizes overflowed `usize`.
    pub fn total(&self) -> usize {
        self.checked_total().expect("footprint overflows usize")
    }

    /// The total, or [`CarveError::Overflow`] if the sizes overflowed `usize`.
    ///
    /// # Errors
    ///
    /// [`CarveError::Overflow`].
    pub const fn checked_total(&self) -> Result<usize, CarveError> {
        if self.overflowed {
            Err(CarveError::Overflow)
        } else {
            Ok(self.total)
        }
    }
}

/// Hands out consecutive, aligned pieces of one region as initialized slices.
///
/// Each piece borrows the region for `'a`, so pieces never overlap and can go to
/// different threads.
///
/// # Examples
///
/// ```
/// use jet2::carve::{Carver, REGION_ALIGN};
///
/// let mut slab = vec![0u8; 2 * REGION_ALIGN];
/// let offset = slab.as_ptr().align_offset(REGION_ALIGN);
/// let mut carver = Carver::new(&mut slab[offset..offset + REGION_ALIGN]);
/// let flags: &mut [bool] = carver.take_slice(8, false).unwrap();
/// flags[0] = true;
/// ```
pub struct Carver<'a> {
    rest: &'a mut [u8],
    /// Offset of `rest` from the region's start; aligned the same way as addresses, since
    /// the region starts at a multiple of [`REGION_ALIGN`].
    offset: usize,
    misaligned: bool,
}

impl<'a> Carver<'a> {
    /// Starts carving `region`.
    ///
    /// # Arguments
    ///
    /// * `region` - Memory starting at a multiple of [`REGION_ALIGN`]; a misaligned region
    ///   makes every `take_*` call fail with [`CarveError::Misaligned`].
    ///
    /// # Returns
    ///
    /// A carver at the region's start.
    pub fn new(region: &'a mut [u8]) -> Self {
        let misaligned = !(region.as_ptr() as usize).is_multiple_of(REGION_ALIGN);
        Self {
            rest: region,
            offset: 0,
            misaligned,
        }
    }

    /// Takes the next `len` bytes, starting at a multiple of `align`.
    ///
    /// # Arguments
    ///
    /// * `len` - Bytes to take.
    /// * `align` - Their alignment: a power of two up to [`REGION_ALIGN`].
    ///
    /// # Returns
    ///
    /// The bytes, with whatever the region held.
    ///
    /// # Errors
    ///
    /// [`CarveError::Misaligned`], [`CarveError::BadAlign`], [`CarveError::TooSmall`] or
    /// [`CarveError::Overflow`].
    pub fn take_bytes(&mut self, len: usize, align: usize) -> Result<&'a mut [u8], CarveError> {
        if self.misaligned {
            return Err(CarveError::Misaligned);
        }
        if !align.is_power_of_two() || align > REGION_ALIGN {
            return Err(CarveError::BadAlign(align));
        }
        let start = round_up(self.offset, align).ok_or(CarveError::Overflow)?;
        let padding = start - self.offset;
        let needed = padding.checked_add(len).ok_or(CarveError::Overflow)?;
        if needed > self.rest.len() {
            return Err(CarveError::TooSmall {
                needed,
                available: self.rest.len(),
            });
        }
        let rest = std::mem::take(&mut self.rest);
        let (piece, rest) = rest.split_at_mut(needed);
        self.rest = rest;
        self.offset += needed;
        Ok(&mut piece[padding..])
    }

    /// Takes the next `len` values of `T`, each set to `init`.
    ///
    /// # Arguments
    ///
    /// * `len` - Number of elements.
    /// * `init` - The value every element starts as.
    ///
    /// # Returns
    ///
    /// The initialized slice.
    ///
    /// # Errors
    ///
    /// As [`Carver::take_bytes`].
    pub fn take_slice<T: Copy>(&mut self, len: usize, init: T) -> Result<&'a mut [T], CarveError> {
        let bytes = size_of::<T>().checked_mul(len).ok_or(CarveError::Overflow)?;
        let piece = self.take_bytes(bytes, align_of::<T>())?;
        let first = piece.as_mut_ptr().cast::<T>();
        for index in 0..len {
            // SAFETY: `piece` holds `len` elements of `T` and starts at `align_of::<T>()`;
            // writing never reads the uninitialized bytes, and `T: Copy` has no drop.
            unsafe { first.add(index).write(init) };
        }
        // SAFETY: every element was just initialized, and `piece`'s exclusive borrow for
        // `'a` moves into the returned slice.
        Ok(unsafe { std::slice::from_raw_parts_mut(first, len) })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A region of `len` bytes starting at a multiple of [`REGION_ALIGN`], from a leaked
    /// `Vec`.
    fn region(len: usize) -> &'static mut [u8] {
        let slab = vec![0u8; len + REGION_ALIGN].leak();
        let offset = slab.as_ptr().align_offset(REGION_ALIGN);
        &mut slab[offset..offset + len]
    }

    #[test]
    fn footprint_matches_what_the_carver_takes() {
        let mut footprint = Footprint::default();
        footprint
            .add_bytes(3, 1)
            .add_slice::<u64>(5)
            .add_bytes(7, 128)
            .add_slice::<u16>(2);
        let mut carver = Carver::new(region(footprint.total()));
        carver.take_bytes(3, 1).unwrap();
        carver.take_slice::<u64>(5, 0).unwrap();
        carver.take_bytes(7, 128).unwrap();
        carver.take_slice::<u16>(2, 0).unwrap();
        assert!(carver.take_bytes(1, 1).is_err());
    }

    #[test]
    fn pieces_are_aligned_and_initialized() {
        let mut carver = Carver::new(region(4096));
        carver.take_bytes(1, 1).unwrap();
        let values = carver.take_slice::<u64>(4, 7).unwrap();
        assert!((values.as_ptr() as usize).is_multiple_of(align_of::<u64>()));
        assert_eq!(values, &[7, 7, 7, 7]);
        let line = carver.take_bytes(10, 128).unwrap();
        assert!((line.as_ptr() as usize).is_multiple_of(128));
    }

    #[test]
    fn exactly_full_region_fits_and_one_more_byte_does_not() {
        let mut carver = Carver::new(region(64));
        assert_eq!(carver.take_bytes(64, 64).unwrap().len(), 64);
        assert_eq!(
            carver.take_bytes(1, 1),
            Err(CarveError::TooSmall {
                needed: 1,
                available: 0
            })
        );
    }

    #[test]
    fn padding_counts_toward_the_size_check() {
        let mut carver = Carver::new(region(128));
        carver.take_bytes(1, 1).unwrap();
        // 63 bytes of padding plus 65 is one more than the 127 left.
        assert!(matches!(
            carver.take_bytes(65, 64),
            Err(CarveError::TooSmall {
                needed: 128,
                available: 127
            })
        ));
        assert_eq!(carver.take_bytes(64, 64).unwrap().len(), 64);
    }

    #[test]
    fn misaligned_region_is_refused() {
        let region = region(4096 + 1);
        let mut carver = Carver::new(&mut region[1..]);
        assert_eq!(carver.take_bytes(1, 1), Err(CarveError::Misaligned));
    }

    #[test]
    fn bad_alignment_is_refused() {
        let mut carver = Carver::new(region(64));
        assert_eq!(carver.take_bytes(1, 3), Err(CarveError::BadAlign(3)));
        assert_eq!(
            carver.take_bytes(1, 2 * REGION_ALIGN),
            Err(CarveError::BadAlign(2 * REGION_ALIGN))
        );
    }

    #[test]
    fn overflowing_footprint_is_reported() {
        let mut footprint = Footprint::default();
        footprint.add_slice::<u64>(usize::MAX);
        assert_eq!(footprint.checked_total(), Err(CarveError::Overflow));
    }

    #[test]
    fn round_up_rounds_to_the_next_multiple() {
        assert_eq!(round_up(0, 64), Some(0));
        assert_eq!(round_up(1, 64), Some(64));
        assert_eq!(round_up(64, 64), Some(64));
        assert_eq!(round_up(usize::MAX, 64), None);
    }
}
