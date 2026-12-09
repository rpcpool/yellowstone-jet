//! The one allocation every object lives in.
//!
//! A [`Region`] is only memory: it knows nothing of the objects in it. The plan
//! ([`crate::topo::Plan`]) maps one of at least its footprint, formats every object into it,
//! and each thread joins its own objects.
//!
//! The mapping is anonymous and private, and pre-faulted (`MAP_POPULATE`), so no thread takes
//! a page fault on its first touch of a page. Unlike ztpu's region it is **not** locked
//! (`mlock`): the default `RLIMIT_MEMLOCK` is 8 MiB, far below jet2's region (106 MiB with
//! the default config and no trace drain, 110 MiB with one: 64 MiB of it the admin server's
//! buffers, 32 MiB the ingress server's), and a refused lock would stop jet2 from starting.
//! The kernel may still swap the pages out under memory pressure. Pre-faulting makes the
//! whole region resident from startup, including buffers a quiet server never touches.
//!
//! ```
//! use jet2::mem::region::{PAGE_SIZE, Region};
//!
//! let mut region = Region::map(10_000)?;
//! assert_eq!(region.bytes().len(), 3 * PAGE_SIZE);
//! region.bytes_mut()[0] = 7;
//! # Ok::<(), jet2::mem::region::RegionError>(())
//! ```

use std::{io, marker::PhantomData, ptr::NonNull};

/// The page size a [`Region`] is mapped in, and so the alignment of its start. Every
/// object placed in a region must need at most this alignment.
pub const PAGE_SIZE: usize = 4096;

/// Why a region could not be mapped.
#[derive(Debug, thiserror::Error)]
pub enum RegionError {
    /// The length, rounded up to whole pages, overflows `usize`.
    #[error("a region of {0} bytes overflows usize once rounded up to whole pages")]
    TooLarge(usize),
    /// The kernel refused the mapping, usually for lack of memory.
    #[error("mmap of {len} bytes failed: {source}")]
    Map {
        /// The length asked of the kernel, in whole pages.
        len: usize,
        /// The kernel's error.
        source: io::Error,
    },
}

/// The length [`Region::map`] maps for `len` bytes.
///
/// # Arguments
///
/// * `len` - The bytes asked for.
///
/// # Returns
///
/// `len` rounded up to a multiple of [`PAGE_SIZE`], at least one page; `None` if that
/// overflows `usize`.
pub const fn mapped_len(len: usize) -> Option<usize> {
    let len = if len == 0 { 1 } else { len };
    match len.checked_add(PAGE_SIZE - 1) {
        // `PAGE_SIZE` is a power of two, so this clears the offset within the page.
        Some(sum) => Some(sum & !(PAGE_SIZE - 1)),
        None => None,
    }
}

/// One anonymous, private, pre-faulted mapping, page aligned and zeroed.
///
/// Dropping it unmaps the memory; [`Region::leak`] keeps it for the process's life instead,
/// for objects that must be `'static` (a tokio task holds one end of a ring).
///
/// # Examples
///
/// ```ignore
/// let plan = Plan::new(plan_params)?;
/// let region = Region::map(plan.footprint())?.leak();
/// let formatted = plan.format(region)?;
/// ```
pub struct Region {
    /// The mapping's first byte.
    base: NonNull<u8>,
    /// The mapping's length: whole pages.
    len: usize,
    /// The region owns its bytes.
    bytes: PhantomData<[u8]>,
}

// SAFETY: the region owns its mapping exclusively; moving it moves that ownership.
unsafe impl Send for Region {}
// SAFETY: `&Region` only gives out `&[u8]`.
unsafe impl Sync for Region {}

impl Region {
    /// Maps a zeroed region of at least `len` bytes and faults every page in.
    ///
    /// Call it once at startup with the plan's footprint, before any thread starts.
    ///
    /// # Arguments
    ///
    /// * `len` - At least the layout's footprint; rounded up to whole pages
    ///   ([`mapped_len`]).
    ///
    /// # Returns
    ///
    /// The region: [`mapped_len`]`(len)` bytes, starting at a multiple of [`PAGE_SIZE`].
    ///
    /// # Errors
    ///
    /// [`RegionError::TooLarge`] if the rounded length overflows `usize`;
    /// [`RegionError::Map`] if the kernel refuses the mapping.
    pub fn map(len: usize) -> Result<Self, RegionError> {
        let mapped = mapped_len(len).ok_or(RegionError::TooLarge(len))?;
        // SAFETY: a new anonymous mapping at an address the kernel picks touches no existing
        // memory.
        let address = unsafe {
            libc::mmap(
                std::ptr::null_mut(),
                mapped,
                libc::PROT_READ | libc::PROT_WRITE,
                libc::MAP_PRIVATE | libc::MAP_ANONYMOUS | libc::MAP_POPULATE,
                -1,
                0,
            )
        };
        if address == libc::MAP_FAILED {
            return Err(RegionError::Map {
                len: mapped,
                source: io::Error::last_os_error(),
            });
        }
        // Without `MAP_FIXED` the kernel never maps page 0 (`vm.mmap_min_addr`).
        let base = NonNull::new(address.cast::<u8>()).expect("mmap returned a null mapping");
        Ok(Self {
            base,
            len: mapped,
            bytes: PhantomData,
        })
    }

    /// The whole mapping.
    ///
    /// # Returns
    ///
    /// [`mapped_len`] bytes, starting at a multiple of [`PAGE_SIZE`].
    pub const fn bytes(&self) -> &[u8] {
        // SAFETY: the mapping is `len` readable bytes for as long as `self` lives.
        unsafe { std::slice::from_raw_parts(self.base.as_ptr(), self.len) }
    }

    /// The whole mapping, to format.
    ///
    /// # Returns
    ///
    /// [`mapped_len`] bytes, starting at a multiple of [`PAGE_SIZE`].
    pub const fn bytes_mut(&mut self) -> &mut [u8] {
        // SAFETY: the mapping is `len` writable bytes for as long as `self` lives, and
        // `&mut self` makes this the only borrow.
        unsafe { std::slice::from_raw_parts_mut(self.base.as_ptr(), self.len) }
    }

    /// Keeps the region mapped until the process exits.
    ///
    /// For a program that runs until it exits: its objects then borrow the region for
    /// `'static`, as a tokio task needs. Unmapping is for tests and runtimes that stop and
    /// restart.
    ///
    /// # Returns
    ///
    /// The whole mapping, never unmapped.
    pub fn leak(self) -> &'static mut [u8] {
        let this = std::mem::ManuallyDrop::new(self);
        // SAFETY: the mapping is never unmapped (no `Drop` runs), so it is valid for
        // `'static`, and consuming `self` makes this the only borrow.
        unsafe { std::slice::from_raw_parts_mut(this.base.as_ptr(), this.len) }
    }
}

impl Drop for Region {
    /// Unmaps the region. Every object formatted in it borrowed it, so none is left.
    fn drop(&mut self) {
        // SAFETY: `base` and `len` are the mapping `map` made, unmapped only here.
        let result = unsafe { libc::munmap(self.base.as_ptr().cast(), self.len) };
        debug_assert_eq!(result, 0, "munmap of a region failed");
    }
}

impl std::fmt::Debug for Region {
    /// The mapping's address and length, not its bytes.
    ///
    /// # Arguments
    ///
    /// * `formatter` - Where the text goes.
    ///
    /// # Returns
    ///
    /// The formatter's result.
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("Region")
            .field("base", &self.base)
            .field("len", &self.len)
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn map_returns_zeroed_page_aligned_memory_of_whole_pages() {
        let mut region = Region::map(10_000).unwrap();
        assert_eq!(region.bytes().len(), 3 * PAGE_SIZE);
        assert!(region.bytes().as_ptr().addr().is_multiple_of(PAGE_SIZE));
        assert!(region.bytes().iter().all(|byte| *byte == 0));
        // Writable to the last byte.
        let last = region.bytes().len() - 1;
        region.bytes_mut()[last] = 7;
        assert_eq!(region.bytes()[last], 7);
    }

    #[test]
    fn a_length_of_exactly_one_page_maps_one_page_and_one_more_byte_maps_two() {
        assert_eq!(Region::map(PAGE_SIZE).unwrap().bytes().len(), PAGE_SIZE);
        assert_eq!(
            Region::map(PAGE_SIZE + 1).unwrap().bytes().len(),
            2 * PAGE_SIZE
        );
        // An empty plan still maps a page: mmap refuses a length of 0.
        assert_eq!(Region::map(0).unwrap().bytes().len(), PAGE_SIZE);
    }

    #[test]
    fn mapped_len_rounds_up_to_whole_pages_at_least_one() {
        assert_eq!(mapped_len(0), Some(PAGE_SIZE));
        assert_eq!(mapped_len(1), Some(PAGE_SIZE));
        assert_eq!(mapped_len(PAGE_SIZE), Some(PAGE_SIZE));
        assert_eq!(mapped_len(PAGE_SIZE + 1), Some(2 * PAGE_SIZE));
        assert_eq!(
            mapped_len(usize::MAX - PAGE_SIZE + 1),
            Some(usize::MAX - PAGE_SIZE + 1)
        );
        assert_eq!(mapped_len(usize::MAX - PAGE_SIZE + 2), None);
    }

    #[test]
    fn a_length_that_overflows_once_rounded_is_refused() {
        assert!(matches!(
            Region::map(usize::MAX),
            Err(RegionError::TooLarge(usize::MAX))
        ));
    }

    #[test]
    fn a_length_the_kernel_cannot_map_is_an_error() {
        // Whole pages, but more than any address space holds.
        let len = usize::MAX - PAGE_SIZE + 1;
        assert!(matches!(
            Region::map(len),
            Err(RegionError::Map { len: mapped, .. }) if mapped == len
        ));
    }

    #[test]
    fn every_page_is_resident_once_mapped() {
        let pages = 16;
        let region = Region::map(pages * PAGE_SIZE).unwrap();
        let mut resident = vec![0u8; pages];
        // SAFETY: the range is the region's mapping, and `resident` has one byte per page.
        let result = unsafe {
            libc::mincore(
                region.bytes().as_ptr().cast_mut().cast(),
                region.bytes().len(),
                resident.as_mut_ptr(),
            )
        };
        assert_eq!(result, 0, "{}", io::Error::last_os_error());
        // Bit 0 says the page is resident; nothing has touched the pages yet.
        assert!(resident.iter().all(|page| page & 1 == 1), "{resident:?}");
    }

    #[test]
    fn a_leaked_region_stays_mapped_and_writable() {
        let bytes = Region::map(100).unwrap().leak();
        assert_eq!(bytes.len(), PAGE_SIZE);
        bytes[PAGE_SIZE - 1] = 9;
        assert_eq!(bytes[PAGE_SIZE - 1], 9);
        assert!(bytes[..PAGE_SIZE - 1].iter().all(|byte| *byte == 0));
    }
}
