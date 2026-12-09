//! How threads hand data to each other: through objects placed in the region and formatted
//! at startup, never through allocation or locks.
//!
//! | Goal | Use |
//! |---|---|
//! | Send small `Copy` values (a trace record) | [`ring`]: [`ring::RingProducer::push`] / [`ring::RingConsumer::pop`] |
//! | Send bytes plus metadata (a transaction) | [`slot_link`]: [`slot_link::LinkProducer::claim`], write, [`slot_link::ClaimedSlot::publish`] |
//! | Send a secret (an identity's seed) | [`slot_link`], read in place, then [`slot_link::LinkConsumer::release_wiped`] |
//! | Size one, to place it | [`ring::Ring::footprint`] / [`slot_link::SlotLink::footprint`], at `ALIGNMENT` |
//! | Format one, then get its two ends | [`ring::Ring::new`]`(mem, &params)?.join()` / [`slot_link::SlotLink::new`]`(mem, &params)?.join()` |
//!
//! Both are single-producer single-consumer and never block: a full ring or a link with
//! every slot in flight refuses the value, and the producer decides what to do (an HTTP
//! service answers "busy").

pub mod ring;
pub mod slot_link;

use crate::mem::layout::{FormatError, LayoutError};

/// Cache line size used to keep the two ends' counters apart. 128 covers the adjacent-line
/// prefetcher on x86 and Apple's 128-byte lines.
pub const CACHE_LINE: usize = 128;

/// Why a ring or slot link could not be placed or formatted.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum LinkError {
    /// A depth or slot count is 0 or not a power of two.
    #[error("depth {0} is not a power of two")]
    DepthNotPowerOfTwo(u32),
    /// A slot size is 0 or not a multiple of 64.
    #[error("slot size {0} is not a positive multiple of 64")]
    BadSlotSize(u32),
    /// The entry type needs more alignment than a cache line.
    #[error("entry alignment {0} exceeds a cache line")]
    EntryTooAligned(usize),
    /// The footprint overflows `usize`.
    #[error(transparent)]
    Layout(#[from] LayoutError),
    /// The memory given to `new` is too small or misaligned.
    #[error(transparent)]
    Format(#[from] FormatError),
}
