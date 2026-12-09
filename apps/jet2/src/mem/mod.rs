//! jet2's pre-allocated memory, in three steps, with ztpu's words (`src/mem/layout.zig`,
//! `src/mem/region.zig`, `src/topo.zig`), which it took from Firedancer's `fd_topo`.
//!
//! ```
//! use jet2::{
//!     link::ring::{Ring, RingParams},
//!     mem::{layout::{Formatter, Layout}, region::Region},
//! };
//!
//! // 1. Layout: every object is placed; no memory exists yet.
//! let params = RingParams { depth: 4 };
//! let mut layout = Layout::default();
//! let placement = layout.place(Ring::<u64>::ALIGNMENT, Ring::<u64>::footprint(&params)?)?;
//! // 2. Allocation: one region, at least the footprint, page aligned.
//! let mut region = Region::map(layout.footprint())?;
//! // 3a. Format: each object's `new` writes its initial state at its placement.
//! let mut formatter = Formatter::new(region.bytes_mut(), &layout)?;
//! let ring = Ring::<u64>::new(formatter.bytes(placement)?, &params)?;
//! // 3b. Join: the thread that uses the object turns it into its handles.
//! let (mut producer, mut consumer) = ring.join();
//! assert!(producer.push(7).is_ok());
//! assert_eq!(consumer.pop(), Some(7));
//! # Ok::<(), Box<dyn std::error::Error>>(())
//! ```
//!
//! # Which function to call
//!
//! | Step | Call |
//! |---|---|
//! | Place an object | [`layout::Layout::place`]`(Object::ALIGNMENT, Object::footprint(&params)?)` |
//! | Place an array of `T` inside an object | [`layout::Layout::place_array`]`::<T>(len)` |
//! | Map the region | [`region::Region::map`]`(layout.footprint())` |
//! | Hand each placement its bytes, in placement order | [`layout::Formatter::bytes`] / [`layout::Formatter::array`] |
//! | Keep the region for the process's life | [`region::Region::leak`] |
//!
//! jet2's own plan, which places every object of the program in one fixed order, is
//! [`crate::topo::Plan`].
//!
//! # Contract
//!
//! * **Format in placement order.** A [`layout::Formatter`] hands out disjoint `&mut` bytes
//!   by splitting the region at each placement, so placements must be asked for in the
//!   order the [`layout::Layout`] made them; an earlier one is refused with
//!   [`layout::FormatError::OutOfOrder`].
//! * **The region is aligned to every object.** [`region::Region::map`] is aligned to
//!   [`region::PAGE_SIZE`]; a layout whose [`layout::Layout::max_align`] is above that cannot
//!   be formatted into it.

pub mod layout;
pub mod region;
