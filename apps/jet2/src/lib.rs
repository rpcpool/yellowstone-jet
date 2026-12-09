//! jet2: jet's transaction path on plain threads that busy-poll and allocate nothing after
//! startup, with tokio kept only for the upstream gRPC and RPC.
//!
//! ```text
//! tokio (ported jet code)   geyser slots/blockhashes, leader schedule, cluster nodes, shield,
//!                           trace drains (Lewis / HTTP)
//! ingress thread            jet-http: JSON-RPC sendTransaction, /api/v1/transactions,
//!                           /api/v1/send-via-tip ──requests link──┐
//! admin thread              jet-http: identity, min tip, /health, /metrics ──identities ring──┤
//! sender thread             expiry, dedup, fanout, policies, connection window ◄───────────┘
//!                           jetz client ──► jetz process (net-rx / quic / net-tx)
//!                           ──traces ring──► trace forwarder (tokio) ──► drains
//! ```
//!
//! Each thread is its own module. Every thread's memory is sized with
//! [`carve::Footprint`], reserved once and carved at startup ([`topology`]); links between
//! threads are [`link`]s that refuse work when the consumer has not caught up.

pub mod admin;
pub mod carve;
pub mod config;
pub mod ingress;
pub mod jsonrpc;
pub mod link;
pub mod messages;
pub mod metrics;
pub mod sender;
pub mod topology;
pub mod trace;
