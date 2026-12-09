//! What crosses between jet2's threads. Every message is `Copy` and fixed-size, so it fits
//! a [`ring`](crate::link::ring) entry or a [`slot_link`](crate::link::slot_link)
//! descriptor; variable-length data (a transaction, its forwarding policies) goes in the
//! slot's bytes.
//!
//! | Link | Producer → consumer | Message |
//! |---|---|---|
//! | requests | ingress → sender | [`TxMeta`] descriptor; slot bytes laid out by [`write_request`] |
//! | identities | admin → sender | [`IdentityChange`] |
//! | traces | sender → trace forwarder (tokio) | [`TraceRecord`] |

use {
    solana_hash::Hash, solana_pubkey::Pubkey, solana_signature::Signature, std::net::SocketAddr,
    uuid::Uuid, yellowstone_jet::transactions::JetTxnInfo,
};

/// The largest wire transaction accepted: jet's `PACKET_DATA_SIZE`, which is also the largest
/// payload jetz sends.
pub const MAX_TRANSACTION_BYTES: usize = 4096;

/// The most forwarding policies one request may carry; a request with more is refused.
pub const MAX_FORWARDING_POLICIES: usize = 16;

/// Where a request slot's forwarding policies start: right after the largest transaction.
pub const POLICIES_OFFSET: usize = MAX_TRANSACTION_BYTES;

/// Bytes per request slot: the largest transaction, then [`MAX_FORWARDING_POLICIES`]
/// public keys, rounded up to a multiple of 64.
pub const REQUEST_SLOT_SIZE: u32 = 4608;

const _: () = assert!(POLICIES_OFFSET + MAX_FORWARDING_POLICIES * 32 <= REQUEST_SLOT_SIZE as usize);
const _: () = assert!(REQUEST_SLOT_SIZE.is_multiple_of(64));

/// A validated transaction on its way from the ingress thread to the sender thread: the
/// request link's descriptor metadata. The slot holds the wire bytes (`len` of them) and
/// `policy_count` forwarding policies at [`POLICIES_OFFSET`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TxMeta {
    /// The transaction's first signature.
    pub signature: Signature,
    /// The fee payer: the first static account key.
    pub signer: Pubkey,
    /// The blockhash the transaction was built on, to drop it once expired.
    pub recent_blockhash: Hash,
    /// The transaction uses a durable nonce, so its blockhash says nothing about expiry.
    pub durable_nonce: bool,
    /// The client's `x-request-id` header, if it sent a valid UUID.
    pub x_request_id: Option<Uuid>,
    /// The client's `x-subscription-id` header, if it sent a valid UUID.
    pub x_subscription_id: Option<Uuid>,
    /// Forwarding policies in the slot, at most [`MAX_FORWARDING_POLICIES`].
    pub policy_count: u8,
}

/// The request does not fit a request slot.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum RequestTooLarge {
    /// The wire transaction is longer than [`MAX_TRANSACTION_BYTES`].
    #[error("transaction is {0} bytes; the most is {MAX_TRANSACTION_BYTES}")]
    Transaction(usize),
    /// More than [`MAX_FORWARDING_POLICIES`] forwarding policies.
    #[error("{0} forwarding policies; the most is {MAX_FORWARDING_POLICIES}")]
    Policies(usize),
}

/// Writes a request into a request slot: the wire transaction at the start, the policies at
/// [`POLICIES_OFFSET`].
///
/// # Arguments
///
/// * `slot` - A claimed request slot, [`REQUEST_SLOT_SIZE`] bytes.
/// * `wire_transaction` - The serialized transaction.
/// * `policies` - Its forwarding policies.
///
/// # Returns
///
/// The length to publish the slot with: `wire_transaction.len()`.
///
/// # Errors
///
/// [`RequestTooLarge`] if either part does not fit; nothing is written.
///
/// # Panics
///
/// Panics if `slot` is shorter than [`REQUEST_SLOT_SIZE`].
pub fn write_request(
    slot: &mut [u8],
    wire_transaction: &[u8],
    policies: &[Pubkey],
) -> Result<usize, RequestTooLarge> {
    if wire_transaction.len() > MAX_TRANSACTION_BYTES {
        return Err(RequestTooLarge::Transaction(wire_transaction.len()));
    }
    if policies.len() > MAX_FORWARDING_POLICIES {
        return Err(RequestTooLarge::Policies(policies.len()));
    }
    assert!(
        slot.len() >= REQUEST_SLOT_SIZE as usize,
        "request slot too small"
    );
    slot[..wire_transaction.len()].copy_from_slice(wire_transaction);
    for (index, policy) in policies.iter().enumerate() {
        let start = POLICIES_OFFSET + index * 32;
        slot[start..start + 32].copy_from_slice(policy.as_ref());
    }
    Ok(wire_transaction.len())
}

/// Reads the forwarding policies [`write_request`] put in a request slot.
///
/// # Arguments
///
/// * `slot` - The whole slot ([`LinkConsumer::slot_bytes`](crate::link::slot_link::LinkConsumer::slot_bytes)).
/// * `policy_count` - [`TxMeta::policy_count`].
///
/// # Returns
///
/// The policies, in the order written.
pub fn read_policies(slot: &[u8], policy_count: u8) -> impl Iterator<Item = Pubkey> + '_ {
    (0..usize::from(policy_count).min(MAX_FORWARDING_POLICIES)).map(move |index| {
        let start = POLICIES_OFFSET + index * 32;
        let mut bytes = [0u8; 32];
        bytes.copy_from_slice(&slot[start..start + 32]);
        Pubkey::new_from_array(bytes)
    })
}

/// A new identity for the sender's jetz client, from the admin thread.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct IdentityChange {
    /// The Ed25519 secret seed: the first 32 bytes of a Solana keypair.
    pub seed: [u8; 32],
    /// The identity's public key, for logs and metrics.
    pub pubkey: Pubkey,
}

impl std::fmt::Debug for IdentityChange {
    // The seed is a secret: never print it.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("IdentityChange")
            .field("pubkey", &self.pubkey)
            .finish_non_exhaustive()
    }
}

/// What happened to one transaction sent to one leader, for the trace drains (Lewis or the
/// HTTP transaction trace drain).
#[derive(Debug, Clone, Copy)]
pub struct TraceRecord {
    /// The transaction, as the drains know it.
    pub info: JetTxnInfo,
    /// The leader it was meant for.
    pub leader: Pubkey,
    /// The leader's TPU QUIC address.
    pub leader_addr: SocketAddr,
    /// What happened.
    pub event: TraceEvent,
}

/// What happened to a transaction sent to one leader.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TraceEvent {
    /// The leader's QUIC stack received every byte.
    Acked,
    /// The leader stopped the stream before acknowledging all of it.
    Stopped,
    /// The connection closed first; it may have arrived.
    ConnLost,
    /// jetz never sent it: the connection was not ready.
    Rejected,
    /// The sender had no ready connection to the leader.
    NotReady,
    /// Every jetz payload slot was in flight.
    NoPayloadSlot,
    /// jetz never sent it: the connection already held its share of the payload slots, so
    /// the leader is falling behind.
    ConnBusy,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn request_round_trips_bytes_and_policies() {
        let mut slot = vec![0u8; REQUEST_SLOT_SIZE as usize];
        let policies = [Pubkey::new_unique(), Pubkey::new_unique()];
        let len = write_request(&mut slot, b"wire", &policies).unwrap();
        assert_eq!(&slot[..len], b"wire");
        let read: Vec<_> = read_policies(&slot, 2).collect();
        assert_eq!(read, policies);
    }

    #[test]
    fn largest_transaction_and_most_policies_fit_and_one_more_does_not() {
        let mut slot = vec![0u8; REQUEST_SLOT_SIZE as usize];
        let policies = vec![Pubkey::new_unique(); MAX_FORWARDING_POLICIES];
        let wire = vec![7u8; MAX_TRANSACTION_BYTES];
        assert_eq!(
            write_request(&mut slot, &wire, &policies),
            Ok(MAX_TRANSACTION_BYTES)
        );
        assert_eq!(
            read_policies(&slot, MAX_FORWARDING_POLICIES as u8).count(),
            16
        );

        let too_long = vec![7u8; MAX_TRANSACTION_BYTES + 1];
        assert_eq!(
            write_request(&mut slot, &too_long, &[]),
            Err(RequestTooLarge::Transaction(MAX_TRANSACTION_BYTES + 1))
        );
        let too_many = vec![Pubkey::new_unique(); MAX_FORWARDING_POLICIES + 1];
        assert_eq!(
            write_request(&mut slot, b"x", &too_many),
            Err(RequestTooLarge::Policies(MAX_FORWARDING_POLICIES + 1))
        );
    }

    #[test]
    fn empty_policies_read_as_none() {
        let slot = vec![0u8; REQUEST_SLOT_SIZE as usize];
        assert_eq!(read_policies(&slot, 0).count(), 0);
    }

    #[test]
    fn identity_change_debug_hides_the_seed() {
        let change = IdentityChange {
            seed: [0xAB; 32],
            pubkey: Pubkey::default(),
        };
        assert!(!format!("{change:?}").contains("171"));
    }
}
