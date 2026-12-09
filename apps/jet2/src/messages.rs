//! What crosses between jet2's threads. Every message is `Copy` and fixed-size, so it fits
//! a [`ring`](crate::link::ring) entry or a [`slot_link`](crate::link::slot_link)
//! descriptor; variable-length data (a transaction, its forwarding policies) and secrets
//! (an identity's seed) go in the slot's bytes.
//!
//! | Link | Producer → consumer | Message |
//! |---|---|---|
//! | requests | ingress → sender | [`TxMeta`] descriptor; the transaction at the slot's start, policies by [`write_policies`] |
//! | identities | admin → sender | [`IdentityChange`] descriptor; the seed ([`IDENTITY_SEED_BYTES`]) at the slot's start, released wiped |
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

/// More forwarding policies than a request slot holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("{count} forwarding policies; the most is {MAX_FORWARDING_POLICIES}")]
pub struct TooManyPolicies {
    /// How many were given.
    pub count: usize,
}

/// Writes a request's forwarding policies into its request slot, at [`POLICIES_OFFSET`].
/// The transaction is written at the slot's start by whoever decodes or copies it there,
/// and must end by [`POLICIES_OFFSET`]: the slot is published with its length.
///
/// # Arguments
///
/// * `slot` - A claimed request slot, [`REQUEST_SLOT_SIZE`] bytes.
/// * `policies` - The transaction's forwarding policies.
///
/// # Errors
///
/// [`TooManyPolicies`] for more than [`MAX_FORWARDING_POLICIES`]; nothing is written.
///
/// # Panics
///
/// Panics if `slot` is shorter than [`REQUEST_SLOT_SIZE`].
pub fn write_policies(slot: &mut [u8], policies: &[Pubkey]) -> Result<(), TooManyPolicies> {
    if policies.len() > MAX_FORWARDING_POLICIES {
        return Err(TooManyPolicies {
            count: policies.len(),
        });
    }
    assert!(
        slot.len() >= REQUEST_SLOT_SIZE as usize,
        "request slot too small"
    );
    for (index, policy) in policies.iter().enumerate() {
        let start = POLICIES_OFFSET + index * 32;
        slot[start..start + 32].copy_from_slice(policy.as_ref());
    }
    Ok(())
}

/// Reads the forwarding policies [`write_policies`] put in a request slot.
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

/// Bytes of an identity's secret: the Ed25519 seed, the first 32 bytes of a Solana keypair.
/// It is the whole payload of an identities slot.
pub const IDENTITY_SEED_BYTES: usize = 32;

/// A new identity for the sender's jetz client, from the admin thread: the descriptor of an
/// identities slot.
///
/// The seed is not here but in the slot's bytes ([`IDENTITY_SEED_BYTES`] of them), so the
/// admin writes it straight from the keypair and the sender reads it in place; no copy of
/// it crosses between the threads, and the sender zeroes the slot with
/// [`LinkConsumer::release_wiped`](crate::link::slot_link::LinkConsumer::release_wiped).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IdentityChange {
    /// The identity's public key, for logs and metrics.
    pub pubkey: Pubkey,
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
    fn policies_round_trip_and_leave_the_transaction_alone() {
        let mut slot = vec![0u8; REQUEST_SLOT_SIZE as usize];
        slot[..MAX_TRANSACTION_BYTES].fill(7);
        let policies = [Pubkey::new_unique(), Pubkey::new_unique()];
        write_policies(&mut slot, &policies).unwrap();
        assert!(slot[..MAX_TRANSACTION_BYTES].iter().all(|&byte| byte == 7));
        let read: Vec<_> = read_policies(&slot, 2).collect();
        assert_eq!(read, policies);
    }

    #[test]
    fn most_policies_fit_and_one_more_does_not() {
        let mut slot = vec![0u8; REQUEST_SLOT_SIZE as usize];
        let policies = vec![Pubkey::new_unique(); MAX_FORWARDING_POLICIES];
        assert_eq!(write_policies(&mut slot, &policies), Ok(()));
        assert_eq!(
            read_policies(&slot, MAX_FORWARDING_POLICIES as u8).count(),
            16
        );

        let mut untouched = vec![0u8; REQUEST_SLOT_SIZE as usize];
        let too_many = vec![Pubkey::new_unique(); MAX_FORWARDING_POLICIES + 1];
        assert_eq!(
            write_policies(&mut untouched, &too_many),
            Err(TooManyPolicies {
                count: MAX_FORWARDING_POLICIES + 1
            })
        );
        assert!(untouched.iter().all(|&byte| byte == 0), "nothing written");
    }

    #[test]
    #[should_panic(expected = "request slot too small")]
    fn a_slot_shorter_than_a_request_slot_panics() {
        let mut slot = vec![0u8; REQUEST_SLOT_SIZE as usize - 1];
        let _ = write_policies(&mut slot, &[]);
    }

    #[test]
    fn empty_policies_read_as_none() {
        let slot = vec![0u8; REQUEST_SLOT_SIZE as usize];
        assert_eq!(read_policies(&slot, 0).count(), 0);
    }
}
