//! What crosses between jet2's threads. Every message is `Copy` and fixed-size, so it fits
//! a [`ring`](crate::link::ring) entry or a [`slot_link`](crate::link::slot_link)
//! descriptor; variable-length data (a transaction, its forwarding policies) and secrets
//! (an identity's seed) go in the slot's bytes.
//!
//! | Link | Producer → consumer | Message |
//! |---|---|---|
//! | requests | ingress → sender | [`TxMeta`] descriptor, written by [`Request::publish`] and read by [`RequestView`]; the transaction at the slot's start, then its policies and client ids |
//! | identities | admin → sender | [`IdentityChange`] descriptor; the seed ([`IDENTITY_SEED_BYTES`]) at the slot's start, released wiped |
//! | traces | sender → trace forwarder (tokio) | [`TraceRecord`] |

use {
    crate::{
        link::slot_link::{ClaimedSlot, Received},
        transaction::uses_durable_nonce,
    },
    agave_transaction_view::{
        transaction_data::TransactionData, transaction_view::SanitizedTransactionView,
    },
    solana_hash::Hash,
    solana_pubkey::Pubkey,
    solana_signature::Signature,
    std::net::SocketAddr,
    uuid::Uuid,
    yellowstone_jet::transactions::JetTxnInfo,
};

/// The largest wire transaction accepted: jet's `PACKET_DATA_SIZE`, which is also the largest
/// payload jetz sends.
pub const MAX_TRANSACTION_BYTES: usize = 4096;

/// The most forwarding policies one request may carry; a request with more is refused.
pub const MAX_FORWARDING_POLICIES: usize = 16;

/// Where a request slot's forwarding policies start: right after the largest transaction.
pub const POLICIES_OFFSET: usize = MAX_TRANSACTION_BYTES;

/// Where a request slot's client ids start: right after the most forwarding policies. The
/// `x-request-id` is the first 16 bytes, the `x-subscription-id` the next 16, each written
/// only when the client sent it.
const CLIENT_IDS_OFFSET: usize = POLICIES_OFFSET + MAX_FORWARDING_POLICIES * PUBKEY_BYTES;

/// Bytes per request slot: the largest transaction, then [`MAX_FORWARDING_POLICIES`]
/// public keys, then the two client ids, rounded up to a multiple of 64.
pub const REQUEST_SLOT_SIZE: u32 = 4672;

const PUBKEY_BYTES: usize = 32;
const SIGNATURE_BYTES: usize = 64;
const UUID_BYTES: usize = 16;

const _: () = assert!(CLIENT_IDS_OFFSET + 2 * UUID_BYTES <= REQUEST_SLOT_SIZE as usize);
const _: () = assert!(REQUEST_SLOT_SIZE.is_multiple_of(64));
// Every offset into the transaction fits a `u16`.
const _: () = assert!(MAX_TRANSACTION_BYTES <= u16::MAX as usize);
// 4 descriptors per cache line, none across two: the reason `TxMeta` holds offsets.
const _: () = assert!(size_of::<Received<TxMeta>>() == 16);

/// [`TxMeta::flags`]: the transaction uses a durable nonce, so its blockhash says nothing
/// about expiry.
const DURABLE_NONCE: u8 = 1 << 0;
/// [`TxMeta::flags`]: the slot holds an `x-request-id`.
const HAS_REQUEST_ID: u8 = 1 << 1;
/// [`TxMeta::flags`]: the slot holds an `x-subscription-id`.
const HAS_SUBSCRIPTION_ID: u8 = 1 << 2;

/// A validated transaction on its way from the ingress thread to the sender thread: the
/// request link's descriptor metadata. 8 bytes, so a [`Received<TxMeta>`] is 16 and four
/// share a cache line.
///
/// It holds no field of the transaction, only where they are in the slot: the signature,
/// fee payer and blockhash are already in the wire bytes at the slot's start, and the
/// client ids are in the slot after the policies. Only [`Request::publish`] makes one, so
/// its offsets always point inside the transaction; read it with [`RequestView`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TxMeta {
    /// Where the first signature starts in the wire bytes: 1 for legacy and v0, after the
    /// message for v1.
    signature_offset: u16,
    /// Where the fee payer, the first static account key, starts.
    signer_offset: u16,
    /// Where the recent blockhash starts.
    blockhash_offset: u16,
    /// Forwarding policies in the slot, at most [`MAX_FORWARDING_POLICIES`].
    policy_count: u8,
    /// [`DURABLE_NONCE`], [`HAS_REQUEST_ID`], [`HAS_SUBSCRIPTION_ID`].
    flags: u8,
}

/// More forwarding policies than a request slot holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("{count} forwarding policies; the most is {MAX_FORWARDING_POLICIES}")]
pub struct TooManyPolicies {
    /// How many were given.
    pub count: usize,
}

/// A request ready for the request link: built from the sanitized transaction before a slot
/// is claimed, so every check is done by then, and written into the slot by
/// [`Request::publish`].
///
/// # Examples
///
/// ```ignore
/// let request = Request::new(&view, policies, ids.x_request_id, ids.x_subscription_id)?;
/// let slot = requests.claim().ok_or(SubmitError::Busy)?;
/// request.publish(slot);
/// ```
#[derive(Debug, Clone, Copy)]
pub struct Request<'a> {
    /// The transaction's bytes, nothing after it: agave refuses a packet with bytes after
    /// the transaction.
    wire: &'a [u8],
    /// The forwarding policies, at most [`MAX_FORWARDING_POLICIES`].
    policies: &'a [Pubkey],
    x_request_id: Option<Uuid>,
    x_subscription_id: Option<Uuid>,
    /// The descriptor, its offsets into `wire`.
    meta: TxMeta,
}

impl<'a> Request<'a> {
    /// Reads where the transaction's fields are and checks that its policies fit a slot.
    /// Call it before claiming a slot, so a refused request never holds one.
    ///
    /// # Errors
    ///
    /// [`TooManyPolicies`] for more than [`MAX_FORWARDING_POLICIES`].
    ///
    /// # Panics
    ///
    /// Panics if the transaction is longer than [`MAX_TRANSACTION_BYTES`]; ingress refuses
    /// any longer than `PACKET_DATA_SIZE`, the same limit.
    pub fn new<D: TransactionData>(
        view: &'a SanitizedTransactionView<D>,
        policies: &'a [Pubkey],
        x_request_id: Option<Uuid>,
        x_subscription_id: Option<Uuid>,
    ) -> Result<Self, TooManyPolicies> {
        if policies.len() > MAX_FORWARDING_POLICIES {
            return Err(TooManyPolicies {
                count: policies.len(),
            });
        }
        // Only the transaction: `data` ends where it does, whatever followed it.
        let wire = view.data();
        assert!(
            wire.len() <= MAX_TRANSACTION_BYTES,
            "a {}-byte transaction does not fit a request slot",
            wire.len()
        );
        // The view's slices point into `wire`, so their distance from its start is the
        // field's offset; under `MAX_TRANSACTION_BYTES`, checked above, so it fits a `u16`.
        let offset_of = |field: *const u8| (field.addr() - wire.as_ptr().addr()) as u16;
        // Sanitize passed, so there is at least one signature (every message version needs
        // a writable signing fee payer) and no more signatures than static keys.
        let signature_offset = offset_of(view.signatures()[0].as_ref().as_ptr());
        let signer_offset = offset_of(view.static_account_keys()[0].as_ref().as_ptr());
        let blockhash_offset = offset_of(view.recent_blockhash().as_ref().as_ptr());
        let mut flags = 0;
        if uses_durable_nonce(view) {
            flags |= DURABLE_NONCE;
        }
        if x_request_id.is_some() {
            flags |= HAS_REQUEST_ID;
        }
        if x_subscription_id.is_some() {
            flags |= HAS_SUBSCRIPTION_ID;
        }
        Ok(Self {
            wire,
            policies,
            x_request_id,
            x_subscription_id,
            meta: TxMeta {
                signature_offset,
                signer_offset,
                blockhash_offset,
                // At most `MAX_FORWARDING_POLICIES` (16), checked above.
                policy_count: policies.len() as u8,
                flags,
            },
        })
    }

    /// The transaction's first signature, the one a client is answered with.
    pub fn signature(&self) -> Signature {
        read_signature(self.wire, self.meta.signature_offset)
    }

    /// Writes the request into `slot` and hands it to the sender thread: the transaction
    /// at the slot's start, the policies at [`POLICIES_OFFSET`], the client ids after them,
    /// and the descriptor with the transaction's length.
    ///
    /// # Panics
    ///
    /// Panics if the slot is shorter than [`REQUEST_SLOT_SIZE`].
    pub fn publish(&self, mut slot: ClaimedSlot<'_, '_, TxMeta>) {
        self.write(slot.buf_mut());
        slot.publish(self.wire.len(), self.meta);
    }

    /// [`Request::publish`]'s writes, without the publish.
    fn write(&self, buf: &mut [u8]) {
        assert!(
            buf.len() >= REQUEST_SLOT_SIZE as usize,
            "request slot too small"
        );
        buf[..self.wire.len()].copy_from_slice(self.wire);
        for (index, policy) in self.policies.iter().enumerate() {
            let start = POLICIES_OFFSET + index * PUBKEY_BYTES;
            buf[start..start + PUBKEY_BYTES].copy_from_slice(policy.as_ref());
        }
        // An absent id is not written: its flag is clear, so the bytes left there by an
        // earlier request are never read.
        if let Some(id) = self.x_request_id {
            buf[CLIENT_IDS_OFFSET..CLIENT_IDS_OFFSET + UUID_BYTES].copy_from_slice(id.as_bytes());
        }
        if let Some(id) = self.x_subscription_id {
            let start = CLIENT_IDS_OFFSET + UUID_BYTES;
            buf[start..start + UUID_BYTES].copy_from_slice(id.as_bytes());
        }
    }
}

/// A request popped from the request link, read in place from its slot: each accessor
/// reads only the bytes it returns, so a request dropped as expired or duplicate never
/// touches its policies or client ids.
///
/// # Examples
///
/// ```ignore
/// let received = requests.pop()?;
/// let request = RequestView::new(requests.slot_bytes(received.slot), &received);
/// if !is_expired(&request.recent_blockhash(), request.durable_nonce()) {
///     send(request.wire(), request.policies());
/// }
/// requests.release(received.slot);
/// ```
#[derive(Debug, Clone, Copy)]
pub struct RequestView<'a> {
    /// The whole slot.
    slot: &'a [u8],
    /// The transaction's length, from the slot's start.
    len: usize,
    meta: TxMeta,
}

impl<'a> RequestView<'a> {
    /// The request in `slot`, which `received` describes.
    ///
    /// # Panics
    ///
    /// Panics if `slot` is shorter than [`REQUEST_SLOT_SIZE`].
    pub fn new(slot: &'a [u8], received: &Received<TxMeta>) -> Self {
        assert!(
            slot.len() >= REQUEST_SLOT_SIZE as usize,
            "request slot too small"
        );
        Self {
            slot,
            len: received.len as usize,
            meta: received.meta,
        }
    }

    /// The transaction's wire bytes.
    pub fn wire(&self) -> &'a [u8] {
        &self.slot[..self.len]
    }

    /// The transaction's first signature.
    pub fn signature(&self) -> Signature {
        read_signature(self.slot, self.meta.signature_offset)
    }

    /// The fee payer: the first static account key.
    pub fn signer(&self) -> Pubkey {
        Pubkey::new_from_array(read_array(self.slot, self.meta.signer_offset.into()))
    }

    /// The blockhash the transaction was built on, to drop it once expired.
    pub fn recent_blockhash(&self) -> Hash {
        Hash::new_from_array(read_array(self.slot, self.meta.blockhash_offset.into()))
    }

    /// The transaction uses a durable nonce, so its blockhash says nothing about expiry.
    pub const fn durable_nonce(&self) -> bool {
        self.meta.flags & DURABLE_NONCE != 0
    }

    /// The client's `x-request-id` header, if it sent a valid UUID.
    pub fn x_request_id(&self) -> Option<Uuid> {
        (self.meta.flags & HAS_REQUEST_ID != 0)
            .then(|| Uuid::from_bytes(read_array(self.slot, CLIENT_IDS_OFFSET)))
    }

    /// The client's `x-subscription-id` header, if it sent a valid UUID.
    pub fn x_subscription_id(&self) -> Option<Uuid> {
        (self.meta.flags & HAS_SUBSCRIPTION_ID != 0)
            .then(|| Uuid::from_bytes(read_array(self.slot, CLIENT_IDS_OFFSET + UUID_BYTES)))
    }

    /// How many forwarding policies the request carries, at most
    /// [`MAX_FORWARDING_POLICIES`].
    pub const fn policy_count(&self) -> u8 {
        self.meta.policy_count
    }

    /// The forwarding policies, in the order the client gave them.
    pub fn policies(&self) -> impl Iterator<Item = Pubkey> + 'a {
        let slot = self.slot;
        (0..usize::from(self.meta.policy_count)).map(move |index| {
            Pubkey::new_from_array(read_array(slot, POLICIES_OFFSET + index * PUBKEY_BYTES))
        })
    }

    /// Every field, copied out, to compare in tests.
    #[cfg(test)]
    pub(crate) fn fields(&self) -> RequestFields {
        RequestFields {
            signature: self.signature(),
            signer: self.signer(),
            recent_blockhash: self.recent_blockhash(),
            durable_nonce: self.durable_nonce(),
            x_request_id: self.x_request_id(),
            x_subscription_id: self.x_subscription_id(),
            policy_count: self.policy_count(),
        }
    }
}

/// A request's fields, as [`RequestView::fields`] copies them out.
#[cfg(test)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct RequestFields {
    pub signature: Signature,
    pub signer: Pubkey,
    pub recent_blockhash: Hash,
    pub durable_nonce: bool,
    pub x_request_id: Option<Uuid>,
    pub x_subscription_id: Option<Uuid>,
    pub policy_count: u8,
}

/// A signed legacy transfer and its wire bytes, for a test that needs a real request to
/// publish.
#[cfg(test)]
pub(crate) fn test_transfer() -> (solana_transaction::versioned::VersionedTransaction, Vec<u8>) {
    use {
        solana_keypair::Keypair,
        solana_message::{Message, VersionedMessage},
        solana_signer::Signer,
        solana_system_interface::instruction::transfer,
        solana_transaction::versioned::VersionedTransaction,
    };
    let payer = Keypair::new();
    let message = Message::new_with_blockhash(
        &[transfer(&payer.pubkey(), &Pubkey::new_unique(), 1)],
        Some(&payer.pubkey()),
        &Hash::new_unique(),
    );
    let transaction =
        VersionedTransaction::try_new(VersionedMessage::Legacy(message), &[&payer]).unwrap();
    let wire = wincode::serialize(&transaction).unwrap();
    (transaction, wire)
}

/// The signature at `offset` in `bytes`.
fn read_signature(bytes: &[u8], offset: u16) -> Signature {
    Signature::from(read_array::<SIGNATURE_BYTES>(bytes, offset.into()))
}

/// The `N` bytes at `offset` in `bytes`.
fn read_array<const N: usize>(bytes: &[u8], offset: usize) -> [u8; N] {
    let mut array = [0u8; N];
    array.copy_from_slice(&bytes[offset..offset + N]);
    array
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
    use {
        super::*,
        crate::{
            link::slot_link::{LinkConsumer, LinkProducer, leaked_slot_link},
            transaction::SANITIZE_CONFIG,
        },
        solana_hash::Hash,
        solana_keypair::Keypair,
        solana_message::{
            MessageHeader, VersionedMessage, compiled_instruction::CompiledInstruction, v0, v1,
        },
        solana_signer::Signer,
        solana_system_interface::instruction::{advance_nonce_account, transfer},
        solana_transaction::versioned::VersionedTransaction,
    };

    fn wire(transaction: &VersionedTransaction) -> Vec<u8> {
        wincode::serialize(transaction).unwrap()
    }

    fn sanitized(wire: &[u8]) -> SanitizedTransactionView<&[u8]> {
        SanitizedTransactionView::try_new_sanitized(wire, &SANITIZE_CONFIG).unwrap()
    }

    fn legacy_transaction() -> VersionedTransaction {
        test_transfer().0
    }

    fn v0_transaction() -> VersionedTransaction {
        let payer = Keypair::new();
        let message = v0::Message::try_compile(
            &payer.pubkey(),
            &[transfer(&payer.pubkey(), &Pubkey::new_unique(), 1)],
            &[],
            Hash::new_unique(),
        )
        .unwrap();
        VersionedTransaction::try_new(VersionedMessage::V0(message), &[&payer]).unwrap()
    }

    /// A v1 transaction, whose signatures follow the message, with `data_bytes` of
    /// instruction data to push them further from the start. Not signed: sanitize does not
    /// check signatures.
    fn v1_transaction(data_bytes: usize) -> VersionedTransaction {
        VersionedTransaction {
            signatures: vec![Signature::from([7; 64])],
            message: VersionedMessage::V1(v1::Message {
                header: MessageHeader {
                    num_required_signatures: 1,
                    num_readonly_signed_accounts: 0,
                    num_readonly_unsigned_accounts: 1,
                },
                config: v1::TransactionConfig::default(),
                lifetime_specifier: Hash::new_unique(),
                account_keys: vec![Pubkey::new_unique(), Pubkey::new_unique()],
                instructions: vec![CompiledInstruction {
                    program_id_index: 1,
                    accounts: vec![0],
                    data: vec![0xAB; data_bytes],
                }],
            }),
        }
    }

    /// What a request built from `transaction` must read back as.
    fn expected(
        transaction: &VersionedTransaction,
        durable_nonce: bool,
        x_request_id: Option<Uuid>,
        x_subscription_id: Option<Uuid>,
        policy_count: u8,
    ) -> RequestFields {
        RequestFields {
            signature: transaction.signatures[0],
            signer: transaction.message.static_account_keys()[0],
            recent_blockhash: *transaction.message.recent_blockhash(),
            durable_nonce,
            x_request_id,
            x_subscription_id,
            policy_count,
        }
    }

    /// Publishes `request` on `producer` and pops it from `consumer`: its fields, wire
    /// bytes and policies, its slot released.
    fn round_trip(
        producer: &mut LinkProducer<'static, TxMeta>,
        consumer: &mut LinkConsumer<'static, TxMeta>,
        request: &Request<'_>,
    ) -> (RequestFields, Vec<u8>, Vec<Pubkey>) {
        request.publish(producer.claim().unwrap());
        let received = consumer.pop().unwrap();
        let view = RequestView::new(consumer.slot_bytes(received.slot), &received);
        let popped = (
            view.fields(),
            view.wire().to_vec(),
            view.policies().collect(),
        );
        consumer.release(received.slot);
        popped
    }

    #[test]
    fn every_version_reads_back_its_fields_policies_and_ids() {
        let (mut producer, mut consumer) = leaked_slot_link::<TxMeta>(1, REQUEST_SLOT_SIZE);
        let policies = [Pubkey::new_unique(), Pubkey::new_unique()];
        let ids = (Some(Uuid::from_u128(1)), Some(Uuid::from_u128(2)));
        for transaction in [legacy_transaction(), v0_transaction(), v1_transaction(3)] {
            let bytes = wire(&transaction);
            let view = sanitized(&bytes);
            let request = Request::new(&view, &policies, ids.0, ids.1).unwrap();
            assert_eq!(request.signature(), transaction.signatures[0]);
            let (fields, published, published_policies) =
                round_trip(&mut producer, &mut consumer, &request);
            assert_eq!(fields, expected(&transaction, false, ids.0, ids.1, 2));
            assert_eq!(published, bytes);
            assert_eq!(published_policies, policies);
        }
    }

    #[test]
    fn v1_signature_is_found_after_the_message() {
        let (mut producer, mut consumer) = leaked_slot_link::<TxMeta>(1, REQUEST_SLOT_SIZE);
        // Past legacy's 1232-byte limit, so the offset needs more than a byte.
        let transaction = v1_transaction(3_000);
        let bytes = wire(&transaction);
        let view = sanitized(&bytes);
        let request = Request::new(&view, &[], None, None).unwrap();
        assert!(usize::from(request.meta.signature_offset) > 3_000);
        let (fields, published, _) = round_trip(&mut producer, &mut consumer, &request);
        assert_eq!(fields, expected(&transaction, false, None, None, 0));
        assert_eq!(published, bytes);
    }

    #[test]
    fn durable_nonce_is_flagged() {
        let (mut producer, mut consumer) = leaked_slot_link::<TxMeta>(1, REQUEST_SLOT_SIZE);
        let payer = Keypair::new();
        let message = v0::Message::try_compile(
            &payer.pubkey(),
            &[
                advance_nonce_account(&Pubkey::new_unique(), &payer.pubkey()),
                transfer(&payer.pubkey(), &Pubkey::new_unique(), 1),
            ],
            &[],
            Hash::new_unique(),
        )
        .unwrap();
        let transaction =
            VersionedTransaction::try_new(VersionedMessage::V0(message), &[&payer]).unwrap();
        let bytes = wire(&transaction);
        let view = sanitized(&bytes);
        let request = Request::new(&view, &[], None, None).unwrap();
        let (fields, ..) = round_trip(&mut producer, &mut consumer, &request);
        assert_eq!(fields, expected(&transaction, true, None, None, 0));
    }

    #[test]
    fn each_client_id_is_read_only_when_sent() {
        let (mut producer, mut consumer) = leaked_slot_link::<TxMeta>(1, REQUEST_SLOT_SIZE);
        let transaction = v0_transaction();
        let bytes = wire(&transaction);
        let view = sanitized(&bytes);
        let (request_id, subscription_id) = (Uuid::from_u128(3), Uuid::from_u128(4));
        for ids in [
            (None, None),
            (Some(request_id), None),
            (None, Some(subscription_id)),
            (Some(request_id), Some(subscription_id)),
        ] {
            let request = Request::new(&view, &[], ids.0, ids.1).unwrap();
            let (fields, ..) = round_trip(&mut producer, &mut consumer, &request);
            assert_eq!(
                (fields.x_request_id, fields.x_subscription_id),
                ids,
                "{ids:?}"
            );
        }
    }

    #[test]
    fn ids_left_in_a_reused_slot_are_not_read() {
        let (mut producer, mut consumer) = leaked_slot_link::<TxMeta>(1, REQUEST_SLOT_SIZE);
        let transaction = v0_transaction();
        let bytes = wire(&transaction);
        let view = sanitized(&bytes);
        let (request_id, subscription_id) = (Uuid::from_u128(5), Uuid::from_u128(6));
        let with_ids = Request::new(&view, &[], Some(request_id), Some(subscription_id)).unwrap();
        round_trip(&mut producer, &mut consumer, &with_ids);

        // The one slot again, its old ids still in it.
        Request::new(&view, &[], None, None)
            .unwrap()
            .publish(producer.claim().unwrap());
        let received = consumer.pop().unwrap();
        let slot = consumer.slot_bytes(received.slot);
        assert_eq!(
            &slot[CLIENT_IDS_OFFSET..CLIENT_IDS_OFFSET + UUID_BYTES],
            request_id.as_bytes()
        );
        let view = RequestView::new(slot, &received);
        assert_eq!(view.x_request_id(), None);
        assert_eq!(view.x_subscription_id(), None);
    }

    #[test]
    fn the_most_policies_fit_and_one_more_is_refused() {
        let (mut producer, mut consumer) = leaked_slot_link::<TxMeta>(1, REQUEST_SLOT_SIZE);
        let transaction = v0_transaction();
        let bytes = wire(&transaction);
        let view = sanitized(&bytes);
        let most: Vec<_> = (0..MAX_FORWARDING_POLICIES)
            .map(|_| Pubkey::new_unique())
            .collect();
        let request = Request::new(&view, &most, None, None).unwrap();
        let (fields, published, policies) = round_trip(&mut producer, &mut consumer, &request);
        assert_eq!(usize::from(fields.policy_count), MAX_FORWARDING_POLICIES);
        assert_eq!(policies, most);
        assert_eq!(published, bytes, "the policies leave the transaction alone");

        let too_many = vec![Pubkey::new_unique(); MAX_FORWARDING_POLICIES + 1];
        assert_eq!(
            Request::new(&view, &too_many, None, None).unwrap_err(),
            TooManyPolicies {
                count: MAX_FORWARDING_POLICIES + 1
            }
        );
    }

    #[test]
    fn bytes_after_the_transaction_are_not_published() {
        let (mut producer, mut consumer) = leaked_slot_link::<TxMeta>(1, REQUEST_SLOT_SIZE);
        let transaction = v0_transaction();
        let bytes = wire(&transaction);
        let mut padded = bytes.clone();
        padded.extend_from_slice(&[0xCD; 10]);
        let (view, _) = SanitizedTransactionView::try_new_sanitized_from_prefix(
            padded.as_slice(),
            &SANITIZE_CONFIG,
        )
        .unwrap();
        let request = Request::new(&view, &[], None, None).unwrap();
        let (_, published, _) = round_trip(&mut producer, &mut consumer, &request);
        assert_eq!(published, bytes);
    }

    #[test]
    #[should_panic(expected = "request slot too small")]
    fn writing_into_a_short_slot_panics() {
        let bytes = wire(&v0_transaction());
        let view = sanitized(&bytes);
        let request = Request::new(&view, &[], None, None).unwrap();
        request.write(&mut vec![0u8; REQUEST_SLOT_SIZE as usize - 1]);
    }

    #[test]
    #[should_panic(expected = "request slot too small")]
    fn reading_a_short_slot_panics() {
        let bytes = wire(&v0_transaction());
        let view = sanitized(&bytes);
        let received = Received {
            slot: 0,
            len: bytes.len() as u32,
            meta: Request::new(&view, &[], None, None).unwrap().meta,
        };
        RequestView::new(&[0u8; REQUEST_SLOT_SIZE as usize - 1], &received);
    }
}
