//! The one sequence every transaction request goes through, whichever endpoint it came to:
//! JSON-RPC `sendTransaction`, `/api/v1/send-via-tip`, and the plain API's text and raw
//! bodies.
//!
//! ```ignore
//! let signature = submitter.submit(Submission {
//!     input: Input::Text(EncodedText { text: &data, encoding }),
//!     require_tip: route == RpcRoute::SendViaTip,
//!     preflight_requested: !config.skip_preflight,
//!     policies: &config.forwarding_policies,
//!     ids,
//! })?;
//! ```
//!
//! # Contract
//!
//! - **One order of checks, the first failure wins:** the bytes (a raw body's size, or the
//!   text decoded), agave's legacy/v0 size limit, parsing, the tip when required, preflight
//!   when refused, sanitize, the number of policies, and last a request slot.
//! - **A request slot is claimed only for a transaction that passed every check,** so a
//!   full link never hides why a transaction is refused, and a refused one never holds a
//!   slot. Busy is the last answer, not the first.
//! - **Only the transaction is published,** never the bytes after it: agave's signature
//!   verification discards a packet the transaction does not fill exactly.
//! - **Errors say what failed, not how to word it:** [`SubmitError`]'s `Display` is the
//!   JSON-RPC wording; the plain API words two of them as jet's does.

use {
    super::{
        BUSY_MESSAGE, MALFORMED_TRANSACTION, SANITIZE_FAILED, http::ClientIds, refusal::RefusalKind,
    },
    crate::{
        decode::{DECODE_BUFFER_BYTES, DecodeError, decode_transaction, transaction_type_name},
        link::slot_link::LinkProducer,
        messages::{self, MAX_FORWARDING_POLICIES, TooManyPolicies, TxMeta},
        transaction::{
            MAX_LEGACY_OR_V0_BYTES, SANITIZE_CONFIG, TipAddresses, is_oversized_legacy_or_v0,
            uses_durable_nonce,
        },
    },
    agave_transaction_view::transaction_view::UnsanitizedTransactionView,
    solana_pubkey::Pubkey,
    solana_signature::Signature,
    solana_transaction_status_client_types::TransactionBinaryEncoding,
    std::sync::Arc,
    yellowstone_jet::{metrics::jet as jet_metrics, tip::MinTipLamports},
    yellowstone_jet_tpu_client::core::PACKET_DATA_SIZE,
};

/// Where a request's transaction comes from.
#[derive(Debug, Clone, Copy)]
pub(super) enum Input<'r> {
    /// Wire bytes: the plain API's `application/octet-stream` body.
    Wire(&'r [u8]),
    /// Encoded text: JSON-RPC `data`, or the plain API's text body.
    Text(EncodedText<'r>),
}

/// A transaction as text, in base58 or base64.
#[derive(Debug, Clone, Copy)]
pub(super) struct EncodedText<'r> {
    /// The text, trimmed by the plain API, as given by JSON-RPC.
    pub text: &'r str,
    /// Its encoding.
    pub encoding: TransactionBinaryEncoding,
}

/// One transaction request: the transaction, what its endpoint requires of it, and what
/// travels with it to the sender thread.
#[derive(Debug, Clone, Copy)]
pub(super) struct Submission<'r> {
    /// The transaction.
    pub input: Input<'r>,
    /// It must tip an allowed address (`/api/v1/send-via-tip`).
    pub require_tip: bool,
    /// The client asked for preflight, refused when jet is set to fail on it. The plain API
    /// never asks.
    pub preflight_requested: bool,
    /// Its forwarding policies.
    pub policies: &'r [Pubkey],
    /// The client's request and subscription ids.
    pub ids: ClientIds,
}

/// Why [`Submitter::submit`] refused a transaction, one variant per check. `Display` is the
/// JSON-RPC message, jet's wording.
#[derive(Debug, thiserror::Error)]
pub(super) enum SubmitError {
    /// The text does not decode, or decodes to more than `PACKET_DATA_SIZE` bytes.
    #[error("{0}")]
    Decode(#[from] DecodeError),
    /// A raw body over `PACKET_DATA_SIZE`, jet's limit.
    #[error(
        "invalid transaction: transaction size {size} exceeds maximum allowed size of \
         {PACKET_DATA_SIZE} bytes"
    )]
    TooLarge {
        /// The body's length.
        size: usize,
    },
    /// A legacy or v0 transaction longer than agave's leaders take, trailing bytes included.
    #[error(
        "invalid transaction: transaction size {size} exceeds maximum allowed size of \
         {MAX_LEGACY_OR_V0_BYTES} bytes for legacy and v0 transactions"
    )]
    OversizedLegacyOrV0 {
        /// The raw body's or decoded text's length.
        size: usize,
    },
    /// The bytes do not start with a transaction.
    #[error(
        "failed to deserialize {}: {MALFORMED_TRANSACTION}",
        transaction_type_name()
    )]
    Malformed,
    /// A tip is required and no tipping address is configured.
    #[error("send-via-tip is disabled: no tipping address is configured")]
    TipDisabled,
    /// A tip is required and no instruction pays one.
    #[error(
        "transaction must transfer at least {min_lamports} lamports to an allowed tipping \
         address"
    )]
    MissingTip {
        /// The smallest tip, at least one lamport.
        min_lamports: u64,
    },
    /// The client asked for preflight, which jet is set to refuse.
    #[error("preflight check is not supported")]
    PreflightNotSupported,
    /// The transaction fails `sanitize`.
    #[error("invalid transaction: {SANITIZE_FAILED}")]
    SanitizeFailed,
    /// More forwarding policies than a request slot holds.
    #[error("invalid parameters: {0}")]
    TooManyPolicies(#[from] TooManyPolicies),
    /// Every request slot is in flight: the sender has not caught up.
    #[error("{BUSY_MESSAGE}")]
    Busy,
}

impl SubmitError {
    /// Which kind of refusal it is, for the JSON-RPC code, the HTTP status and the metrics.
    ///
    /// # Returns
    ///
    /// [`RefusalKind::Busy`] when busy, [`RefusalKind::PreflightNotSupported`] for
    /// preflight, [`RefusalKind::InvalidTransaction`] for a transaction too large or failing
    /// sanitize, and [`RefusalKind::InvalidParams`] for the rest, as jet's
    /// `TransactionHandlerError` classes them.
    pub(super) const fn kind(&self) -> RefusalKind {
        match self {
            Self::Busy => RefusalKind::Busy,
            Self::PreflightNotSupported => RefusalKind::PreflightNotSupported,
            Self::TooLarge { .. } | Self::OversizedLegacyOrV0 { .. } | Self::SanitizeFailed => {
                RefusalKind::InvalidTransaction
            }
            Self::Decode(_)
            | Self::Malformed
            | Self::TipDisabled
            | Self::MissingTip { .. }
            | Self::TooManyPolicies(_) => RefusalKind::InvalidParams,
        }
    }
}

/// A refused transaction: why, and its signature once it was parsed, for the logs.
#[derive(Debug)]
pub(super) struct Rejection {
    /// Why.
    pub error: SubmitError,
    /// The first signature, if the transaction was parsed far enough to have one.
    pub signature: Option<Signature>,
}

impl From<SubmitError> for Rejection {
    fn from(error: SubmitError) -> Self {
        Self {
            error,
            signature: None,
        }
    }
}

/// Runs the checks every transaction request goes through and publishes each accepted
/// transaction on the request link.
///
/// # Examples
///
/// ```ignore
/// let mut submitter = Submitter::new(requests, None, min_tip_lamports, true);
/// let signature = submitter.submit(Submission {
///     input: Input::Wire(body),
///     require_tip: false,
///     preflight_requested: false,
///     policies: &[],
///     ids,
/// })?;
/// ```
pub(super) struct Submitter<'a> {
    /// The producing end of the request link to the sender thread.
    requests: LinkProducer<'a, TxMeta>,
    /// Addresses a tip may go to; [`None`] refuses every transaction that requires one.
    tip_addresses: Option<TipAddresses>,
    /// The smallest tip, shared with the admin thread.
    min_tip_lamports: Arc<MinTipLamports>,
    /// Refuse transactions whose client asked for preflight.
    fail_on_preflight: bool,
    /// Where text is decoded, [`DECODE_BUFFER_BYTES`] long, allocated once at startup; the
    /// transaction is copied into a request slot once it passes.
    decoded: Box<[u8]>,
}

impl<'a> Submitter<'a> {
    /// Builds the submitter; its decode buffer is its only allocation.
    ///
    /// # Arguments
    ///
    /// * `requests` - The request link's producing end, slots at least
    ///   `messages::REQUEST_SLOT_SIZE` (checked by the handler).
    /// * `tip_addresses` - Where a required tip may go; [`None`] refuses them all.
    /// * `min_tip_lamports` - The smallest tip, shared with the admin thread.
    /// * `fail_on_preflight` - Refuse transactions whose client asked for preflight.
    ///
    /// # Returns
    ///
    /// The submitter.
    pub(super) fn new(
        requests: LinkProducer<'a, TxMeta>,
        tip_addresses: Option<TipAddresses>,
        min_tip_lamports: Arc<MinTipLamports>,
        fail_on_preflight: bool,
    ) -> Self {
        Self {
            requests,
            tip_addresses,
            min_tip_lamports,
            fail_on_preflight,
            decoded: vec![0; DECODE_BUFFER_BYTES].into_boxed_slice(),
        }
    }

    /// Checks one transaction request and, if every check passes, publishes its transaction
    /// on the request link. A failed decode or parse is counted in jet's metrics.
    ///
    /// # Arguments
    ///
    /// * `submission` - The transaction, what its endpoint requires, and its policies and
    ///   ids.
    ///
    /// # Returns
    ///
    /// The transaction's signature once it is on the request link.
    ///
    /// # Errors
    ///
    /// A [`Rejection`] for the first check that fails, in the module's order; its
    /// [`SubmitError::Busy`] only once every other check passed.
    pub(super) fn submit(&mut self, submission: Submission<'_>) -> Result<Signature, Rejection> {
        let wire: &[u8] = match submission.input {
            Input::Wire(body) => {
                if body.len() > PACKET_DATA_SIZE {
                    return Err(SubmitError::TooLarge { size: body.len() }.into());
                }
                body
            }
            Input::Text(EncodedText { text, encoding }) => {
                let decoded_bytes =
                    decode_transaction(text, encoding, &mut self.decoded).map_err(|error| {
                        jet_metrics::increment_transaction_decode_error(error.metric_label());
                        SubmitError::Decode(error)
                    })?;
                &self.decoded[..decoded_bytes]
            }
        };
        // Before parsing: the view refuses most oversized transactions as malformed.
        if is_oversized_legacy_or_v0(wire) {
            return Err(SubmitError::OversizedLegacyOrV0 { size: wire.len() }.into());
        }
        let (view, transaction_bytes) =
            UnsanitizedTransactionView::try_new_unsanitized_from_prefix(wire).map_err(|_| {
                jet_metrics::increment_transaction_deserialize_error("transaction_view");
                SubmitError::Malformed
            })?;
        let signature = view.signatures().first().copied();
        let reject = |error| Rejection { error, signature };

        if submission.require_tip {
            check_tip(self.tip_addresses.as_ref(), &self.min_tip_lamports, &view)
                .map_err(reject)?;
        }
        if submission.preflight_requested && self.fail_on_preflight {
            return Err(reject(SubmitError::PreflightNotSupported));
        }
        let view = view
            .sanitize(&SANITIZE_CONFIG)
            .map_err(|_| reject(SubmitError::SanitizeFailed))?;
        let policies = submission.policies;
        if policies.len() > MAX_FORWARDING_POLICIES {
            return Err(reject(
                TooManyPolicies {
                    count: policies.len(),
                }
                .into(),
            ));
        }
        // Sanitize passed, so there is at least one signature (every message version needs
        // a writable signing fee payer) and no more signatures than static keys.
        let meta = TxMeta {
            signature: view.signatures()[0],
            signer: view.static_account_keys()[0],
            recent_blockhash: *view.recent_blockhash(),
            durable_nonce: uses_durable_nonce(&view),
            x_request_id: submission.ids.x_request_id,
            x_subscription_id: submission.ids.x_subscription_id,
            // At most `MAX_FORWARDING_POLICIES` (16), checked above.
            policy_count: policies.len() as u8,
        };

        let Some(mut slot) = self.requests.claim() else {
            return Err(reject(SubmitError::Busy));
        };
        // Only the transaction: agave refuses a packet with bytes after it.
        slot.buf_mut()[..transaction_bytes].copy_from_slice(&wire[..transaction_bytes]);
        messages::write_policies(slot.buf_mut(), policies)
            .expect("more policies than a slot holds are refused above");
        slot.publish(transaction_bytes, meta);
        Ok(meta.signature)
    }
}

/// Checks that a transaction tips an allowed address, as jet's `RpcServerImpl::check_tip`.
///
/// # Arguments
///
/// * `tip_addresses` - Where a tip may go; [`None`] refuses every transaction.
/// * `min_tip_lamports` - The smallest tip, read once so the check and the message agree.
/// * `view` - The transaction, not yet sanitized: jet checks the tip first.
///
/// # Errors
///
/// [`SubmitError::TipDisabled`] without tipping addresses; [`SubmitError::MissingTip`] when
/// no instruction transfers at least the smallest tip (and at least one lamport) to one.
fn check_tip(
    tip_addresses: Option<&TipAddresses>,
    min_tip_lamports: &MinTipLamports,
    view: &UnsanitizedTransactionView<&[u8]>,
) -> Result<(), SubmitError> {
    let Some(tip_addresses) = tip_addresses else {
        return Err(SubmitError::TipDisabled);
    };
    let min_tip_lamports = min_tip_lamports.get();
    if tip_addresses.find_tip(view, min_tip_lamports).is_none() {
        return Err(SubmitError::MissingTip {
            min_lamports: min_tip_lamports.max(1),
        });
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use {
        super::*,
        crate::{
            link::slot_link::{LinkConsumer, leaked_slot_link},
            messages::REQUEST_SLOT_SIZE,
        },
        base64::{Engine as _, prelude::BASE64_STANDARD},
        solana_hash::Hash,
        solana_keypair::Keypair,
        solana_message::{VersionedMessage, v0},
        solana_signer::Signer,
        solana_system_interface::instruction::transfer,
        solana_transaction::versioned::VersionedTransaction,
        uuid::Uuid,
    };

    const MIN_TIP_LAMPORTS: u64 = 1_000;

    /// A submitter on a request link of `slot_count` slots, with `tip` as its one tipping
    /// address, failing on preflight.
    fn submitter(
        slot_count: u32,
        tip: Pubkey,
    ) -> (Submitter<'static>, LinkConsumer<'static, TxMeta>) {
        let (requests, consumer) = leaked_slot_link::<TxMeta>(slot_count, REQUEST_SLOT_SIZE);
        let tip_addresses = TipAddresses::parse(&tip.to_string()).unwrap();
        let submitter = Submitter::new(
            requests,
            Some(tip_addresses),
            Arc::new(MinTipLamports::new(MIN_TIP_LAMPORTS)),
            true,
        );
        (submitter, consumer)
    }

    /// A signed v0 transaction paying `lamports` to `destination`.
    fn transaction_to(destination: Pubkey, lamports: u64) -> VersionedTransaction {
        let payer = Keypair::new();
        let message = v0::Message::try_compile(
            &payer.pubkey(),
            &[transfer(&payer.pubkey(), &destination, lamports)],
            &[],
            Hash::new_unique(),
        )
        .unwrap();
        VersionedTransaction::try_new(VersionedMessage::V0(message), &[&payer]).unwrap()
    }

    fn any_transaction() -> VersionedTransaction {
        transaction_to(Pubkey::new_unique(), 1)
    }

    /// A transaction that parses and fails sanitize: its instruction names a program index
    /// past the keys.
    fn unsanitary_transaction() -> VersionedTransaction {
        let mut transaction = any_transaction();
        let VersionedMessage::V0(message) = &mut transaction.message else {
            unreachable!("built as v0")
        };
        message.instructions[0].program_id_index = 200;
        transaction
    }

    fn wire(transaction: &VersionedTransaction) -> Vec<u8> {
        wincode::serialize(transaction).unwrap()
    }

    /// A submission of `input` with no tip, no preflight, no policies and no ids.
    fn plain(input: Input<'_>) -> Submission<'_> {
        Submission {
            input,
            require_tip: false,
            preflight_requested: false,
            policies: &[],
            ids: ClientIds {
                x_request_id: None,
                x_subscription_id: None,
            },
        }
    }

    /// Pops the next request: its descriptor, bytes and policies.
    fn pop(consumer: &mut LinkConsumer<'static, TxMeta>) -> Option<(TxMeta, Vec<u8>, Vec<Pubkey>)> {
        let received = consumer.pop()?;
        let popped = (
            received.meta,
            consumer.payload(&received).to_vec(),
            messages::read_policies(
                consumer.slot_bytes(received.slot),
                received.meta.policy_count,
            )
            .collect(),
        );
        consumer.release(received.slot);
        Some(popped)
    }

    #[test]
    fn wire_and_text_publish_the_transaction_with_its_descriptor_and_policies() {
        let (mut submitter, mut consumer) = submitter(4, Pubkey::new_unique());
        let transaction = any_transaction();
        let bytes = wire(&transaction);
        let base64 = BASE64_STANDARD.encode(&bytes);
        let base58 = bs58::encode(&bytes).into_string();
        let policies = [Pubkey::new_unique(), Pubkey::new_unique()];
        let ids = ClientIds {
            x_request_id: Some(Uuid::new_v4()),
            x_subscription_id: Some(Uuid::new_v4()),
        };
        let inputs = [
            Input::Wire(&bytes),
            Input::Text(EncodedText {
                text: &base64,
                encoding: TransactionBinaryEncoding::Base64,
            }),
            Input::Text(EncodedText {
                text: &base58,
                encoding: TransactionBinaryEncoding::Base58,
            }),
        ];
        for input in inputs {
            let signature = submitter
                .submit(Submission {
                    policies: &policies,
                    ids,
                    ..plain(input)
                })
                .unwrap();
            assert_eq!(signature, transaction.signatures[0]);
            let (meta, published, published_policies) = pop(&mut consumer).unwrap();
            assert_eq!(published, bytes);
            assert_eq!(published_policies, policies);
            assert_eq!(meta.signature, transaction.signatures[0]);
            assert_eq!(meta.signer, transaction.message.static_account_keys()[0]);
            assert_eq!(
                meta.recent_blockhash,
                *transaction.message.recent_blockhash()
            );
            assert!(!meta.durable_nonce);
            assert_eq!(meta.x_request_id, ids.x_request_id);
            assert_eq!(meta.x_subscription_id, ids.x_subscription_id);
            assert_eq!(meta.policy_count, 2);
        }
    }

    #[test]
    fn bytes_after_the_transaction_are_never_published() {
        let (mut submitter, mut consumer) = submitter(4, Pubkey::new_unique());
        let transaction = any_transaction();
        let mut padded = wire(&transaction);
        padded.extend_from_slice(&[0xAB; 10]);
        let base64 = BASE64_STANDARD.encode(&padded);
        for input in [
            Input::Wire(&padded),
            Input::Text(EncodedText {
                text: &base64,
                encoding: TransactionBinaryEncoding::Base64,
            }),
        ] {
            submitter.submit(plain(input)).unwrap();
            assert_eq!(pop(&mut consumer).unwrap().1, wire(&transaction));
        }
    }

    #[test]
    fn each_check_refuses_with_its_error() {
        let tip = Pubkey::new_unique();
        let (mut submitter, mut consumer) = submitter(4, tip);
        let error = |submitter: &mut Submitter<'_>, submission| {
            submitter.submit(submission).unwrap_err().error
        };

        let too_large = vec![1u8; PACKET_DATA_SIZE + 1];
        assert!(matches!(
            error(&mut submitter, plain(Input::Wire(&too_large))),
            SubmitError::TooLarge { size } if size == PACKET_DATA_SIZE + 1
        ));
        assert!(matches!(
            error(
                &mut submitter,
                plain(Input::Text(EncodedText {
                    text: "!!!",
                    encoding: TransactionBinaryEncoding::Base64,
                }))
            ),
            SubmitError::Decode(DecodeError::InvalidBase64 { .. })
        ));
        let oversized = vec![1u8; MAX_LEGACY_OR_V0_BYTES + 1];
        assert!(matches!(
            error(&mut submitter, plain(Input::Wire(&oversized))),
            SubmitError::OversizedLegacyOrV0 { size } if size == MAX_LEGACY_OR_V0_BYTES + 1
        ));
        assert!(matches!(
            error(&mut submitter, plain(Input::Wire(&[0xFF; 64]))),
            SubmitError::Malformed
        ));

        let untipped = wire(&any_transaction());
        assert!(matches!(
            error(
                &mut submitter,
                Submission {
                    require_tip: true,
                    ..plain(Input::Wire(&untipped))
                }
            ),
            SubmitError::MissingTip {
                min_lamports: MIN_TIP_LAMPORTS
            }
        ));
        assert!(matches!(
            error(
                &mut submitter,
                Submission {
                    preflight_requested: true,
                    ..plain(Input::Wire(&untipped))
                }
            ),
            SubmitError::PreflightNotSupported
        ));
        let unsanitary = wire(&unsanitary_transaction());
        assert!(matches!(
            error(&mut submitter, plain(Input::Wire(&unsanitary))),
            SubmitError::SanitizeFailed
        ));
        let seventeen = [Pubkey::new_unique(); MAX_FORWARDING_POLICIES + 1];
        assert!(matches!(
            error(
                &mut submitter,
                Submission {
                    policies: &seventeen,
                    ..plain(Input::Wire(&untipped))
                }
            ),
            SubmitError::TooManyPolicies(TooManyPolicies { count: 17 })
        ));

        // A paid tip passes, and refusals took no slot.
        let tipped = wire(&transaction_to(tip, MIN_TIP_LAMPORTS));
        submitter
            .submit(Submission {
                require_tip: true,
                ..plain(Input::Wire(&tipped))
            })
            .unwrap();
        assert_eq!(pop(&mut consumer).unwrap().1, tipped);
        assert!(pop(&mut consumer).is_none());
    }

    #[test]
    fn without_tipping_addresses_a_required_tip_is_disabled() {
        let (requests, _consumer) = leaked_slot_link::<TxMeta>(1, REQUEST_SLOT_SIZE);
        let mut submitter = Submitter::new(requests, None, Arc::new(MinTipLamports::new(0)), true);
        let bytes = wire(&any_transaction());
        let rejection = submitter
            .submit(Submission {
                require_tip: true,
                ..plain(Input::Wire(&bytes))
            })
            .unwrap_err();
        assert!(matches!(rejection.error, SubmitError::TipDisabled));
        // A zero minimum is reported as one lamport, as jet's check requires.
        let (mut submitter, _consumer) = submitter_with_min_tip(0);
        let rejection = submitter
            .submit(Submission {
                require_tip: true,
                ..plain(Input::Wire(&bytes))
            })
            .unwrap_err();
        assert!(matches!(
            rejection.error,
            SubmitError::MissingTip { min_lamports: 1 }
        ));
    }

    fn submitter_with_min_tip(
        min_tip_lamports: u64,
    ) -> (Submitter<'static>, LinkConsumer<'static, TxMeta>) {
        let (requests, consumer) = leaked_slot_link::<TxMeta>(1, REQUEST_SLOT_SIZE);
        let tip_addresses = TipAddresses::parse(&Pubkey::new_unique().to_string()).unwrap();
        let submitter = Submitter::new(
            requests,
            Some(tip_addresses),
            Arc::new(MinTipLamports::new(min_tip_lamports)),
            true,
        );
        (submitter, consumer)
    }

    #[test]
    fn checks_run_in_order_and_the_first_failure_wins() {
        let (mut submitter, _consumer) = submitter(4, Pubkey::new_unique());
        let unsanitary = wire(&unsanitary_transaction());
        let seventeen = [Pubkey::new_unique(); MAX_FORWARDING_POLICIES + 1];
        // Untipped, asking for preflight, unsanitary and with too many policies: the tip.
        let all_wrong = Submission {
            require_tip: true,
            preflight_requested: true,
            policies: &seventeen,
            ..plain(Input::Wire(&unsanitary))
        };
        assert!(matches!(
            submitter.submit(all_wrong).unwrap_err().error,
            SubmitError::MissingTip { .. }
        ));
        let no_tip = Submission {
            require_tip: false,
            ..all_wrong
        };
        assert!(matches!(
            submitter.submit(no_tip).unwrap_err().error,
            SubmitError::PreflightNotSupported
        ));
        let no_preflight = Submission {
            preflight_requested: false,
            ..no_tip
        };
        assert!(matches!(
            submitter.submit(no_preflight).unwrap_err().error,
            SubmitError::SanitizeFailed
        ));
    }

    #[test]
    fn busy_comes_only_after_every_other_check() {
        let (mut submitter, mut consumer) = submitter(1, Pubkey::new_unique());
        let first = wire(&any_transaction());
        submitter.submit(plain(Input::Wire(&first))).unwrap();

        // The link is full: a refused transaction is still told why.
        assert!(matches!(
            submitter
                .submit(plain(Input::Wire(&[0xFF; 64])))
                .unwrap_err()
                .error,
            SubmitError::Malformed
        ));
        let unsanitary = wire(&unsanitary_transaction());
        assert!(matches!(
            submitter
                .submit(plain(Input::Wire(&unsanitary)))
                .unwrap_err()
                .error,
            SubmitError::SanitizeFailed
        ));
        // A valid one is busy, and carries its signature for the logs.
        let second = any_transaction();
        let rejection = submitter
            .submit(plain(Input::Wire(&wire(&second))))
            .unwrap_err();
        assert!(matches!(rejection.error, SubmitError::Busy));
        assert_eq!(rejection.signature, Some(second.signatures[0]));

        // Once the sender catches up, it goes through.
        assert_eq!(pop(&mut consumer).unwrap().1, first);
        submitter
            .submit(plain(Input::Wire(&wire(&second))))
            .unwrap();
    }

    #[test]
    fn the_signature_is_known_once_the_transaction_parses() {
        let (mut submitter, _consumer) = submitter(1, Pubkey::new_unique());
        let rejection = submitter
            .submit(plain(Input::Wire(&[0xFF; 64])))
            .unwrap_err();
        assert_eq!(rejection.signature, None);
        let unsanitary = unsanitary_transaction();
        let rejection = submitter
            .submit(plain(Input::Wire(&wire(&unsanitary))))
            .unwrap_err();
        assert_eq!(rejection.signature, Some(unsanitary.signatures[0]));
    }

    #[test]
    fn errors_display_jets_json_rpc_messages_and_map_to_jets_kinds() {
        let cases = [
            (
                SubmitError::TooLarge { size: 4097 },
                "invalid transaction: transaction size 4097 exceeds maximum allowed size of \
                 4096 bytes",
                RefusalKind::InvalidTransaction,
            ),
            (
                SubmitError::OversizedLegacyOrV0 { size: 1233 },
                "invalid transaction: transaction size 1233 exceeds maximum allowed size of \
                 1232 bytes for legacy and v0 transactions",
                RefusalKind::InvalidTransaction,
            ),
            (
                SubmitError::Malformed,
                "failed to deserialize solana_transaction::versioned::VersionedTransaction: \
                 malformed transaction",
                RefusalKind::InvalidParams,
            ),
            (
                SubmitError::TipDisabled,
                "send-via-tip is disabled: no tipping address is configured",
                RefusalKind::InvalidParams,
            ),
            (
                SubmitError::MissingTip { min_lamports: 5 },
                "transaction must transfer at least 5 lamports to an allowed tipping address",
                RefusalKind::InvalidParams,
            ),
            (
                SubmitError::PreflightNotSupported,
                "preflight check is not supported",
                RefusalKind::PreflightNotSupported,
            ),
            (
                SubmitError::SanitizeFailed,
                "invalid transaction: sanitize failed",
                RefusalKind::InvalidTransaction,
            ),
            (
                SubmitError::TooManyPolicies(TooManyPolicies { count: 17 }),
                "invalid parameters: 17 forwarding policies; the most is 16",
                RefusalKind::InvalidParams,
            ),
            (SubmitError::Busy, "server busy, retry", RefusalKind::Busy),
        ];
        for (error, message, kind) in cases {
            assert_eq!(error.to_string(), message);
            assert_eq!(error.kind(), kind, "{message}");
        }
        let decode = decode_transaction(
            "!!!",
            TransactionBinaryEncoding::Base64,
            &mut [0; DECODE_BUFFER_BYTES],
        )
        .unwrap_err();
        let text = decode.to_string();
        let error = SubmitError::Decode(decode);
        assert_eq!(error.to_string(), text);
        assert_eq!(error.kind(), RefusalKind::InvalidParams);
    }
}
