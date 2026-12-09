//! Decoding a transaction's base58 or base64 text into memory the caller provides, with the
//! limits and messages of jet's `decode_and_deserialize` (`yellowstone_jet::solana`), so a
//! request slot can receive the bytes without an allocation.
//!
//! ```ignore
//! let mut slot = requests.claim()?;
//! let decoded_bytes = decode_transaction(text, TransactionBinaryEncoding::Base64, slot.buf_mut())?;
//! let transaction = &slot.buf_mut()[..decoded_bytes];
//! ```
//!
//! # Contract
//!
//! - **The output must hold [`DECODE_BUFFER_BYTES`]:** any text within jet's encoded limits
//!   decodes to at most that many bytes, so the decoded length is always known exactly,
//!   even when it is over `PACKET_DATA_SIZE` and refused.
//! - **Refusals are jet's:** the same checks in the same order, the same messages
//!   ([`DecodeError`]'s `Display`) and the same metric labels
//!   ([`DecodeError::metric_label`]). Counting them is the caller's job.

use {
    base64::{DecodeSliceError, Engine as _, prelude::BASE64_STANDARD},
    solana_transaction::versioned::VersionedTransaction,
    solana_transaction_status_client_types::TransactionBinaryEncoding,
    std::any::type_name,
    yellowstone_jet_tpu_client::core::PACKET_DATA_SIZE,
};

/// Longest base58 text accepted: jet's `MAX_BASE58_SIZE`.
pub const MAX_BASE58_BYTES: usize = 5594;

/// Longest base64 text accepted: jet's `MAX_BASE64_SIZE`.
pub const MAX_BASE64_BYTES: usize = 5464;

/// Bytes [`decode_transaction`]'s output must hold. Base64 text of [`MAX_BASE64_BYTES`]
/// decodes to at most `5464 / 4 * 3 = 4098` bytes, the size base64's `decode_slice` asks
/// for; base58 digits of [`MAX_BASE58_BYTES`] make a number of at most 4097 bytes, and
/// leading zeros past the output are counted rather than written.
pub const DECODE_BUFFER_BYTES: usize = MAX_BASE64_BYTES.div_ceil(4) * 3;

const _: () = assert!(DECODE_BUFFER_BYTES > PACKET_DATA_SIZE);

/// The type jet names in its decoder's messages.
pub(crate) fn transaction_type_name() -> &'static str {
    type_name::<VersionedTransaction>()
}

/// Why a transaction's text was refused, worded as jet's decoder words it.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum DecodeError {
    /// The base58 text is longer than [`MAX_BASE58_BYTES`].
    #[error(
        "base58 encoded {} too large: {encoded_bytes} bytes (max: encoded/raw {MAX_BASE58_BYTES}/{PACKET_DATA_SIZE})",
        transaction_type_name()
    )]
    Base58TooLarge {
        /// The text's length.
        encoded_bytes: usize,
    },
    /// The text is not base58.
    #[error("invalid base58 encoding: {error:?}")]
    InvalidBase58 {
        /// bs58's error, printed with `Debug` as jet does.
        error: bs58::decode::Error,
    },
    /// The base64 text is longer than [`MAX_BASE64_BYTES`].
    #[error(
        "base64 encoded {} too large: {encoded_bytes} bytes (max: encoded/raw {MAX_BASE64_BYTES}/{PACKET_DATA_SIZE})",
        transaction_type_name()
    )]
    Base64TooLarge {
        /// The text's length.
        encoded_bytes: usize,
    },
    /// The text is not base64.
    #[error("invalid base64 encoding: {error:?}")]
    InvalidBase64 {
        /// base64's error, printed with `Debug` as jet does.
        error: base64::DecodeError,
    },
    /// The text decodes to more than `PACKET_DATA_SIZE` bytes.
    #[error(
        "decoded {} too large: {decoded_bytes} bytes (max: {PACKET_DATA_SIZE} bytes)",
        transaction_type_name()
    )]
    DecodedTooLarge {
        /// The decoded length.
        decoded_bytes: usize,
    },
}

impl DecodeError {
    /// The label jet counts this refusal under, in `increment_transaction_decode_error`.
    ///
    /// # Returns
    ///
    /// jet's label for the variant.
    pub const fn metric_label(&self) -> &'static str {
        match self {
            Self::Base58TooLarge { .. } => "base58_size_exceeded",
            Self::InvalidBase58 { .. } => "invalid_base58",
            Self::Base64TooLarge { .. } => "base64_size_exceeded",
            Self::InvalidBase64 { .. } => "invalid_base64",
            Self::DecodedTooLarge { .. } => "decoded_size_exceeded",
        }
    }
}

/// Decodes a transaction's text into `output`, with jet's checks: the text's length, its
/// encoding, then the decoded length.
///
/// # Arguments
///
/// * `encoded` - The transaction's text.
/// * `encoding` - Base58 or base64.
/// * `output` - Where the bytes go: at least [`DECODE_BUFFER_BYTES`], such as a request slot.
///   Bytes past the decoded length may be overwritten.
///
/// # Returns
///
/// The decoded length, at most `PACKET_DATA_SIZE`; the transaction is `&output[..length]`.
///
/// # Errors
///
/// The first [`DecodeError`] that applies, in jet's order.
///
/// # Panics
///
/// Panics if `output` is shorter than [`DECODE_BUFFER_BYTES`].
pub fn decode_transaction(
    encoded: &str,
    encoding: TransactionBinaryEncoding,
    output: &mut [u8],
) -> Result<usize, DecodeError> {
    assert!(
        output.len() >= DECODE_BUFFER_BYTES,
        "decode output is {} bytes, needs {DECODE_BUFFER_BYTES}",
        output.len()
    );
    let decoded_bytes = match encoding {
        TransactionBinaryEncoding::Base58 => {
            if encoded.len() > MAX_BASE58_BYTES {
                return Err(DecodeError::Base58TooLarge {
                    encoded_bytes: encoded.len(),
                });
            }
            decode_base58(encoded.as_bytes(), output)?
        }
        TransactionBinaryEncoding::Base64 => {
            if encoded.len() > MAX_BASE64_BYTES {
                return Err(DecodeError::Base64TooLarge {
                    encoded_bytes: encoded.len(),
                });
            }
            match BASE64_STANDARD.decode_slice(encoded, output) {
                Ok(decoded_bytes) => decoded_bytes,
                Err(DecodeSliceError::DecodeError(error)) => {
                    return Err(DecodeError::InvalidBase64 { error });
                }
                Err(DecodeSliceError::OutputSliceTooSmall) => {
                    unreachable!("the output holds what {MAX_BASE64_BYTES} base64 bytes decode to")
                }
            }
        }
    };
    if decoded_bytes > PACKET_DATA_SIZE {
        return Err(DecodeError::DecodedTooLarge { decoded_bytes });
    }
    Ok(decoded_bytes)
}

/// Decodes base58 digits into `output`, counting leading zeros that do not fit.
///
/// # Arguments
///
/// * `digits` - At most [`MAX_BASE58_BYTES`] characters.
/// * `output` - At least [`DECODE_BUFFER_BYTES`].
///
/// # Returns
///
/// The decoded length, which may exceed `output` when the text has many leading `1`s;
/// the caller refuses any length over `PACKET_DATA_SIZE`.
///
/// # Errors
///
/// [`DecodeError::InvalidBase58`] for a character outside the alphabet, as jet reports it.
fn decode_base58(digits: &[u8], output: &mut [u8]) -> Result<usize, DecodeError> {
    match bs58::decode(digits).onto(&mut output[..]) {
        Ok(decoded_bytes) => Ok(decoded_bytes),
        Err(bs58::decode::Error::BufferTooSmall) => {
            // bs58 checks every digit before it writes the leading zeros, and the number
            // they make (at most 4097 bytes) fits: only the zeros, one per leading `1`, ran
            // out of room. Count them, and decode the rest to measure the number.
            let zeros = digits.iter().take_while(|&&digit| digit == b'1').count();
            let number = bs58::decode(&digits[zeros..])
                .onto(&mut output[..])
                .expect("digits already checked and the number fits");
            Ok(zeros + number)
        }
        Err(error) => Err(DecodeError::InvalidBase58 { error }),
    }
}

#[cfg(test)]
mod tests {
    use {
        super::*,
        TransactionBinaryEncoding::{Base58, Base64},
        solana_hash::Hash,
        solana_keypair::Keypair,
        solana_message::{VersionedMessage, v0},
        solana_pubkey::Pubkey,
        solana_signer::Signer,
        solana_system_interface::instruction::transfer,
        yellowstone_jet::solana::decode_and_deserialize,
    };

    /// What jet's decoder answers: the wire bytes, or its error message.
    fn jet(encoded: &str, encoding: TransactionBinaryEncoding) -> Result<Vec<u8>, String> {
        decode_and_deserialize::<VersionedTransaction>(encoded.to_owned(), encoding)
            .map(|(wire, _)| wire)
            .map_err(|error| error.message().to_owned())
    }

    /// What [`decode_transaction`] answers, in a fresh output.
    fn ours(encoded: &str, encoding: TransactionBinaryEncoding) -> Result<Vec<u8>, DecodeError> {
        let mut output = vec![0xAA; DECODE_BUFFER_BYTES];
        decode_transaction(encoded, encoding, &mut output).map(|len| output[..len].to_vec())
    }

    /// A valid wire transaction: one transfer.
    fn wire_transaction() -> Vec<u8> {
        let payer = Keypair::new();
        let message = v0::Message::try_compile(
            &payer.pubkey(),
            &[transfer(&payer.pubkey(), &Pubkey::new_unique(), 1)],
            &[],
            Hash::new_unique(),
        )
        .unwrap();
        let transaction =
            VersionedTransaction::try_new(VersionedMessage::V0(message), &[&payer]).unwrap();
        wincode::serialize(&transaction).unwrap()
    }

    /// Checks that jet and [`decode_transaction`] agree on `encoded`: the same message when
    /// either refuses it at decoding, the same bytes otherwise.
    fn assert_same_as_jet(encoded: &str, encoding: TransactionBinaryEncoding) {
        let ours = ours(encoded, encoding);
        match (jet(encoded, encoding), ours) {
            (Ok(jet_wire), Ok(our_wire)) => assert_eq!(our_wire, jet_wire, "{encoded:?}"),
            (Err(jet_message), Err(error)) => {
                assert_eq!(error.to_string(), jet_message, "{encoded:?}")
            }
            // jet also deserializes: bytes it refuses there decode fine here.
            (Err(jet_message), Ok(_)) => assert!(
                jet_message.starts_with("failed to deserialize "),
                "{encoded:?}: jet refused with {jet_message:?}"
            ),
            (Ok(_), Err(error)) => panic!("{encoded:?}: jet accepted, refused with {error}"),
        }
    }

    #[test]
    fn valid_transactions_decode_to_jets_bytes() {
        let wire = wire_transaction();
        assert_same_as_jet(&bs58::encode(&wire).into_string(), Base58);
        assert_same_as_jet(&BASE64_STANDARD.encode(&wire), Base64);
        assert_eq!(ours(&BASE64_STANDARD.encode(&wire), Base64).unwrap(), wire);
    }

    #[test]
    fn invalid_text_gets_jets_messages() {
        for (encoded, encoding) in [
            ("!!!", Base64),
            ("AAA", Base64),
            ("AAAAA", Base64),
            ("AA=A", Base64),
            ("AB==", Base64),
            ("", Base64),
            ("0OIl", Base58),
            ("abcé", Base58),
            ("1110", Base58),
            ("", Base58),
        ] {
            assert_same_as_jet(encoded, encoding);
        }
    }

    #[test]
    fn invalid_text_is_labelled_as_jet_labels_it() {
        assert_eq!(
            ours("!!!", Base64).unwrap_err().metric_label(),
            "invalid_base64"
        );
        assert_eq!(
            ours("0", Base58).unwrap_err().metric_label(),
            "invalid_base58"
        );
    }

    #[test]
    fn text_lengths_at_and_past_jets_limits() {
        let base58_limit = "2".repeat(MAX_BASE58_BYTES);
        assert_same_as_jet(&base58_limit, Base58);
        let base58_over = "2".repeat(MAX_BASE58_BYTES + 1);
        assert_same_as_jet(&base58_over, Base58);
        assert_eq!(
            ours(&base58_over, Base58).unwrap_err(),
            DecodeError::Base58TooLarge {
                encoded_bytes: MAX_BASE58_BYTES + 1
            }
        );

        let base64_limit = "A".repeat(MAX_BASE64_BYTES);
        assert_same_as_jet(&base64_limit, Base64);
        let base64_over = "A".repeat(MAX_BASE64_BYTES + 4);
        assert_same_as_jet(&base64_over, Base64);
        assert_eq!(
            ours(&base64_over, Base64).unwrap_err().metric_label(),
            "base64_size_exceeded"
        );
    }

    #[test]
    fn decoded_length_at_and_past_the_packet() {
        let packet = vec![7u8; PACKET_DATA_SIZE];
        assert_same_as_jet(&BASE64_STANDARD.encode(&packet), Base64);
        assert_same_as_jet(&bs58::encode(&packet).into_string(), Base58);

        let over = vec![7u8; PACKET_DATA_SIZE + 1];
        let error = ours(&BASE64_STANDARD.encode(&over), Base64).unwrap_err();
        assert_eq!(
            error,
            DecodeError::DecodedTooLarge {
                decoded_bytes: PACKET_DATA_SIZE + 1
            }
        );
        assert_eq!(error.metric_label(), "decoded_size_exceeded");
        assert_same_as_jet(&BASE64_STANDARD.encode(&over), Base64);
    }

    #[test]
    fn leading_zeros_past_the_output_are_counted() {
        // Each leading `1` is a zero byte: more of them than the output holds.
        for zeros in [
            PACKET_DATA_SIZE,
            PACKET_DATA_SIZE + 1,
            DECODE_BUFFER_BYTES + 1,
            MAX_BASE58_BYTES,
        ] {
            let all_zeros = "1".repeat(zeros);
            assert_same_as_jet(&all_zeros, Base58);
            let with_number = format!("{}{}", "1".repeat(zeros - 3), "zzz");
            assert_same_as_jet(&with_number, Base58);
        }
        assert_eq!(
            ours(&"1".repeat(MAX_BASE58_BYTES), Base58).unwrap_err(),
            DecodeError::DecodedTooLarge {
                decoded_bytes: MAX_BASE58_BYTES
            }
        );
    }

    #[test]
    fn invalid_digit_after_many_zeros_is_reported_at_its_place() {
        let text = format!("{}0", "1".repeat(MAX_BASE58_BYTES - 1));
        assert_same_as_jet(&text, Base58);
    }

    #[test]
    #[should_panic(expected = "decode output")]
    fn output_shorter_than_the_buffer_panics() {
        let mut output = vec![0; DECODE_BUFFER_BYTES - 1];
        let _ = decode_transaction("", Base58, &mut output);
    }
}
