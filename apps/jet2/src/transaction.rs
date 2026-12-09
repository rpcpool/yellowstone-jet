//! What jet2 reads from a transaction, straight from its wire bytes with
//! `agave-transaction-view`, as jet reads it from a deserialized `VersionedTransaction`:
//! whether it uses a durable nonce (jet's `yellowstone_jet::solana::get_durable_nonce`) and
//! which tip it pays (jet's `yellowstone_jet::tip::TipAccounts::find_tip`).
//!
//! ```ignore
//! let (view, transaction_bytes) =
//!     UnsanitizedTransactionView::try_new_unsanitized_from_prefix(bytes)?;
//! let tip = tip_addresses.find_tip(&view, min_tip_lamports);
//! let view = view.sanitize(&SANITIZE_CONFIG)?;
//! let durable_nonce = uses_durable_nonce(&view);
//! ```
//!
//! # Contract
//!
//! - **Only static account keys count,** as in jet: a program or destination loaded from an
//!   address lookup table is not resolved, so it is never the System Program or a tip.
//! - **An instruction is read as jet's `limited_deserialize` reads it:** a System Program
//!   instruction's first 4 bytes are its little-endian tag, bytes after what the variant
//!   reads are ignored, and data too short for the variant is not that instruction.
//! - **Unsanitized views are fine:** an index past the keys reads as "not a match", never a
//!   panic, so the tip can be checked before `sanitize` as jet checks it.
//! - **The view accepts what jet accepts, up to [`MAX_LEGACY_OR_V0_BYTES`]:** a legacy or
//!   v0 transaction longer than that, which jet takes up to 4096 bytes, is refused by the
//!   view as agave's leaders refuse it. Check [`is_oversized_legacy_or_v0`] before parsing
//!   to say so; the view's own refusal does not.

use {
    agave_transaction_view::{
        sanitize::SanitizeConfig, transaction_data::TransactionData,
        transaction_view::TransactionView,
    },
    solana_message::MESSAGE_VERSION_PREFIX,
    solana_pubkey::Pubkey,
    solana_sdk_ids::system_program,
    std::{path::Path, str::FromStr},
    yellowstone_jet::tip::{TipAccounts, TipAccountsError},
};

/// The limits [`TransactionView::sanitize`] checks beyond jet's `VersionedTransaction::sanitize`,
/// set so they never refuse: jet does not limit instructions or accounts per instruction,
/// and leaves a v1 transaction's heap size to the runtime. What remains is the view's own
/// checks, the same as jet's (see `tests::view_accepts_what_jet_accepts`).
pub const SANITIZE_CONFIG: SanitizeConfig = SanitizeConfig {
    min_requested_heap_size: 0,
    max_requested_heap_size: u32::MAX,
    max_instructions: usize::MAX,
    max_accounts_per_instruction: usize::MAX,
};

/// The most bytes a legacy or v0 transaction may span for agave to take it: 1232, a UDP
/// datagram in a 1280-byte IPv6 MTU (`solana_packet::PACKET_DATA_SIZE`). agave's
/// signature verification parses each packet with `agave-transaction-view`, whose sanitize
/// refuses anything longer (only v1 transactions may reach 4096 bytes), so a leader drops
/// it. jet accepts up to its own 4096 and sends them anyway.
pub const MAX_LEGACY_OR_V0_BYTES: usize = solana_packet::PACKET_DATA_SIZE;

/// Whether `wire` holds a legacy or v0 transaction longer than [`MAX_LEGACY_OR_V0_BYTES`],
/// which no agave leader takes. Call it on the bytes about to be parsed, before parsing:
/// the view refuses most such transactions as malformed (more than 38 static keys, or
/// more than 12 signatures), which would hide why.
///
/// A legacy or v0 transaction opens with its signature count, whose top bit is clear below
/// 128 signatures; a v1 transaction opens with its version byte, top bit set
/// (`solana_message::MESSAGE_VERSION_PREFIX`). The first byte is all this reads, so the
/// bytes need not be a transaction at all.
///
/// # Arguments
///
/// * `wire` - The bytes received, about to be parsed: the raw body or the decoded text,
///   trailing bytes included, as jet measures its own limit on them.
///
/// # Returns
///
/// `true` when `wire` is longer than [`MAX_LEGACY_OR_V0_BYTES`] and its first byte does
/// not mark a v1 transaction; `false` for an empty or v1-marked `wire`.
///
/// # Examples
///
/// ```
/// use jet2::transaction::{MAX_LEGACY_OR_V0_BYTES, is_oversized_legacy_or_v0};
///
/// // One signature: a legacy or v0 transaction.
/// let mut wire = vec![1u8; MAX_LEGACY_OR_V0_BYTES];
/// assert!(!is_oversized_legacy_or_v0(&wire));
/// wire.push(0);
/// assert!(is_oversized_legacy_or_v0(&wire));
/// // A v1 version byte: up to 4096 bytes is agave's business.
/// wire[0] = 0x81;
/// assert!(!is_oversized_legacy_or_v0(&wire));
/// ```
pub fn is_oversized_legacy_or_v0(wire: &[u8]) -> bool {
    wire.len() > MAX_LEGACY_OR_V0_BYTES
        && wire
            .first()
            .is_some_and(|first| first & MESSAGE_VERSION_PREFIX == 0)
}

/// The System Program's tag for `AdvanceNonceAccount`, a unit variant: 4 bytes of data.
const ADVANCE_NONCE_ACCOUNT_TAG: u32 = 4;

/// The System Program's tag for `Transfer { lamports }`: the tag, then a little-endian `u64`.
const TRANSFER_TAG: u32 = 2;

/// Whether the transaction uses a durable nonce, as jet's `get_durable_nonce` decides: its
/// first instruction is the System Program's `AdvanceNonceAccount` and names a nonce account
/// among the static keys.
///
/// # Arguments
///
/// * `view` - The transaction, sanitized or not.
///
/// # Returns
///
/// `true` when jet's `get_durable_nonce` returns `Some`.
pub fn uses_durable_nonce<const SANITIZED: bool, D: TransactionData>(
    view: &TransactionView<SANITIZED, D>,
) -> bool {
    let keys = view.static_account_keys();
    let Some(first) = view.instructions_iter().next() else {
        return false;
    };
    is_system_program(keys, first.program_id_index)
        && system_instruction_tag(first.data) == Some(ADVANCE_NONCE_ACCOUNT_TAG)
        && first
            .accounts
            .first()
            .is_some_and(|&account_index| keys.get(usize::from(account_index)).is_some())
}

/// Whether `program_id_index` names the System Program among the static keys.
///
/// # Arguments
///
/// * `keys` - The transaction's static account keys.
/// * `program_id_index` - An instruction's program index, possibly past `keys`.
///
/// # Returns
///
/// `false` for an index past the static keys.
fn is_system_program(keys: &[Pubkey], program_id_index: u8) -> bool {
    keys.get(usize::from(program_id_index))
        .is_some_and(system_program::check_id)
}

/// A System Program instruction's tag: its first 4 bytes, little-endian (bincode's enum
/// tag).
///
/// # Arguments
///
/// * `data` - The instruction's data.
///
/// # Returns
///
/// The tag, or [`None`] for data shorter than 4 bytes.
fn system_instruction_tag(data: &[u8]) -> Option<u32> {
    data.first_chunk::<4>().copied().map(u32::from_le_bytes)
}

/// The lamports of a System Program `Transfer`.
///
/// # Arguments
///
/// * `data` - A System Program instruction's data.
///
/// # Returns
///
/// The lamports, or [`None`] when `data` is not a `Transfer` or is shorter than 12 bytes.
fn transfer_lamports(data: &[u8]) -> Option<u64> {
    if system_instruction_tag(data)? != TRANSFER_TAG {
        return None;
    }
    data.get(4..12)?.try_into().ok().map(u64::from_le_bytes)
}

/// The addresses a `/api/v1/send-via-tip` transaction may tip: jet's tipping address file,
/// read with jet's rules, kept sorted for lookups that do not allocate.
///
/// # Examples
///
/// ```ignore
/// let tip_addresses = TipAddresses::load(Path::new("tipping-addresses.txt"))?;
/// if let Some(lamports) = tip_addresses.find_tip(&view, min_tip_lamports.get()) {
///     // forward the transaction
/// }
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TipAddresses {
    /// Distinct, in ascending order.
    sorted: Box<[Pubkey]>,
}

impl TipAddresses {
    /// Reads a tipping address file, as jet's `TipAccounts::load`.
    ///
    /// # Arguments
    ///
    /// * `path` - The file.
    ///
    /// # Returns
    ///
    /// The addresses it lists.
    ///
    /// # Errors
    ///
    /// jet's [`TipAccountsError`]: the file cannot be read, a line is not an address, or no
    /// line is one.
    pub fn load(path: &Path) -> Result<Self, TipAccountsError> {
        let content = std::fs::read_to_string(path).map_err(|source| TipAccountsError::Read {
            path: path.to_owned(),
            source,
        })?;
        Self::parse(&content)
    }

    /// Parses one base58 address per line, as jet's `TipAccounts::parse`: lines are
    /// trimmed, and blank lines and lines starting with `#` skipped.
    ///
    /// # Arguments
    ///
    /// * `content` - The file's text.
    ///
    /// # Returns
    ///
    /// The addresses, without duplicates.
    ///
    /// # Errors
    ///
    /// jet's [`TipAccountsError::InvalidAddress`] or [`TipAccountsError::Empty`].
    pub fn parse(content: &str) -> Result<Self, TipAccountsError> {
        // jet decides what is valid, and its errors are the ones reported.
        TipAccounts::parse(content)?;
        let mut addresses: Vec<Pubkey> = content
            .lines()
            .map(str::trim)
            .filter(|line| !line.is_empty() && !line.starts_with('#'))
            .map(|line| Pubkey::from_str(line).expect("jet's parser accepted every line"))
            .collect();
        addresses.sort_unstable();
        addresses.dedup();
        Ok(Self {
            sorted: addresses.into_boxed_slice(),
        })
    }

    /// How many distinct addresses there are; never zero.
    pub fn len(&self) -> usize {
        self.sorted.len()
    }

    /// Whether there is no address: `false` in practice, as parsing refuses an empty list.
    pub fn is_empty(&self) -> bool {
        self.sorted.is_empty()
    }

    /// Whether `address` is a tipping address.
    ///
    /// # Arguments
    ///
    /// * `address` - The address to look up.
    ///
    /// # Returns
    ///
    /// `true` if it is in the list.
    pub fn contains(&self, address: &Pubkey) -> bool {
        self.sorted.binary_search(address).is_ok()
    }

    /// The first top-level instruction that tips one of these addresses, as jet's
    /// `TipAccounts::find_tip`: a System Program `Transfer` of at least `min_lamports` (and at
    /// least one) lamports whose destination, its second account, is a tipping address.
    ///
    /// # Arguments
    ///
    /// * `view` - The transaction; it need not be sanitized.
    /// * `min_lamports` - The smallest transfer that counts; zero counts as one.
    ///
    /// # Returns
    ///
    /// The tipped lamports, or [`None`] when no instruction tips.
    pub fn find_tip<const SANITIZED: bool, D: TransactionData>(
        &self,
        view: &TransactionView<SANITIZED, D>,
        min_lamports: u64,
    ) -> Option<u64> {
        let min_lamports = min_lamports.max(1);
        let keys = view.static_account_keys();
        view.instructions_iter().find_map(|instruction| {
            if !is_system_program(keys, instruction.program_id_index) {
                return None;
            }
            let lamports = transfer_lamports(instruction.data)?;
            let destination = keys.get(usize::from(*instruction.accounts.get(1)?))?;
            (lamports >= min_lamports && self.contains(destination)).then_some(lamports)
        })
    }
}

#[cfg(test)]
mod tests {
    use {
        super::*,
        agave_transaction_view::transaction_view::{
            SanitizedTransactionView, UnsanitizedTransactionView,
        },
        solana_hash::Hash,
        solana_keypair::Keypair,
        solana_message::{
            AddressLookupTableAccount, Message as LegacyMessage, VersionedMessage,
            compiled_instruction::CompiledInstruction, v0,
        },
        solana_signature::Signature,
        solana_signer::Signer,
        solana_system_interface::instruction::{advance_nonce_account, transfer},
        solana_transaction::{Instruction, versioned::VersionedTransaction},
        yellowstone_jet::solana::get_durable_nonce,
    };

    /// Lamports thresholds every tip comparison is run with.
    const MIN_LAMPORTS: [u64; 6] = [0, 1, 2, 5, 1_000_000, u64::MAX];

    /// A signed v0 transaction of `instructions`, paid by `payer`.
    fn v0_transaction(
        payer: &Keypair,
        instructions: &[Instruction],
        lookups: &[AddressLookupTableAccount],
    ) -> VersionedTransaction {
        let message =
            v0::Message::try_compile(&payer.pubkey(), instructions, lookups, Hash::new_unique())
                .unwrap();
        VersionedTransaction::try_new(VersionedMessage::V0(message), &[payer]).unwrap()
    }

    /// A signed legacy transaction of `instructions`, paid by `payer`.
    fn legacy_transaction(payer: &Keypair, instructions: &[Instruction]) -> VersionedTransaction {
        let message = LegacyMessage::new_with_blockhash(
            instructions,
            Some(&payer.pubkey()),
            &Hash::new_unique(),
        );
        VersionedTransaction::try_new(VersionedMessage::Legacy(message), &[payer]).unwrap()
    }

    /// `instruction` with its data cut or padded to `len` bytes.
    fn with_data_len(mut instruction: Instruction, len: usize) -> Instruction {
        instruction.data.resize(len, 0xEE);
        instruction
    }

    /// A System Program instruction with these accounts and data, bypassing the builders.
    fn system_instruction(accounts: &[Pubkey], data: Vec<u8>) -> Instruction {
        Instruction::new_with_bytes(
            system_program::ID,
            &data,
            accounts
                .iter()
                .map(|key| solana_transaction::AccountMeta::new(*key, false))
                .collect(),
        )
    }

    /// Transactions covering every branch of jet's `get_durable_nonce` and `find_tip`.
    fn cases(tip: Pubkey) -> Vec<VersionedTransaction> {
        let payer = Keypair::new();
        let me = payer.pubkey();
        let nonce = Pubkey::new_unique();
        let other = Pubkey::new_unique();
        let lookup_table = AddressLookupTableAccount {
            key: Pubkey::new_unique(),
            addresses: vec![tip],
        };
        let mut not_system = transfer(&me, &tip, 5);
        not_system.program_id = Pubkey::new_unique();
        let mut nonce_elsewhere = advance_nonce_account(&nonce, &me);
        nonce_elsewhere.program_id = Pubkey::new_unique();
        let mut cases = vec![
            // Durable nonce: first, second, cut, padded, without an account, not system.
            v0_transaction(
                &payer,
                &[advance_nonce_account(&nonce, &me), transfer(&me, &tip, 5)],
                &[],
            ),
            v0_transaction(
                &payer,
                &[transfer(&me, &tip, 5), advance_nonce_account(&nonce, &me)],
                &[],
            ),
            v0_transaction(
                &payer,
                &[with_data_len(advance_nonce_account(&nonce, &me), 3)],
                &[],
            ),
            v0_transaction(
                &payer,
                &[with_data_len(advance_nonce_account(&nonce, &me), 9)],
                &[],
            ),
            v0_transaction(
                &payer,
                &[system_instruction(&[], 4u32.to_le_bytes().to_vec())],
                &[],
            ),
            v0_transaction(&payer, &[nonce_elsewhere], &[]),
            legacy_transaction(&payer, &[advance_nonce_account(&nonce, &me)]),
            // Tips: amounts, not a tip address, cut and padded data, too few accounts.
            v0_transaction(&payer, &[transfer(&me, &tip, 0)], &[]),
            v0_transaction(&payer, &[transfer(&me, &tip, 1)], &[]),
            v0_transaction(&payer, &[transfer(&me, &tip, 1_000_000)], &[]),
            v0_transaction(&payer, &[transfer(&me, &tip, u64::MAX)], &[]),
            v0_transaction(&payer, &[transfer(&me, &other, 1_000_000)], &[]),
            v0_transaction(&payer, &[with_data_len(transfer(&me, &tip, 5), 11)], &[]),
            v0_transaction(&payer, &[with_data_len(transfer(&me, &tip, 5), 20)], &[]),
            v0_transaction(
                &payer,
                &[system_instruction(&[me], transfer(&me, &tip, 5).data)],
                &[],
            ),
            v0_transaction(&payer, &[not_system], &[]),
            // The first tipping instruction wins; an earlier small one does not count.
            v0_transaction(
                &payer,
                &[transfer(&me, &tip, 1), transfer(&me, &tip, 2_000_000)],
                &[],
            ),
            v0_transaction(
                &payer,
                &[transfer(&me, &other, 9), transfer(&me, &tip, 3)],
                &[],
            ),
            // A destination from a lookup table is not resolved.
            v0_transaction(&payer, &[transfer(&me, &tip, 5)], &[lookup_table]),
            legacy_transaction(&payer, &[transfer(&me, &tip, 7)]),
            // No instruction at all.
            v0_transaction(&payer, &[], &[]),
        ];
        // An instruction whose program index and accounts point past the keys: not
        // sanitary, but jet checks the tip before `sanitize`.
        let mut out_of_range = v0_transaction(&payer, &[transfer(&me, &tip, 5)], &[]);
        if let VersionedMessage::V0(message) = &mut out_of_range.message {
            message
                .instructions
                .push(CompiledInstruction::new_from_raw_parts(
                    200,
                    transfer(&me, &tip, 5).data,
                    vec![0, 201],
                ));
            message.instructions.swap(0, 1);
        }
        cases.push(out_of_range);
        cases
    }

    /// The unsanitized view of a transaction's wire bytes.
    fn view_of(wire: &[u8]) -> UnsanitizedTransactionView<&[u8]> {
        UnsanitizedTransactionView::try_new_unsanitized(wire).unwrap()
    }

    #[test]
    fn durable_nonce_matches_jet() {
        let mut nonces = 0;
        for transaction in cases(Pubkey::new_unique()) {
            let wire = wincode::serialize(&transaction).unwrap();
            let expected = get_durable_nonce(&transaction).is_some();
            nonces += usize::from(expected);
            assert_eq!(
                uses_durable_nonce(&view_of(&wire)),
                expected,
                "{:?}",
                transaction.message
            );
        }
        // The first, padded and legacy nonce cases.
        assert_eq!(nonces, 3);
    }

    #[test]
    fn tip_matches_jet() {
        let tip = Pubkey::new_unique();
        let text = format!("# tips\n\n  {tip}  \n{}\n", Pubkey::new_unique());
        let jet = TipAccounts::parse(&text).unwrap();
        let ours = TipAddresses::parse(&text).unwrap();
        let mut tips = 0;
        for transaction in cases(tip) {
            let wire = wincode::serialize(&transaction).unwrap();
            let view = view_of(&wire);
            for min_lamports in MIN_LAMPORTS {
                let expected = jet.find_tip(&transaction, min_lamports);
                tips += usize::from(expected.is_some());
                assert_eq!(
                    ours.find_tip(&view, min_lamports),
                    expected,
                    "min {min_lamports}: {:?}",
                    transaction.message
                );
            }
        }
        assert!(tips > 10, "the cases tip often enough to compare: {tips}");
    }

    #[test]
    fn tip_and_nonce_match_jet_on_mutated_instructions() {
        let tip = Pubkey::new_unique();
        let jet = TipAccounts::parse(&tip.to_string()).unwrap();
        let ours = TipAddresses::parse(&tip.to_string()).unwrap();
        let payer = Keypair::new();
        let me = payer.pubkey();
        let base = v0_transaction(
            &payer,
            &[
                advance_nonce_account(&Pubkey::new_unique(), &me),
                transfer(&me, &tip, 1_000),
            ],
            &[],
        );
        let wire = wincode::serialize(&base).unwrap();
        // Every byte from the start of the instructions on, set to values that move tags,
        // indices and lengths.
        let instructions_start = wire.len() - 40;
        let mut compared = 0;
        for position in instructions_start..wire.len() {
            for value in [0x00, 0x01, 0x02, 0x03, 0x04, 0x05, 0x7F, 0x80, 0xFF] {
                let mut mutated = wire.clone();
                mutated[position] = value;
                let (Ok(transaction), Ok(view)) = (
                    wincode::deserialize::<VersionedTransaction>(&mutated),
                    UnsanitizedTransactionView::try_new_unsanitized(&mutated[..]),
                ) else {
                    continue;
                };
                compared += 1;
                assert_eq!(
                    uses_durable_nonce(&view),
                    get_durable_nonce(&transaction).is_some(),
                    "byte {position} = {value:#x}"
                );
                for min_lamports in MIN_LAMPORTS {
                    assert_eq!(
                        ours.find_tip(&view, min_lamports),
                        jet.find_tip(&transaction, min_lamports),
                        "byte {position} = {value:#x}, min {min_lamports}"
                    );
                }
            }
        }
        assert!(compared > 100, "{compared}");
    }

    /// What jet keeps of `bytes`: the transaction it deserializes, if `sanitize` passes.
    fn jet_accepts(bytes: &[u8]) -> Option<VersionedTransaction> {
        wincode::deserialize::<VersionedTransaction>(bytes)
            .ok()
            .filter(|transaction| transaction.sanitize().is_ok())
    }

    /// What jet2 keeps of `bytes`: the sanitized view and the bytes it spans.
    fn view_accepts(bytes: &[u8]) -> Option<(SanitizedTransactionView<&[u8]>, usize)> {
        let (view, transaction_bytes) =
            UnsanitizedTransactionView::try_new_unsanitized_from_prefix(bytes).ok()?;
        Some((view.sanitize(&SANITIZE_CONFIG).ok()?, transaction_bytes))
    }

    /// Checks that jet and the view accept the same `bytes`, and read the same fields from
    /// what they accept.
    fn assert_same_acceptance(bytes: &[u8], context: &dyn std::fmt::Display) {
        match (jet_accepts(bytes), view_accepts(bytes)) {
            (None, None) => {}
            (Some(transaction), Some((view, transaction_bytes))) => {
                // jet sends the transaction serialized again: the bytes the view spans.
                assert_eq!(
                    &bytes[..transaction_bytes],
                    wincode::serialize(&transaction).unwrap(),
                    "{context}"
                );
                assert_eq!(view.signatures(), transaction.signatures, "{context}");
                assert_eq!(
                    view.static_account_keys(),
                    transaction.message.static_account_keys(),
                    "{context}"
                );
                assert_eq!(
                    view.recent_blockhash(),
                    transaction.message.recent_blockhash(),
                    "{context}"
                );
                assert_eq!(
                    uses_durable_nonce(&view),
                    get_durable_nonce(&transaction).is_some(),
                    "{context}"
                );
            }
            (jet, view) => panic!(
                "{context}: jet {}, the view {}",
                if jet.is_some() { "accepts" } else { "refuses" },
                if view.is_some() { "accepts" } else { "refuses" },
            ),
        }
    }

    /// Valid transactions of every shape the cases build.
    fn valid_wires() -> Vec<Vec<u8>> {
        let payer = Keypair::new();
        let second = Keypair::new();
        let me = payer.pubkey();
        let lookup_table = AddressLookupTableAccount {
            key: Pubkey::new_unique(),
            addresses: vec![Pubkey::new_unique(), Pubkey::new_unique()],
        };
        let two_signers = {
            let message = v0::Message::try_compile(
                &me,
                &[transfer(&second.pubkey(), &Pubkey::new_unique(), 3)],
                &[],
                Hash::new_unique(),
            )
            .unwrap();
            VersionedTransaction::try_new(VersionedMessage::V0(message), &[&payer, &second])
                .unwrap()
        };
        [
            v0_transaction(&payer, &[transfer(&me, &Pubkey::new_unique(), 1)], &[]),
            v0_transaction(
                &payer,
                &[
                    advance_nonce_account(&Pubkey::new_unique(), &me),
                    transfer(&me, &lookup_table.addresses[1], 2),
                ],
                &[lookup_table],
            ),
            legacy_transaction(&payer, &[transfer(&me, &Pubkey::new_unique(), 1)]),
            two_signers,
        ]
        .iter()
        .map(|transaction| wincode::serialize(transaction).unwrap())
        .collect()
    }

    #[test]
    fn view_accepts_what_jet_accepts() {
        for wire in valid_wires() {
            assert_same_acceptance(&wire, &"valid");
            // Every cut.
            for len in 0..wire.len() {
                assert_same_acceptance(&wire[..len], &format_args!("cut at {len}"));
            }
            // Trailing bytes: jet's wincode and the view's prefix parse both ignore them.
            let mut padded = wire.clone();
            padded.extend_from_slice(&[0xAB; 17]);
            assert_same_acceptance(&padded, &"padded");
            // Every byte past the signatures, set to values that move counts, indices,
            // versions and short-vec encodings.
            let signatures_end = 1 + usize::from(wire[0]) * 64;
            for position in signatures_end..wire.len() {
                for value in [0x00, 0x01, 0x02, 0x03, 0x7F, 0x80, 0x81, 0xFE, 0xFF] {
                    let mut mutated = wire.clone();
                    mutated[position] = value;
                    assert_same_acceptance(&mutated, &format_args!("byte {position} = {value:#x}"));
                }
            }
        }
    }

    /// A signed legacy or v0 transaction of exactly `wire_bytes` bytes on the wire: one
    /// instruction whose data fills the rest.
    fn transaction_of_size(v0: bool, wire_bytes: usize) -> Vec<u8> {
        let payer = Keypair::new();
        let program = Pubkey::new_unique();
        let build = |data_bytes: usize| {
            let instruction = Instruction::new_with_bytes(program, &vec![0xEE; data_bytes], vec![]);
            let transaction = if v0 {
                v0_transaction(&payer, &[instruction], &[])
            } else {
                legacy_transaction(&payer, &[instruction])
            };
            wincode::serialize(&transaction).unwrap()
        };
        let empty_bytes = build(0).len();
        // Data of 128 bytes or more takes a second short-vec length byte, so the first try
        // can be one over.
        let mut data_bytes = wire_bytes - empty_bytes;
        loop {
            let wire = build(data_bytes);
            if wire.len() == wire_bytes {
                return wire;
            }
            assert_eq!(wire.len(), wire_bytes + 1);
            data_bytes -= 1;
        }
    }

    /// How agave's signature verification reads a packet: the whole packet, sanitized.
    fn agave_accepts(packet: &[u8]) -> bool {
        SanitizedTransactionView::try_new_sanitized(packet, &SANITIZE_CONFIG).is_ok()
    }

    #[test]
    fn legacy_and_v0_transactions_over_1232_bytes_are_oversized() {
        assert_eq!(MAX_LEGACY_OR_V0_BYTES, 1232);
        for v0 in [false, true] {
            let largest = transaction_of_size(v0, MAX_LEGACY_OR_V0_BYTES);
            assert!(!is_oversized_legacy_or_v0(&largest), "v0: {v0}");
            assert!(agave_accepts(&largest), "v0: {v0}");
            assert_same_acceptance(&largest, &format_args!("largest, v0: {v0}"));

            // One byte more: jet takes it, agave does not.
            let over = transaction_of_size(v0, MAX_LEGACY_OR_V0_BYTES + 1);
            assert!(is_oversized_legacy_or_v0(&over), "v0: {v0}");
            assert!(!agave_accepts(&over), "v0: {v0}");
            assert!(jet_accepts(&over).is_some(), "v0: {v0}");
        }
    }

    #[test]
    fn more_static_keys_than_fit_in_1232_bytes_are_oversized() {
        // 40 transfers to distinct accounts: 42 static keys, past the view's 38.
        let payer = Keypair::new();
        let transfers: Vec<_> = (0..40)
            .map(|_| transfer(&payer.pubkey(), &Pubkey::new_unique(), 1))
            .collect();
        let wire = wincode::serialize(&v0_transaction(&payer, &transfers, &[])).unwrap();
        assert!(is_oversized_legacy_or_v0(&wire), "{}", wire.len());
        // The view refuses it while parsing, so only the size says why.
        assert!(UnsanitizedTransactionView::try_new_unsanitized_from_prefix(&wire[..]).is_err());
        assert!(jet_accepts(&wire).is_some());
    }

    #[test]
    fn trailing_bytes_count_toward_the_limit() {
        let mut packet = transaction_of_size(true, 1000);
        packet.resize(MAX_LEGACY_OR_V0_BYTES, 0xAB);
        assert!(!is_oversized_legacy_or_v0(&packet));
        // The transaction is 1000 bytes, but 1233 bytes were received.
        packet.push(0xAB);
        assert!(is_oversized_legacy_or_v0(&packet));
    }

    #[test]
    fn a_v1_version_byte_or_no_bytes_is_never_oversized() {
        let mut wire = transaction_of_size(true, MAX_LEGACY_OR_V0_BYTES + 1);
        wire[0] = MESSAGE_VERSION_PREFIX | 1;
        assert!(!is_oversized_legacy_or_v0(&wire));
        assert!(!is_oversized_legacy_or_v0(&[]));
    }

    #[test]
    fn zero_signatures_are_refused_by_both() {
        let payer = Keypair::new();
        let mut transaction = v0_transaction(
            &payer,
            &[transfer(&payer.pubkey(), &Pubkey::new_unique(), 1)],
            &[],
        );
        transaction.signatures.clear();
        let wire = wincode::serialize(&transaction).unwrap();
        // jet parses it and refuses it at `sanitize`; the view refuses it while parsing.
        assert!(wincode::deserialize::<VersionedTransaction>(&wire).is_ok());
        assert!(UnsanitizedTransactionView::try_new_unsanitized(&wire[..]).is_err());
        assert_same_acceptance(&wire, &"no signature");
    }

    #[test]
    fn signature_count_must_match_the_header() {
        let payer = Keypair::new();
        let mut transaction = v0_transaction(
            &payer,
            &[transfer(&payer.pubkey(), &Pubkey::new_unique(), 1)],
            &[],
        );
        transaction.signatures.push(Signature::default());
        let wire = wincode::serialize(&transaction).unwrap();
        assert!(jet_accepts(&wire).is_none());
        assert_same_acceptance(&wire, &"extra signature");
    }

    #[test]
    fn tip_addresses_parse_as_jet_parses() {
        let first = Pubkey::new_unique();
        let second = Pubkey::new_unique();
        let addresses =
            TipAddresses::parse(&format!("# comment\n {second}\n\n{first}\t\n{second}\n")).unwrap();
        assert_eq!(addresses.len(), 2);
        assert!(!addresses.is_empty());
        assert!(addresses.contains(&first) && addresses.contains(&second));
        assert!(!addresses.contains(&Pubkey::new_unique()));

        for invalid in [
            "",
            "# only a comment\n\n",
            "not-an-address",
            "\n  \n#x\nzzz",
        ] {
            assert_eq!(
                TipAddresses::parse(invalid).unwrap_err().to_string(),
                TipAccounts::parse(invalid).unwrap_err().to_string(),
                "{invalid:?}"
            );
        }
    }

    #[test]
    fn tip_addresses_load_reports_jets_errors() {
        let missing = Path::new("/nonexistent/tipping-addresses.txt");
        assert_eq!(
            TipAddresses::load(missing).unwrap_err().to_string(),
            TipAccounts::load(missing).unwrap_err().to_string()
        );

        let address = Pubkey::new_unique();
        let path = std::env::temp_dir().join(format!("jet2-tips-{address}.txt"));
        std::fs::write(&path, format!("{address}\n")).unwrap();
        let loaded = TipAddresses::load(&path);
        std::fs::remove_file(&path).unwrap();
        assert!(loaded.unwrap().contains(&address));
    }

    #[test]
    fn system_instruction_layouts_are_bincodes() {
        let me = Pubkey::new_unique();
        let nonce = advance_nonce_account(&Pubkey::new_unique(), &me);
        assert_eq!(nonce.data, ADVANCE_NONCE_ACCOUNT_TAG.to_le_bytes());
        let transfer = transfer(&me, &Pubkey::new_unique(), 0x0102_0304_0506_0708);
        assert_eq!(
            transfer_lamports(&transfer.data),
            Some(0x0102_0304_0506_0708)
        );
        assert_eq!(transfer_lamports(&transfer.data[..11]), None);
        assert_eq!(system_instruction_tag(&[4, 0, 0]), None);
    }
}
