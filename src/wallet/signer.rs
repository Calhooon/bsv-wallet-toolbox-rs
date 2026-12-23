//! Wallet Signer
//!
//! This module provides the `WalletSigner` struct for signing transaction inputs
//! using derived keys from the wallet's ProtoWallet.

use bsv_rs::primitives::{hash160, sha256d, to_var_int, PrivateKey, Reader};
use bsv_rs::wallet::{Counterparty, KeyDeriverApi, ProtoWallet};
use serde::{Deserialize, Serialize};

use crate::error::{Error, Result};

// =============================================================================
// UnlockingScriptTemplate Types
// =============================================================================

/// Template for generating unlocking scripts via BRC-29 key derivation.
/// Used for deferred signing where the wallet controls the keys.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UnlockingScriptTemplate {
    /// Key derivation prefix (hex).
    pub derivation_prefix: String,
    /// Key derivation suffix (hex).
    pub derivation_suffix: String,
    /// The type of script to generate.
    pub script_type: ScriptType,
    /// Satoshis for this input (required for correct BIP-143 sighash).
    pub satoshis: u64,
}

/// Supported script types for template-based signing.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ScriptType {
    /// Pay-to-Public-Key-Hash
    P2PKH,
    /// Pay-to-Public-Key
    P2PK,
}

/// Input details from storage for transaction creation.
///
/// This is used to pass input information to the signer.
/// The full type is in `crate::storage::StorageCreateTransactionInput`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SignerInput {
    pub vin: u32,
    pub source_txid: String,
    pub source_vout: u32,
    pub satoshis: u64,
    pub source_locking_script: Option<Vec<u8>>,
    pub unlocking_script: Option<Vec<u8>>,
    pub derivation_prefix: Option<String>,
    pub derivation_suffix: Option<String>,
    pub sender_identity_key: Option<String>,
}

// =============================================================================
// WalletSigner
// =============================================================================

/// Handles transaction signing for the wallet.
///
/// The `WalletSigner` uses key derivation to sign transaction inputs based on
/// their derivation paths (prefix and suffix). It integrates with the ProtoWallet's
/// key deriver to compute the appropriate signing keys.
///
/// # Example
///
/// ```rust,ignore
/// let signer = WalletSigner::new(Some(root_key));
/// let signed_tx = signer.sign_transaction(&unsigned_tx, &inputs, &proto_wallet)?;
/// ```
#[derive(Debug)]
pub struct WalletSigner {
    /// Root private key for key derivation
    #[allow(dead_code)]
    root_key: Option<PrivateKey>,
}

impl WalletSigner {
    /// Creates a new WalletSigner.
    ///
    /// # Arguments
    ///
    /// * `root_key` - The root private key for key derivation. If None, uses "anyone" key.
    pub fn new(root_key: Option<PrivateKey>) -> Self {
        Self { root_key }
    }

    /// Signs a transaction using the provided inputs and ProtoWallet.
    ///
    /// This method:
    /// 1. Parses the unsigned transaction
    /// 2. For each input that needs signing:
    ///    - Derives the signing key using the input's derivation path
    ///    - Creates the signature
    ///    - Constructs the unlocking script
    /// 3. Returns the fully signed transaction
    ///
    /// # Arguments
    ///
    /// * `unsigned_tx` - The unsigned transaction bytes (from create_action)
    /// * `inputs` - Input metadata including derivation info
    /// * `proto_wallet` - The ProtoWallet for key derivation
    ///
    /// # Returns
    ///
    /// The signed transaction bytes.
    pub fn sign_transaction(
        &self,
        unsigned_tx: &[u8],
        inputs: &[SignerInput],
        proto_wallet: &ProtoWallet,
    ) -> Result<Vec<u8>> {
        // Read whole here: with no input to sign, nothing below reads it.
        parse_transaction(unsigned_tx)?;
        let mut tx_data = unsigned_tx.to_vec();

        // For each input that has derivation info, we need to sign it
        for (vin, input) in inputs.iter().enumerate() {
            // Skip inputs that don't need signing (have unlocking script already)
            if input.unlocking_script.is_some() {
                continue;
            }

            // Get the derivation info
            let derivation_prefix = input.derivation_prefix.as_ref().ok_or_else(|| {
                Error::ValidationError(format!(
                    "Input {} requires signing but has no derivation_prefix",
                    vin
                ))
            })?;

            let derivation_suffix = input.derivation_suffix.as_ref().ok_or_else(|| {
                Error::ValidationError(format!(
                    "Input {} requires signing but has no derivation_suffix",
                    vin
                ))
            })?;

            // Get the source locking script to determine script type
            let locking_script = input.source_locking_script.as_ref().ok_or_else(|| {
                Error::ValidationError(format!(
                    "Input {} requires signing but has no source_locking_script",
                    vin
                ))
            })?;

            let counterparty = stored_counterparty(input.sender_identity_key.as_deref())?;

            // Derive the private key for signing using BRC-29 (SABPPP) protocol
            // BRC-29 uses:
            // - Security level 2 (Counterparty)
            // - Protocol name: "3241645161d8"
            // - Key ID: "{derivation_prefix} {derivation_suffix}" (WITH SPACE)
            // This produces invoice number: "2-3241645161d8-{prefix} {suffix}"
            use bsv_rs::wallet::{Protocol, SecurityLevel};

            let brc29_protocol = Protocol::new(SecurityLevel::Counterparty, "3241645161d8");
            let key_id = format!("{} {}", derivation_prefix, derivation_suffix);

            tracing::debug!(
                derivation_prefix = %derivation_prefix,
                derivation_suffix = %derivation_suffix,
                key_id = %key_id,
                "Deriving key for input using BRC-29 protocol"
            );

            let signing_key = proto_wallet
                .key_deriver()
                .derive_private_key(&brc29_protocol, &key_id, &counterparty)
                .map_err(|e| Error::TransactionError(format!("Key derivation failed: {}", e)))?;

            // Create the sighash for this input
            // This depends on the script type (P2PKH, P2PK, etc.)
            let sighash = compute_sighash(&tx_data, vin, locking_script, input.satoshis)?;

            // Sign the sighash
            let signature = signing_key
                .sign(&sighash)
                .map_err(|e| Error::TransactionError(format!("Signing failed: {}", e)))?;

            // Get the public key for the unlocking script
            let pubkey = signing_key.public_key();

            // Validate that the derived pubkey matches the locking script (P2PKH only)
            let pubkey_compressed = pubkey.to_compressed();
            let pubkey_hash = hash160(&pubkey_compressed);
            validate_p2pkh_pubkey_match(&pubkey_hash, locking_script)?;

            // Build the unlocking script based on script type
            let unlocking_script =
                build_unlocking_script(locking_script, &signature.to_der(), &pubkey_compressed)?;

            // Insert the unlocking script into the transaction
            tx_data = insert_unlocking_script(&tx_data, vin, &unlocking_script)?;
        }

        // Inject user-provided unlocking scripts for external inputs
        // (these were skipped in the loop above)
        for (vin, input) in inputs.iter().enumerate() {
            if let Some(ref script) = input.unlocking_script {
                tx_data = insert_unlocking_script(&tx_data, vin, script)?;
            }
        }

        Ok(tx_data)
    }

    /// Signs a single input and returns the unlocking script.
    ///
    /// This is useful when you need to sign inputs individually rather than
    /// all at once.
    ///
    /// # Arguments
    ///
    /// * `tx_data` - The transaction data
    /// * `input_index` - Index of the input to sign
    /// * `input` - Input metadata
    /// * `proto_wallet` - The ProtoWallet for key derivation
    ///
    /// # Returns
    ///
    /// The unlocking script bytes.
    pub fn sign_input(
        &self,
        tx_data: &[u8],
        input_index: u32,
        input: &SignerInput,
        proto_wallet: &ProtoWallet,
    ) -> Result<Vec<u8>> {
        let derivation_prefix = input.derivation_prefix.as_ref().ok_or_else(|| {
            Error::ValidationError(format!(
                "Input {} requires signing but has no derivation_prefix",
                input_index
            ))
        })?;

        let derivation_suffix = input.derivation_suffix.as_ref().ok_or_else(|| {
            Error::ValidationError(format!(
                "Input {} requires signing but has no derivation_suffix",
                input_index
            ))
        })?;

        let locking_script = input.source_locking_script.as_ref().ok_or_else(|| {
            Error::ValidationError(format!(
                "Input {} requires signing but has no source_locking_script",
                input_index
            ))
        })?;

        let counterparty = stored_counterparty(input.sender_identity_key.as_deref())?;

        // Derive the private key using BRC-29 (SABPPP) protocol
        // Same as sign_transaction: SecurityLevel::Counterparty, protocol "3241645161d8"
        // Key ID: "{derivation_prefix} {derivation_suffix}" (WITH SPACE)
        use bsv_rs::wallet::{Protocol, SecurityLevel};

        let brc29_protocol = Protocol::new(SecurityLevel::Counterparty, "3241645161d8");
        let key_id = format!("{} {}", derivation_prefix, derivation_suffix);

        let signing_key = proto_wallet
            .key_deriver()
            .derive_private_key(&brc29_protocol, &key_id, &counterparty)
            .map_err(|e| Error::TransactionError(format!("Key derivation failed: {}", e)))?;

        let sighash = compute_sighash(
            tx_data,
            input_index as usize,
            locking_script,
            input.satoshis,
        )?;

        let signature = signing_key
            .sign(&sighash)
            .map_err(|e| Error::TransactionError(format!("Signing failed: {}", e)))?;

        let pubkey = signing_key.public_key();

        // Validate that the derived pubkey matches the locking script (P2PKH only)
        let pubkey_compressed = pubkey.to_compressed();
        let pubkey_hash = hash160(&pubkey_compressed);
        validate_p2pkh_pubkey_match(&pubkey_hash, locking_script)?;

        build_unlocking_script(locking_script, &signature.to_der(), &pubkey_compressed)
    }

    /// Create an unlocking script template for deferred signing.
    ///
    /// This creates a template that captures the key derivation parameters
    /// and script type needed to generate an unlocking script later.
    ///
    /// # Arguments
    ///
    /// * `prefix` - Key derivation prefix (hex)
    /// * `suffix` - Key derivation suffix (hex)
    /// * `script_type` - The type of script to generate (P2PKH or P2PK)
    /// * `satoshis` - The satoshi value of the input (required for BIP-143 sighash)
    pub fn create_unlock_template(
        &self,
        prefix: &str,
        suffix: &str,
        script_type: ScriptType,
        satoshis: u64,
    ) -> UnlockingScriptTemplate {
        UnlockingScriptTemplate {
            derivation_prefix: prefix.to_string(),
            derivation_suffix: suffix.to_string(),
            script_type,
            satoshis,
        }
    }

    /// Apply unlocking script templates to a transaction.
    ///
    /// This derives keys from the templates and creates proper unlocking scripts
    /// for each input that has a template. Uses BRC-29 key derivation to compute
    /// the signing key for each templated input.
    ///
    /// # Arguments
    ///
    /// * `raw_tx` - The unsigned transaction bytes (modified in place concept, but cloned)
    /// * `templates` - Pairs of (input_index, template) for each input to sign
    /// * `proto_wallet` - The ProtoWallet for key derivation
    ///
    /// # Returns
    ///
    /// The transaction bytes with unlocking scripts applied.
    #[allow(clippy::ptr_arg)]
    pub fn apply_templates(
        &self,
        raw_tx: &mut Vec<u8>,
        templates: &[(usize, UnlockingScriptTemplate)],
        proto_wallet: &ProtoWallet,
    ) -> Result<Vec<u8>> {
        // For each template, derive the key and create the unlocking script
        // This is a stub that returns the raw_tx unchanged for now
        // Full implementation would derive keys per template and sign inputs
        tracing::debug!("Applying {} unlocking script templates", templates.len());

        // Read whole here: with no template, nothing below reads it.
        parse_transaction(raw_tx)?;
        let mut tx_data = raw_tx.clone();

        for (input_index, template) in templates {
            tracing::debug!(
                input_index = %input_index,
                derivation_prefix = %template.derivation_prefix,
                derivation_suffix = %template.derivation_suffix,
                script_type = ?template.script_type,
                "Applying template for input"
            );

            // Derive the signing key using BRC-29 protocol
            use bsv_rs::wallet::{Protocol, SecurityLevel};

            let brc29_protocol = Protocol::new(SecurityLevel::Counterparty, "3241645161d8");
            let key_id = format!(
                "{} {}",
                template.derivation_prefix, template.derivation_suffix
            );

            let signing_key = proto_wallet
                .key_deriver()
                .derive_private_key(&brc29_protocol, &key_id, &Counterparty::Self_)
                .map_err(|e| {
                    Error::TransactionError(format!("Template key derivation failed: {}", e))
                })?;

            let pubkey = signing_key.public_key();
            let pubkey_bytes = pubkey.to_compressed();

            // Build a locking script for sighash computation based on script type
            let locking_script = match template.script_type {
                ScriptType::P2PKH => {
                    // P2PKH locking script: OP_DUP OP_HASH160 <pubkey_hash> OP_EQUALVERIFY OP_CHECKSIG
                    let pubkey_hash = hash160(&pubkey_bytes);
                    let mut script = vec![0x76, 0xa9, 0x14];
                    script.extend_from_slice(&pubkey_hash);
                    script.extend_from_slice(&[0x88, 0xac]);
                    script
                }
                ScriptType::P2PK => {
                    // P2PK locking script: <pubkey> OP_CHECKSIG
                    let mut script = vec![pubkey_bytes.len() as u8];
                    script.extend_from_slice(&pubkey_bytes);
                    script.push(0xac);
                    script
                }
            };

            let sighash =
                compute_sighash(&tx_data, *input_index, &locking_script, template.satoshis)?;

            let signature = signing_key
                .sign(&sighash)
                .map_err(|e| Error::TransactionError(format!("Template signing failed: {}", e)))?;

            let unlocking_script =
                build_unlocking_script(&locking_script, &signature.to_der(), &pubkey_bytes)?;

            tx_data = insert_unlocking_script(&tx_data, *input_index, &unlocking_script)?;
        }

        Ok(tx_data)
    }
}

// =============================================================================
// Helper Functions
// =============================================================================

/// The BRC-29 counterparty of a stored coin, from its row's sender identity
/// key: none, or an empty string, is the wallet itself (the reference's
/// wallet payment and the wallet's own change both derive with the wallet
/// as counterparty when no other sender is named; a store written by an
/// earlier release or the stable line can hold the empty string), any other
/// key parsed, and a key that does not parse refused.
fn stored_counterparty(sender_identity_key: Option<&str>) -> Result<Counterparty> {
    match sender_identity_key {
        None | Some("") => Ok(Counterparty::Self_),
        Some(sender_key) => bsv_rs::primitives::PublicKey::from_hex(sender_key)
            .map(Counterparty::Other)
            .map_err(|e| Error::ValidationError(format!("Invalid sender key: {}", e))),
    }
}

/// Computes the sighash for a transaction input.
///
/// This implements BIP-143 style sighash computation for SegWit-like signing,
/// which BSV uses for all transactions.
fn compute_sighash(
    tx_data: &[u8],
    input_index: usize,
    locking_script: &[u8],
    satoshis: u64,
) -> Result<[u8; 32]> {
    // Parse transaction to get components
    let (version, mut inputs, outputs, locktime) = parse_transaction(tx_data)?;

    // Compute hashPrevouts (double SHA256 of all outpoints)
    let mut prevouts_data = Vec::new();
    for input in &inputs {
        prevouts_data.extend_from_slice(&input.txid);
        prevouts_data.extend_from_slice(&input.vout.to_le_bytes());
    }
    let hash_prevouts = sha256d(&prevouts_data);

    // Compute hashSequence (double SHA256 of all sequences)
    let mut sequence_data = Vec::new();
    for input in &inputs {
        sequence_data.extend_from_slice(&input.sequence.to_le_bytes());
    }
    let hash_sequence = sha256d(&sequence_data);

    // Compute hashOutputs (double SHA256 of all outputs)
    let mut outputs_data = Vec::new();
    for output in &outputs {
        outputs_data.extend_from_slice(&output.satoshis.to_le_bytes());
        outputs_data.extend_from_slice(&to_var_int(output.script.len() as u64));
        outputs_data.extend_from_slice(&output.script);
    }
    let hash_outputs = sha256d(&outputs_data);

    // Build the preimage for sighash
    let mut preimage = Vec::new();

    // nVersion
    preimage.extend_from_slice(&version.to_le_bytes());

    // hashPrevouts
    preimage.extend_from_slice(&hash_prevouts);

    // hashSequence
    preimage.extend_from_slice(&hash_sequence);

    // outpoint (this input's txid and vout)
    let input = input_at(&mut inputs, input_index)?;
    preimage.extend_from_slice(&input.txid);
    preimage.extend_from_slice(&input.vout.to_le_bytes());

    // scriptCode (the locking script being spent)
    preimage.extend_from_slice(&to_var_int(locking_script.len() as u64));
    preimage.extend_from_slice(locking_script);

    // value (satoshis)
    preimage.extend_from_slice(&satoshis.to_le_bytes());

    // nSequence
    preimage.extend_from_slice(&input.sequence.to_le_bytes());

    // hashOutputs
    preimage.extend_from_slice(&hash_outputs);

    // nLockTime
    preimage.extend_from_slice(&locktime.to_le_bytes());

    // sighash type (SIGHASH_ALL | SIGHASH_FORKID = 0x41)
    preimage.extend_from_slice(&0x41u32.to_le_bytes());

    // Double SHA256 the preimage
    Ok(sha256d(&preimage))
}

/// Parses exactly one whole transaction into its components; any other bytes
/// are an `Error::ValidationError`. Every entry of this module that takes a
/// transaction reads it here. Every count and length is read against the
/// bytes that are there: nothing is allocated from a count.
fn parse_transaction(tx_data: &[u8]) -> Result<(u32, Vec<TxInput>, Vec<TxOutput>, u32)> {
    let refused = |why: String| Error::ValidationError(format!("not one whole transaction: {why}"));
    let mut reader = Reader::new(tx_data);
    let parts = read_transaction(&mut reader).map_err(|e| refused(e.to_string()))?;
    match reader.remaining() {
        0 => Ok(parts),
        more => Err(refused(format!("{more} bytes follow its lock time"))),
    }
}

fn read_transaction(
    reader: &mut Reader<'_>,
) -> bsv_rs::Result<(u32, Vec<TxInput>, Vec<TxOutput>, u32)> {
    let version = reader.read_u32_le()?;

    let mut inputs = Vec::new();
    for _ in 0..reader.read_var_int()? {
        let mut txid = [0u8; 32];
        txid.copy_from_slice(reader.read_bytes(32)?);
        inputs.push(TxInput {
            txid,
            vout: reader.read_u32_le()?,
            script: reader.read_var_bytes()?.to_vec(),
            sequence: reader.read_u32_le()?,
        });
    }

    let mut outputs = Vec::new();
    for _ in 0..reader.read_var_int()? {
        outputs.push(TxOutput {
            satoshis: reader.read_u64_le()?,
            script: reader.read_var_bytes()?.to_vec(),
        });
    }

    Ok((version, inputs, outputs, reader.read_u32_le()?))
}

/// The input at `index`, or an error where the transaction has none there.
fn input_at(inputs: &mut [TxInput], index: usize) -> Result<&mut TxInput> {
    let count = inputs.len();
    inputs.get_mut(index).ok_or_else(|| {
        Error::ValidationError(format!("input {index} out of range ({count} inputs)"))
    })
}

/// Transaction input structure.
struct TxInput {
    txid: [u8; 32],
    vout: u32,
    script: Vec<u8>,
    sequence: u32,
}

/// Transaction output structure.
struct TxOutput {
    satoshis: u64,
    script: Vec<u8>,
}

/// Validates that the derived public key's hash160 matches the P2PKH locking script.
/// P2PKH format: 76 a9 14 <20-byte-hash160> 88 ac
///
/// For non-P2PKH scripts (not matching the 25-byte pattern), validation is skipped.
/// For P2PKH scripts, a mismatch between the derived pubkey hash and the script hash
/// is an error -- this catches wrong key derivation before broadcasting.
fn validate_p2pkh_pubkey_match(pubkey_hash160: &[u8; 20], locking_script: &[u8]) -> Result<()> {
    if locking_script.len() == 25
        && locking_script[0] == 0x76
        && locking_script[1] == 0xa9
        && locking_script[2] == 0x14
        && locking_script[23] == 0x88
        && locking_script[24] == 0xac
    {
        let script_hash160 = &locking_script[3..23];
        if pubkey_hash160 != script_hash160 {
            return Err(Error::SigningError(format!(
                "Derived pubkey hash160 {} does not match locking script hash160 {}",
                hex::encode(pubkey_hash160),
                hex::encode(script_hash160)
            )));
        }
    }
    Ok(())
}

/// Builds an unlocking script based on the locking script type.
fn build_unlocking_script(
    locking_script: &[u8],
    signature: &[u8],
    pubkey: &[u8],
) -> Result<Vec<u8>> {
    // Check if this is a P2PKH script
    // P2PKH: OP_DUP OP_HASH160 <20 bytes> OP_EQUALVERIFY OP_CHECKSIG
    // Bytes: 76 a9 14 <20 bytes pubkey hash> 88 ac
    if locking_script.len() == 25
        && locking_script[0] == 0x76  // OP_DUP
        && locking_script[1] == 0xa9  // OP_HASH160
        && locking_script[2] == 0x14  // Push 20 bytes
        && locking_script[23] == 0x88 // OP_EQUALVERIFY
        && locking_script[24] == 0xac
    // OP_CHECKSIG
    {
        // P2PKH unlocking script: <sig> <pubkey>
        let mut unlocking = Vec::new();

        // Signature with sighash byte
        let sig_with_hashtype: Vec<u8> = signature
            .iter()
            .copied()
            .chain(std::iter::once(0x41)) // SIGHASH_ALL | SIGHASH_FORKID
            .collect();

        // Push signature
        unlocking.push(sig_with_hashtype.len() as u8);
        unlocking.extend_from_slice(&sig_with_hashtype);

        // Push pubkey
        unlocking.push(pubkey.len() as u8);
        unlocking.extend_from_slice(pubkey);

        return Ok(unlocking);
    }

    // Check if this is a P2PK script
    // P2PK: <pubkey> OP_CHECKSIG
    if locking_script.len() >= 35
        && (locking_script[0] == 33 || locking_script[0] == 65)
        && locking_script[locking_script.len() - 1] == 0xac
    {
        // P2PK unlocking script: <sig>
        let mut unlocking = Vec::new();

        let sig_with_hashtype: Vec<u8> = signature
            .iter()
            .copied()
            .chain(std::iter::once(0x41))
            .collect();

        unlocking.push(sig_with_hashtype.len() as u8);
        unlocking.extend_from_slice(&sig_with_hashtype);

        return Ok(unlocking);
    }

    // Unknown script type - return error
    Err(Error::TransactionError(format!(
        "Unknown locking script type: {}",
        hex::encode(locking_script)
    )))
}

/// Inserts an unlocking script into a transaction at the specified input index.
fn insert_unlocking_script(
    tx_data: &[u8],
    input_index: usize,
    unlocking_script: &[u8],
) -> Result<Vec<u8>> {
    let (version, mut inputs, outputs, locktime) = parse_transaction(tx_data)?;
    input_at(&mut inputs, input_index)?.script = unlocking_script.to_vec();
    Ok(serialize(version, &inputs, &outputs, locktime))
}

/// Rewrite one input's nSequence in serialized transaction bytes (BRC-100
/// `signAction` spends may carry `sequenceNumber`; covenant spends grind it).
/// Everything else is copied byte for byte.
pub fn set_input_sequence(tx_data: &[u8], input_index: u32, sequence: u32) -> Result<Vec<u8>> {
    let (version, mut inputs, outputs, locktime) = parse_transaction(tx_data)?;
    input_at(&mut inputs, input_index as usize)?.sequence = sequence;
    Ok(serialize(version, &inputs, &outputs, locktime))
}

/// The transaction's bytes, from its components.
fn serialize(version: u32, inputs: &[TxInput], outputs: &[TxOutput], locktime: u32) -> Vec<u8> {
    let mut result = Vec::new();
    result.extend_from_slice(&version.to_le_bytes());
    result.extend_from_slice(&to_var_int(inputs.len() as u64));
    for input in inputs {
        result.extend_from_slice(&input.txid);
        result.extend_from_slice(&input.vout.to_le_bytes());
        result.extend_from_slice(&to_var_int(input.script.len() as u64));
        result.extend_from_slice(&input.script);
        result.extend_from_slice(&input.sequence.to_le_bytes());
    }
    result.extend_from_slice(&to_var_int(outputs.len() as u64));
    for output in outputs {
        result.extend_from_slice(&output.satoshis.to_le_bytes());
        result.extend_from_slice(&to_var_int(output.script.len() as u64));
        result.extend_from_slice(&output.script);
    }
    result.extend_from_slice(&locktime.to_le_bytes());
    result
}

// =============================================================================
// Tests
// =============================================================================

#[cfg(test)]
mod tests {
    use super::*;
    use bsv_rs::primitives::from_var_int;

    #[test]
    fn a_stored_sender_names_the_counterparty() {
        assert!(matches!(stored_counterparty(None), Ok(Counterparty::Self_)));
        assert!(matches!(
            stored_counterparty(Some("")),
            Ok(Counterparty::Self_)
        ));
        let key = PrivateKey::from_bytes(&[7u8; 32]).unwrap().public_key();
        assert!(matches!(
            stored_counterparty(Some(&key.to_hex())),
            Ok(Counterparty::Other(other)) if other == key
        ));
        for text in [" ", "zz", "02"] {
            let refused = stored_counterparty(Some(text)).map(|_| ()).unwrap_err();
            assert!(
                refused.to_string().contains("Invalid sender key: "),
                "{text:?}: {refused}"
            );
        }
    }

    #[test]
    fn test_from_var_int() {
        // Amended (bsv-rs 0.6.0 migration): the local reader is gone; the same
        // rows now run against `bsv_rs::primitives::from_var_int`, whose rule
        // is the one of the `Reader` the transaction parser above uses. One row is added: 0.6.0 reads the
        // node's canonical CompactSize, so 252 in three bytes is refused
        // (bitcoin-sv@6504a3af src/serialize.h:315-340), where the local
        // reader accepted it.
        // Single byte
        assert_eq!(from_var_int(&[0x00]).unwrap(), (0, 1));
        assert_eq!(from_var_int(&[0xfc]).unwrap(), (252, 1));

        // Two bytes
        assert_eq!(from_var_int(&[0xfd, 0xfd, 0x00]).unwrap(), (253, 3));
        assert_eq!(from_var_int(&[0xfd, 0xff, 0xff]).unwrap(), (65535, 3));

        // Four bytes
        assert_eq!(
            from_var_int(&[0xfe, 0x00, 0x00, 0x01, 0x00]).unwrap(),
            (65536, 5)
        );

        // Eight bytes
        assert_eq!(
            from_var_int(&[0xff, 0x00, 0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00]).unwrap(),
            (4294967296, 9)
        );

        // Non-canonical: refused
        assert!(from_var_int(&[0xfd, 0xfc, 0x00]).is_err());
        // Truncated: refused
        assert!(from_var_int(&[]).is_err());
        assert!(from_var_int(&[0xfd, 0xfd]).is_err());
    }

    #[test]
    fn test_write_varint() {
        // Amended (bsv-rs 0.6.0 migration): the local writer is gone; the same
        // rows now run against `bsv_rs::primitives::to_var_int`, which the
        // serializers above call.
        let mut buf = Vec::new();

        // Single byte
        buf.extend_from_slice(&to_var_int(0));
        assert_eq!(buf, vec![0x00]);

        buf.clear();
        buf.extend_from_slice(&to_var_int(252));
        assert_eq!(buf, vec![0xfc]);

        // Two bytes
        buf.clear();
        buf.extend_from_slice(&to_var_int(253));
        assert_eq!(buf, vec![0xfd, 0xfd, 0x00]);

        buf.clear();
        buf.extend_from_slice(&to_var_int(65535));
        assert_eq!(buf, vec![0xfd, 0xff, 0xff]);
    }

    #[test]
    fn test_double_sha256() {
        // Amended (bsv-rs 0.6.0 migration): the local copy is gone; the same
        // vector now runs against `bsv_rs::primitives::sha256d`, its home.
        // Test vector: empty string
        let result = sha256d(&[]);
        let expected =
            hex::decode("5df6e0e2761359d30a8275058e299fcc0381534545f55cf43e41983f5d4c9456")
                .unwrap();
        assert_eq!(result.to_vec(), expected);
    }

    #[test]
    fn test_build_unlocking_script_p2pkh() {
        // Create a P2PKH locking script
        let pubkey_hash = [0u8; 20];
        let mut locking_script = vec![0x76, 0xa9, 0x14];
        locking_script.extend_from_slice(&pubkey_hash);
        locking_script.extend_from_slice(&[0x88, 0xac]);

        // Create a dummy signature and pubkey
        let signature = vec![0x30, 0x44]; // Simplified - just testing structure
        let pubkey = vec![0x02; 33]; // Compressed pubkey prefix

        let result = build_unlocking_script(&locking_script, &signature, &pubkey).unwrap();

        // Should have: push_sig + sig + hashtype + push_pubkey + pubkey
        assert!(!result.is_empty());
        // First byte is length of signature + hashtype
        assert_eq!(result[0], 3); // 2 byte sig + 1 byte hashtype
    }

    #[test]
    fn test_wallet_signer_new() {
        let signer = WalletSigner::new(None);
        assert!(signer.root_key.is_none());

        let key = PrivateKey::random();
        let signer = WalletSigner::new(Some(key));
        assert!(signer.root_key.is_some());
    }

    #[test]
    fn test_create_unlock_template() {
        let signer = WalletSigner::new(None);
        let template = signer.create_unlock_template("aabbcc", "ddeeff", ScriptType::P2PKH, 5000);

        assert_eq!(template.derivation_prefix, "aabbcc");
        assert_eq!(template.derivation_suffix, "ddeeff");
        assert_eq!(template.script_type, ScriptType::P2PKH);
        assert_eq!(template.satoshis, 5000);
    }

    #[test]
    fn test_create_unlock_template_p2pk() {
        let signer = WalletSigner::new(None);
        let template = signer.create_unlock_template("1234", "5678", ScriptType::P2PK, 10000);

        assert_eq!(template.derivation_prefix, "1234");
        assert_eq!(template.derivation_suffix, "5678");
        assert_eq!(template.script_type, ScriptType::P2PK);
        assert_eq!(template.satoshis, 10000);
    }

    #[test]
    fn test_unlocking_script_template_serialization() {
        let template = UnlockingScriptTemplate {
            derivation_prefix: "aabb".to_string(),
            derivation_suffix: "ccdd".to_string(),
            script_type: ScriptType::P2PKH,
            satoshis: 1000,
        };

        let json = serde_json::to_string(&template).unwrap();
        let deserialized: UnlockingScriptTemplate = serde_json::from_str(&json).unwrap();

        assert_eq!(deserialized.derivation_prefix, "aabb");
        assert_eq!(deserialized.derivation_suffix, "ccdd");
        assert_eq!(deserialized.script_type, ScriptType::P2PKH);
    }

    #[test]
    fn test_script_type_equality() {
        assert_eq!(ScriptType::P2PKH, ScriptType::P2PKH);
        assert_eq!(ScriptType::P2PK, ScriptType::P2PK);
        assert_ne!(ScriptType::P2PKH, ScriptType::P2PK);
    }

    #[test]
    fn test_hash160() {
        // Amended (bsv-rs 0.6.0 migration): the local copy is gone; the same
        // vector now runs against `bsv_rs::primitives::hash160`, its home.
        // Test with a known value - empty input
        let result = hash160(&[]);
        // SHA256 of empty = e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855
        // RIPEMD160 of that = b472a266d0bd89c13706a4132ccfb16f7c3b9fcb
        let expected = hex::decode("b472a266d0bd89c13706a4132ccfb16f7c3b9fcb").unwrap();
        assert_eq!(result.to_vec(), expected);
    }

    #[test]
    fn set_input_sequence_rewrites_only_the_target_input() {
        // 2-input, 1-output skeleton: version 1, empty scripts, seq 0xffffffff.
        let mut tx = Vec::new();
        tx.extend_from_slice(&1u32.to_le_bytes());
        tx.push(2);
        for vout in 0u32..2 {
            tx.extend_from_slice(&[0xabu8; 32]);
            tx.extend_from_slice(&vout.to_le_bytes());
            tx.push(0);
            tx.extend_from_slice(&0xffff_ffffu32.to_le_bytes());
        }
        tx.push(1);
        tx.extend_from_slice(&1000u64.to_le_bytes());
        tx.push(0);
        tx.extend_from_slice(&0u32.to_le_bytes());

        let out = set_input_sequence(&tx, 1, 0x1234_5678).unwrap();
        assert_eq!(out.len(), tx.len());
        let (_, inputs, _, _) = parse_transaction(&out).unwrap();
        assert_eq!(inputs[0].sequence, 0xffff_ffff);
        assert_eq!(inputs[1].sequence, 0x1234_5678);
        // Everything but the 4 sequence bytes is identical.
        let differing = out.iter().zip(tx.iter()).filter(|(a, b)| a != b).count();
        assert!(differing > 0 && differing <= 4, "{differing} bytes differ");
        assert!(set_input_sequence(&tx, 2, 1).is_err(), "out of range input");
    }

    #[test]
    fn the_digest_the_toolbox_signs_with_is_the_nodes_for_a_p2pkh_all_forkid_spend() {
        // The bsv-rs 0.7.0 migration (0.9.0): bsv-rs's default signing digest
        // moved to the node's dispatch and scriptCode; this signer computes
        // its own BIP143 digest (ALL|FORKID over the locking script), so it is
        // pinned here against a row the node accepts. The vector is
        // bsv-script-lean v1.1.1 `corpus/signer/p2pkh.jsonl` row
        // `signer-p2pkh-00001` (ALL|FORKID, post-Chronicle, throwaway regtest
        // key, synthetic outpoint); the digest and txid are the control column
        // of its record `docs/records/20261017-020326-s3-147-signer-column-
        // bsv-rs-s3.json`, judged valid by bitcoin-sv v1.2.3 `verifyscript`
        // under the block and the relay words.
        let unsigned = hex::decode(
            "02000000011c6bc78a8a550405d5c1aa696da005e5a32fc2be2a3c5dc4220f17e751929cb4\
             0100000000ffffffff01942f2a00000000001976a914e4300371dca95f736069d5c61743587b\
             ddbf10da88ac00000000",
        )
        .unwrap();
        let lock = hex::decode("76a914995eb547f6d64595a8c91b325daa5519123a715088ac").unwrap();
        let satoshis = 2_767_692;

        let digest = compute_sighash(&unsigned, 0, &lock, satoshis).unwrap();
        assert_eq!(
            hex::encode(digest),
            "737019101a2340f7f56047d03ff616c4b858c6829c3fa25adac60bac72a906b3"
        );

        // Signed and assembled as `sign_transaction` does, the spend is the
        // record's transaction (RFC 6979 signatures, so byte for byte).
        let key = PrivateKey::from_hex(
            "c3ab537583ef5b0072450344dd3d0d973010c5da49c525289af0e4d98dab3fe5",
        )
        .unwrap();
        let pubkey = key.public_key().to_compressed();
        validate_p2pkh_pubkey_match(&hash160(&pubkey), &lock).unwrap();
        let signature = key.sign(&digest).unwrap();
        let unlock = build_unlocking_script(&lock, &signature.to_der(), &pubkey).unwrap();
        let signed = insert_unlocking_script(&unsigned, 0, &unlock).unwrap();
        let mut txid = sha256d(&signed);
        txid.reverse();
        assert_eq!(
            hex::encode(txid),
            "e418f32d280c6e1cc6f62d881a8db88469c3599e0eeb5d2711d6601c55c97a96"
        );
    }

    /// Version 1, `inputs` empty inputs, one output of 1,000 satoshis.
    fn unsigned(inputs: u8) -> Vec<u8> {
        let mut tx = 1u32.to_le_bytes().to_vec();
        tx.push(inputs);
        for vout in 0..inputs {
            tx.extend_from_slice(&[0xab; 32]);
            tx.extend_from_slice(&u32::from(vout).to_le_bytes());
            tx.push(0);
            tx.extend_from_slice(&[0xff; 4]);
        }
        tx.push(1);
        tx.extend_from_slice(&1000u64.to_le_bytes());
        tx.push(0);
        tx.extend_from_slice(&[0; 4]);
        tx
    }

    /// The wallet's own coin, its script the one its derived key opens.
    fn own_coin(wallet: &ProtoWallet) -> SignerInput {
        use bsv_rs::wallet::{Protocol, SecurityLevel};
        let key = wallet
            .key_deriver()
            .derive_private_key(
                &Protocol::new(SecurityLevel::Counterparty, "3241645161d8"),
                "prefix suffix",
                &Counterparty::Self_,
            )
            .unwrap();
        let hash = hash160(&key.public_key().to_compressed());
        let lock = [&[0x76, 0xa9, 0x14][..], &hash, &[0x88, 0xac]].concat();
        SignerInput {
            vin: 0,
            source_txid: "ab".repeat(32),
            source_vout: 0,
            satoshis: 1_000,
            source_locking_script: Some(lock),
            unlocking_script: None,
            derivation_prefix: Some("prefix".to_string()),
            derivation_suffix: Some("suffix".to_string()),
            sender_identity_key: None,
        }
    }

    #[test]
    fn sign_input_answers_an_error_for_an_input_the_transaction_does_not_have() {
        let wallet = ProtoWallet::new(Some(PrivateKey::from_bytes(&[7u8; 32]).unwrap()));
        let signer = WalletSigner::new(None);
        let coin = own_coin(&wallet);
        let tx = unsigned(2);
        for index in [0, 1] {
            assert!(!signer
                .sign_input(&tx, index, &coin, &wallet)
                .unwrap()
                .is_empty());
        }
        for index in [2, u32::MAX] {
            match signer.sign_input(&tx, index, &coin, &wallet) {
                Err(Error::ValidationError(why)) => {
                    assert_eq!(why, format!("input {index} out of range (2 inputs)"));
                }
                other => panic!("input {index}: {other:?}"),
            }
        }
        // A script has nowhere to go in an input that is not there.
        assert!(insert_unlocking_script(&tx, 2, &[0x51]).is_err());
    }

    #[test]
    fn a_count_or_a_length_past_the_bytes_is_an_error() {
        let most = [0xffu8; 9]; // 2^64-1
        let wrapping = [&[0xffu8][..], &(u64::MAX - 40).to_le_bytes()].concat();
        let version = 1u32.to_le_bytes();
        for (what, tx) in [
            ("inputs", [&version[..], &most].concat()),
            (
                "input script",
                [&version[..], &[1], &[7; 36], &most].concat(),
            ),
            (
                "input script that wraps",
                [&version[..], &[1], &[7; 36], &wrapping, &[0; 60]].concat(),
            ),
            ("outputs", [&version[..], &[0], &most].concat()),
            (
                "output script",
                [&version[..], &[0], &[1], &[0; 8], &most, &[0; 20]].concat(),
            ),
        ] {
            assert!(
                matches!(
                    set_input_sequence(&tx, 0, 1),
                    Err(Error::ValidationError(_))
                ),
                "{what}"
            );
        }
    }

    /// The answer of each entry that is given a transaction's bytes, with an
    /// input to act on and, where the entry takes a list, with none.
    fn every_entry(tx: &[u8]) -> Vec<(&'static str, Result<Vec<u8>>)> {
        let wallet = ProtoWallet::new(Some(PrivateKey::from_bytes(&[7u8; 32]).unwrap()));
        let signer = WalletSigner::new(None);
        let coin = own_coin(&wallet);
        let scripted = SignerInput {
            unlocking_script: Some(vec![0x51]),
            ..coin.clone()
        };
        let template = signer.create_unlock_template("prefix", "suffix", ScriptType::P2PKH, 1_000);
        let sign = |inputs: &[SignerInput]| signer.sign_transaction(tx, inputs, &wallet);
        let apply = |templates: &[(usize, UnlockingScriptTemplate)]| {
            signer.apply_templates(&mut tx.to_vec(), templates, &wallet)
        };
        vec![
            ("sign_input", signer.sign_input(tx, 0, &coin, &wallet)),
            ("sign_transaction", sign(std::slice::from_ref(&coin))),
            ("sign_transaction, a script given", sign(&[scripted])),
            ("sign_transaction, no inputs", sign(&[])),
            ("apply_templates", apply(&[(0, template)])),
            ("apply_templates, no templates", apply(&[])),
            (
                "insert_unlocking_script",
                insert_unlocking_script(tx, 0, &[0x51]),
            ),
            ("set_input_sequence", set_input_sequence(tx, 0, 1)),
        ]
    }

    #[test]
    fn every_entry_reads_exactly_one_whole_transaction() {
        let whole = unsigned(1);
        for (entry, answer) in every_entry(&whole) {
            assert!(answer.is_ok(), "{entry}: {answer:?}");
        }
        let longer = [&whole[..], &[0]].concat();
        let twice = [&whole[..], &whole].concat();
        let shorter = &whole[..whole.len() - 1];
        let mut wrong = Vec::new();
        for (what, tx) in [
            ("one byte more", &longer[..]),
            ("two transactions", &twice),
            ("one byte less", shorter),
            ("no bytes", &[]),
        ] {
            for (entry, answer) in every_entry(tx) {
                if !matches!(answer, Err(Error::ValidationError(_))) {
                    wrong.push(format!("{what}: {entry}: {:?}", answer.map(|_| "taken")));
                }
            }
        }
        assert!(wrong.is_empty(), "{wrong:#?}");
    }
}
