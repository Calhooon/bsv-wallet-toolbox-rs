//! #972: what the doors' witnesses of a script past the memory budget share.
//! From bsv-rs 0.11 the budget (`DOOR_STACK_MEMORY_BYTES`) counts a signature
//! check's scriptCode and preimage, about three times the script's length: a
//! spend past it is not judged, where before it got a verdict.

use crate::Error;
use bsv_rs::primitives::PrivateKey;
use bsv_rs::script::ScriptResource;
use bsv_rs::transaction::beef_stream::SpendRefusal;
use bsv_rs::transaction::Transaction;

/// The push of a well-formed `ALL|FORKID` signature that verifies nothing.
pub(super) const JUNK_SIGNATURE: &str = "09300602010102010141";

/// A pay-to-key script followed by `OP_RETURN` and 34,000,000 bytes no spend
/// runs, in hexadecimal.
pub(super) fn long_signature_coin() -> String {
    const DATA: u32 = 34_000_000;
    let key = PrivateKey::from_hex(&format!("{:064x}", 7)).unwrap();
    let length = hex::encode(DATA.to_le_bytes());
    let data = "00".repeat(DATA as usize);
    format!("21{}ac6a4e{length}{data}", key.public_key().to_hex())
}

/// `error` refuses input 0 of `spender` as a decline that names the limit,
/// and the host meets an argument refusal with that text.
pub(super) fn assert_memory_decline(error: Error, spender: &Transaction) {
    let Error::SpendRefused {
        txid,
        input: Some(0),
        why: SpendRefusal::Resource(limit),
        ..
    } = &error
    else {
        panic!("expected a resource decline, got {error:?}");
    };
    assert_eq!(txid, &spender.id());
    assert!(matches!(limit.resource, ScriptResource::Stack));
    assert_eq!(limit.limit, 100_000_000);
    match bsv_rs::Error::from(error) {
        bsv_rs::Error::WalletRefusal {
            class: bsv_rs::WalletRefusalClass::InvalidParameter,
            message,
        } => assert!(
            message.ends_with(": Stack memory usage has exceeded 100000000 bytes"),
            "{message}"
        ),
        other => panic!("{other:?}"),
    }
}
