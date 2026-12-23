//! The abort's mark of a synced request's history (#839).

use std::collections::HashMap;

use serde_json::{json, Value};

use super::{mapped_history, merged_history};

fn mark(day: u32, transaction: i64, closed: &[i64]) -> Value {
    let when = format!("2026-01-{day:02}T00:00:00+00:00");
    json!({"when": when, "transactionId": transaction, "closed": closed})
}

fn abort_of(history: &str) -> Value {
    serde_json::from_str::<Value>(history).unwrap()["abort"].clone()
}

/// The sender's numbers of the transaction and of its outputs become this
/// store's, an output not held here left out; a mark of a transaction not
/// held here is taken off, the notes kept.
#[test]
fn a_synced_mark_names_this_stores_rows() {
    let transactions = HashMap::from([(5, 50)]);
    let outputs = HashMap::from([(7, 70), (8, 80)]);
    let map = |mark: Value| {
        let history = json!({"notes": [{"what": "x"}], "abort": mark}).to_string();
        mapped_history(&history, None, 1, &transactions, &outputs)
    };
    assert_eq!(
        abort_of(&map(mark(1, 5, &[7, 8, 9]))),
        mark(1, 50, &[70, 80])
    );
    assert_eq!(map(mark(1, 6, &[7])), r#"{"notes":[{"what":"x"}]}"#);
}

/// Of two marks the later stands, whichever store holds it; a recovered mark
/// is not made fresh by the same abort's, and is by a later abort's.
#[test]
fn the_later_mark_stands() {
    let history = |mark: &Value| json!({"abort": mark}).to_string();
    let (first, second) = (mark(1, 5, &[7]), mark(2, 5, &[7]));
    let mut recovered = first.clone();
    recovered["recovered"] = json!("2026-01-03T00:00:00+00:00");
    for (held, incoming, stands) in [
        (&first, &second, &second),
        (&second, &first, &second),
        (&first, &recovered, &recovered),
        (&recovered, &first, &recovered),
        (&recovered, &second, &second),
    ] {
        let merged = merged_history(&history(held), &history(incoming));
        assert_eq!(&abort_of(&merged), stands);
    }
    assert_eq!(abort_of(&merged_history("{}", &history(&first))), first);
    assert_eq!(merged_history(&history(&first), "{}"), history(&first));
}
