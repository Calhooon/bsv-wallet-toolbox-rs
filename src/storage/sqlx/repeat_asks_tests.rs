//! How many answers are kept, and what an ask nobody waited for leaves.

use super::*;

const SAID: AliveCheck = AliveCheck::NotAlive;

/// As if every answer kept had been heard a wait ago.
fn age(asks: &RepeatAsks) {
    for last in asks.0.lock().unwrap().values() {
        if let Some(heard) = last.try_lock().unwrap().as_mut() {
            heard.at -= NODE_WORD_WAIT;
        }
    }
}

fn kept(asks: &RepeatAsks) -> usize {
    asks.0.lock().unwrap().len()
}

#[tokio::test]
async fn old_answers_go_and_with_no_room_nobody_is_asked() {
    let asks = RepeatAsks::default();
    for n in 0..MAX_KEPT {
        assert_eq!(asks.said_of(&n.to_string(), async { SAID }).await, SAID);
    }
    assert_eq!(kept(&asks), MAX_KEPT);
    let said = asks.said_of("another", async { panic!("asked") }).await;
    assert_eq!(said, AliveCheck::CouldNotLook);
    assert_eq!(asks.said_of("7", async { panic!("asked") }).await, SAID);

    age(&asks);
    assert_eq!(asks.said_of("another", async { SAID }).await, SAID);
    assert_eq!(kept(&asks), 1, "the old ones went");
}

#[tokio::test]
async fn an_ask_whose_caller_went_away_counts_as_the_last() {
    let asks = RepeatAsks::default();
    let left = asks.said_of("a", std::future::pending());
    let short = std::time::Duration::from_millis(20);
    assert!(tokio::time::timeout(short, left).await.is_err());
    let said = asks.said_of("a", async { panic!("asked") }).await;
    assert_eq!(said, AliveCheck::CouldNotLook);

    age(&asks);
    assert_eq!(asks.said_of("a", async { SAID }).await, SAID);
}
