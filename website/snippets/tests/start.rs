//! The "Start here" pages' code: a glimpse of the bank, specified with a story.

use bank_domain::{Account, AccountEvent::*, Rejection, Withdraw, model};
use gesta_memory::Story;

#[test]
fn an_overdraft_is_rejected() {
    // ANCHOR: story
    Story::new(model())
        .given::<Account>(
            "a-1",
            [Opened { owner: "ann".into(), holder: None }, Deposited { amount: 100, note: None }],
        )
        .when::<Account, Withdraw>("a-1", Withdraw { amount: 500 })
        .then_rejected(Rejection::InsufficientFunds { balance: 100, requested: 500 })
        .then_events::<Account>("a-1", []);
    // ANCHOR_END: story
}
