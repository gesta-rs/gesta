//! Watches in stories: every state a client watching a view key was shown.

use bank_domain::{
    Account, AccountEvent::*, AccountSummary, Balance, Deposit, LEDGER, MIGRATIONS, Summary, model,
};
use gesta_memory::Story;

fn summary(balance: u64, transactions: u32) -> Summary {
    Summary { owner: Some("ann".into()), balance, transactions }
}

// ANCHOR: watch-story
#[test]
fn a_watched_summary_shows_each_balance_it_reaches() {
    Story::new(model())
        .with_database(LEDGER, MIGRATIONS)
        .given::<Account>("a-1", [Opened { owner: "ann".into(), holder: None }])
        .watch_view::<AccountSummary>("a-1")
        .when::<Account, Deposit>("a-1", Deposit { amount: 5, note: None })
        .then_reply(Balance { balance: 5 })
        .then_events::<Account>("a-1", [Deposited { amount: 5, note: None }])
        .then_watched::<AccountSummary>("a-1", [summary(0, 0), summary(5, 1)]);
}
// ANCHOR_END: watch-story
