//! Specifications of the bank, run in memory against the real object protocol.

use bank_domain::{
    Account, AccountEvent::*, AccountSummary, Balance, Deposit, Open, Rejection, Summary,
    WELCOME_BONUS, Withdraw, model,
};
use crucible_memory::{Faults, Limits, Story};

fn opened(owner: &str) -> bank_domain::AccountEvent {
    Opened { owner: owner.into() }
}

#[test]
fn the_model_is_valid() {
    let manifest = model().manifest();
    assert_eq!(manifest.class_name, "BankDomain");
    assert_eq!(manifest.views, vec!["AccountSummary"]);
    assert_eq!(manifest.policies, vec!["WelcomeBonus"]);
}

#[test]
fn opening_an_account_pays_the_welcome_bonus() {
    Story::new(model())
        .when::<Account, Open>("a-1", Open { owner: "ann".into() })
        .then_reply(())
        .then_events::<Account>("a-1", [opened("ann"), Deposited { amount: WELCOME_BONUS }])
        .then_view::<AccountSummary>(
            "a-1",
            Summary { owner: Some("ann".into()), balance: WELCOME_BONUS, transactions: 1 },
        );
}

#[test]
fn history_does_not_retrigger_the_bonus() {
    // `given` events reach views but never policies: no second bonus, nothing to assert.
    Story::new(model())
        .given::<Account>("a-1", [opened("ann"), Deposited { amount: 100 }])
        .when::<Account, Deposit>("a-1", Deposit { amount: 5 })
        .then_reply(Balance { balance: 105 })
        .then_events::<Account>("a-1", [Deposited { amount: 5 }])
        .then_view::<AccountSummary>(
            "a-1",
            Summary { owner: Some("ann".into()), balance: 105, transactions: 2 },
        );
}

#[test]
fn withdrawing_more_than_the_balance_is_rejected() {
    Story::new(model())
        .given::<Account>("a-1", [opened("ann"), Deposited { amount: 100 }])
        .when::<Account, Withdraw>("a-1", Withdraw { amount: 500 })
        .then_rejected(Rejection::InsufficientFunds { balance: 100, requested: 500 })
        .then_events::<Account>("a-1", []);
}

#[test]
fn commands_to_an_unopened_account_are_rejected() {
    Story::new(model())
        .when::<Account, Deposit>("nobody", Deposit { amount: 5 })
        .then_rejected(Rejection::NotOpen);
}

#[test]
fn stories_chain_whens() {
    Story::new(model())
        .given::<Account>("a-1", [opened("ann")])
        .when::<Account, Deposit>("a-1", Deposit { amount: 50 })
        .then_events::<Account>("a-1", [Deposited { amount: 50 }])
        .when::<Account, Withdraw>("a-1", Withdraw { amount: 20 })
        .then_reply(Balance { balance: 30 })
        .then_events::<Account>("a-1", [Withdrew { amount: 20 }]);
}

#[test]
fn resending_a_command_returns_the_original_receipt() {
    Story::new(model())
        .given::<Account>("a-1", [opened("ann")])
        .given_command_as::<Account, Deposit>("dep-1", "a-1", Deposit { amount: 50 })
        .when_as::<Account, Deposit>("dep-1", "a-1", Deposit { amount: 50 })
        .then_duplicate()
        .then_reply(Balance { balance: 50 })
        .then_events::<Account>("a-1", [])
        .then_state::<Account>(
            "a-1",
            bank_domain::AccountState { owner: Some("ann".into()), balance: 50 },
        );
}

#[test]
fn reusing_a_command_id_for_a_different_command_is_refused() {
    Story::new(model())
        .given::<Account>("a-1", [opened("ann")])
        .given_command_as::<Account, Deposit>("dep-1", "a-1", Deposit { amount: 50 })
        .when_as::<Account, Deposit>("dep-1", "a-1", Deposit { amount: 60 })
        .then_command_id_reused()
        .then_events::<Account>("a-1", []);
}

#[test]
#[should_panic(expected = "unasserted")]
fn an_unasserted_event_fails_the_story() {
    let _ = Story::new(model())
        .given::<Account>("a-1", [opened("ann")])
        .when::<Account, Deposit>("a-1", Deposit { amount: 5 });
}

#[test]
#[should_panic(expected = "then_events Account/a-1")]
fn policy_events_are_consequences_of_when() {
    // The bonus deposit lands on the same stream after settling: leaving it out is a mismatch.
    let _ = Story::new(model())
        .when::<Account, Open>("a-1", Open { owner: "ann".into() })
        .then_events::<Account>("a-1", [opened("ann")]);
}

#[test]
#[should_panic(expected = "Deposited")]
fn unasserted_policy_events_are_listed() {
    // Asserting only the reply leaves both events unasserted, the policy's deposit included.
    let _ = Story::new(model())
        .when::<Account, Open>("a-1", Open { owner: "ann".into() })
        .then_reply(());
}

#[test]
#[should_panic(expected = "unasserted")]
fn an_unasserted_rejection_fails_the_story() {
    let _ = Story::new(model()).when::<Account, Withdraw>("a-1", Withdraw { amount: 1 });
}

#[test]
#[should_panic(expected = "then_events Account/a-1")]
fn wrong_events_fail_the_story() {
    let _ = Story::new(model())
        .given::<Account>("a-1", [opened("ann")])
        .when::<Account, Deposit>("a-1", Deposit { amount: 5 })
        .then_events::<Account>("a-1", [Deposited { amount: 6 }]);
}

#[test]
fn the_welcome_bonus_is_paid_exactly_once_despite_faults() {
    // Deliveries fail or lose their acknowledgement half the time; redeliveries must be deduped
    // (policy checkpoint, then the deterministic command id at the account).
    for seed in 0..20 {
        Story::new(model())
            .with_faults(Faults { fail_delivery: 0.3, lose_ack: 0.3, seed })
            .with_limits(Limits { max_attempts: 100, ..Limits::default() })
            .when::<Account, Open>("a-1", Open { owner: "ann".into() })
            .then_events::<Account>("a-1", [opened("ann"), Deposited { amount: WELCOME_BONUS }])
            .then_view::<AccountSummary>(
                "a-1",
                Summary { owner: Some("ann".into()), balance: WELCOME_BONUS, transactions: 1 },
            );
    }
}
