//! Specifications of the bank, run in memory against the real object protocol.

use bank_domain::{
    ALERTS, Account, AccountEvent::*, AccountSummary, Alert, Balance, Deposit, LARGE_WITHDRAWAL,
    LEDGER, MIGRATIONS, Open, Rejection, Summary, Transfer, WELCOME_BONUS, Withdraw,
    definition_with_late_consumers, model, record_alert,
};
use gesta_memory::{Faults, Limits, Story, Then};
use serde_json::json;

fn opened(owner: &str) -> bank_domain::AccountEvent {
    Opened { owner: owner.into(), holder: None }
}

// ANCHOR: bank-story
/// The bank, with its ledger database migrated.
fn bank() -> Story {
    Story::new(model()).with_database(LEDGER, MIGRATIONS)
}
// ANCHOR_END: bank-story

#[test]
fn the_model_is_valid() {
    let manifest = model().manifest();
    assert_eq!(manifest.class_name, "BankDomain");
    let mut views = vec!["AccountSummary", "OwnerBalance", "Payments"];
    if cfg!(feature = "totals") {
        views.insert(1, "BankTotals");
    }
    assert_eq!(manifest.views, views);
    assert_eq!(manifest.policies, vec!["LargeWithdrawals", "Transfers", "WelcomeBonus"]);
    let bindings: Vec<_> = manifest.bindings.iter().map(|b| (b.name.as_str(), b.kind)).collect();
    let mut expected = vec![
        ("ALERTS", gesta_core::BindingKind::Queue),
        ("ARCHIVE", gesta_core::BindingKind::R2),
        #[cfg(feature = "vault-overlap")]
        ("BANK_VAULT_OLDER", gesta_core::BindingKind::StoreSecret),
        ("BANK_VAULT_ROOT", gesta_core::BindingKind::StoreSecret),
        ("GESTA_TOKEN_KEY", gesta_core::BindingKind::StoreSecret),
        ("LEDGER", gesta_core::BindingKind::D1),
    ];
    // The postgres build projects to `PG`, so a deployment must bind a Hyperdrive config there.
    if cfg!(feature = "postgres") {
        expected.push(("PG", gesta_core::BindingKind::Hyperdrive));
    }
    assert_eq!(bindings, expected);
    // The vault's root is declared, so a deployment that leaves it unbound fails at plan time.
    let vault = manifest.vault.as_ref().expect("the bank seals personal data");
    assert_eq!(vault.root, "BANK_VAULT_ROOT");
    if cfg!(feature = "vault-overlap") {
        assert_eq!(vault.older, ["BANK_VAULT_OLDER"]);
    } else {
        assert!(vault.older.is_empty());
    }
    // SQL and handler projections alike; `PgAccounts` with the `postgres` feature.
    let pg = if cfg!(feature = "postgres") { vec!["PgAccounts"] } else { vec![] };
    assert_eq!(manifest.projections, [vec!["Accounts", "Feed"], pg.clone()].concat());

    assert_eq!(bank_domain::builder().build().unwrap().manifest(), manifest);
    // The bank with its late consumers is the same bank, plus them.
    let late = definition_with_late_consumers().unwrap().manifest();
    views.extend(["AccountTotals", "OwnerActivity"]);
    views.sort_unstable();
    assert_eq!(late.views, views);
    assert_eq!(late.projections, [vec!["Accounts", "Audit", "Feed", "Movements"], pg].concat());
    let late_bindings: Vec<_> = late.bindings.iter().map(|b| (b.name.as_str(), b.kind)).collect();
    assert_eq!((late.policies, late_bindings), (manifest.policies, bindings));
}

// ANCHOR: alert-story
#[test]
fn a_large_withdrawal_raises_an_alert() {
    bank()
        .given::<Account>("a-1", [opened("ann"), Deposited { amount: 5_000, note: None }])
        .when::<Account, Withdraw>("a-1", Withdraw { amount: LARGE_WITHDRAWAL - 1 })
        .then_reply(Balance { balance: 5_000 - LARGE_WITHDRAWAL + 1 })
        .then_events::<Account>("a-1", [Withdrew { amount: LARGE_WITHDRAWAL - 1 }])
        .when::<Account, Withdraw>("a-1", Withdraw { amount: LARGE_WITHDRAWAL })
        .then_reply(Balance { balance: 4_001 - LARGE_WITHDRAWAL })
        .then_events::<Account>("a-1", [Withdrew { amount: LARGE_WITHDRAWAL }])
        .then_enqueued(ALERTS, [Alert { account: "a-1".into(), amount: LARGE_WITHDRAWAL }]);
}
// ANCHOR_END: alert-story

// ANCHOR: unasserted-alert
#[test]
#[should_panic(expected = "queue ALERTS received")]
fn an_unasserted_alert_fails_the_story() {
    bank()
        .given::<Account>("a-1", [opened("ann"), Deposited { amount: 5_000, note: None }])
        .when::<Account, Withdraw>("a-1", Withdraw { amount: 2_000 })
        .then_reply(Balance { balance: 3_000 })
        .then_events::<Account>("a-1", [Withdrew { amount: 2_000 }]);
}
// ANCHOR_END: unasserted-alert

#[test]
fn alerts_are_enqueued_once_per_withdrawal_under_faults() {
    // Lost acknowledgements make the outbox send again: the queue sees duplicates, all with the
    // same id, so a consumer that dedupes by id records each alert once.
    let mut redelivered = 0;
    for seed in 1..=8 {
        let story = bank()
            .with_faults(Faults { seed, fail_delivery: 0.3, lose_ack: 0.4, ..Faults::default() })
            .with_limits(Limits { max_attempts: 100, ..Limits::default() })
            .given::<Account>("a-1", [opened("ann"), Deposited { amount: 10_000, note: None }]);
        let then = story
            .when::<Account, Withdraw>("a-1", Withdraw { amount: 3_000 })
            .then_reply(Balance { balance: 7_000 })
            .then_events::<Account>("a-1", [Withdrew { amount: 3_000 }])
            .then_enqueued(ALERTS, [Alert { account: "a-1".into(), amount: 3_000 }]);
        let received = then.memory().queue("ALERTS");
        let ids: std::collections::BTreeSet<_> = received.iter().map(|m| m.id.clone()).collect();
        assert_eq!(ids.len(), 1, "seed {seed}: {received:?}");
        redelivered += received.len() - 1;
    }
    assert!(redelivered > 0, "the faults never made the outbox send an alert twice");
}

// ANCHOR: welcome-bonus-story
#[test]
fn opening_an_account_pays_the_welcome_bonus() {
    bank()
        .when::<Account, Open>("a-1", Open { owner: "ann".into(), holder: None })
        .then_reply(())
        .then_events::<Account>(
            "a-1",
            [opened("ann"), Deposited { amount: WELCOME_BONUS, note: None }],
        )
        .then_view::<AccountSummary>(
            "a-1",
            Summary { owner: Some("ann".into()), balance: WELCOME_BONUS, transactions: 1 },
        );
}
// ANCHOR_END: welcome-bonus-story

// ANCHOR: history-no-bonus
#[test]
fn history_does_not_retrigger_the_bonus() {
    // `given` events reach views but never policies: no second bonus, nothing to assert.
    bank()
        .given::<Account>("a-1", [opened("ann"), Deposited { amount: 100, note: None }])
        .when::<Account, Deposit>("a-1", Deposit { amount: 5, note: None })
        .then_reply(Balance { balance: 105 })
        .then_events::<Account>("a-1", [Deposited { amount: 5, note: None }])
        .then_view::<AccountSummary>(
            "a-1",
            Summary { owner: Some("ann".into()), balance: 105, transactions: 2 },
        );
}
// ANCHOR_END: history-no-bonus

// ANCHOR: rejected
#[test]
fn withdrawing_more_than_the_balance_is_rejected() {
    bank()
        .given::<Account>("a-1", [opened("ann"), Deposited { amount: 100, note: None }])
        .when::<Account, Withdraw>("a-1", Withdraw { amount: 500 })
        .then_rejected(Rejection::InsufficientFunds { balance: 100, requested: 500 })
        .then_events::<Account>("a-1", []);
}
// ANCHOR_END: rejected

// ANCHOR: transfer-story
#[test]
fn a_transfer_moves_money_to_the_other_account() {
    bank()
        .given::<Account>("ann.1", [opened("ann"), Deposited { amount: 100, note: None }])
        .given::<Account>("bob.1", [opened("bob")])
        .when::<Account, Transfer>("ann.1", Transfer { to: "bob.1".into(), amount: 30 })
        .then_reply(Balance { balance: 70 })
        .then_events::<Account>(
            "ann.1",
            [TransferredOut { to: "bob.1".into(), amount: 30, moved: false }],
        )
        .then_events::<Account>("bob.1", [TransferredIn { from: "ann.1".into(), amount: 30 }])
        .when::<Account, Transfer>("ann.1", Transfer { to: "bob.1".into(), amount: 71 })
        .then_rejected(Rejection::InsufficientFunds { balance: 70, requested: 71 })
        .then_events::<Account>("ann.1", []);
}
// ANCHOR_END: transfer-story

#[test]
fn commands_to_an_unopened_account_are_rejected() {
    bank()
        .when::<Account, Deposit>("nobody", Deposit { amount: 5, note: None })
        .then_rejected(Rejection::NotOpen);
}

// ANCHOR: chain-whens
#[test]
fn stories_chain_whens() {
    bank()
        .given::<Account>("a-1", [opened("ann")])
        .when::<Account, Deposit>("a-1", Deposit { amount: 50, note: None })
        .then_events::<Account>("a-1", [Deposited { amount: 50, note: None }])
        .when::<Account, Withdraw>("a-1", Withdraw { amount: 20 })
        .then_reply(Balance { balance: 30 })
        .then_events::<Account>("a-1", [Withdrew { amount: 20 }]);
}
// ANCHOR_END: chain-whens

// ANCHOR: resend
#[test]
fn resending_a_command_returns_the_original_receipt() {
    bank()
        .given::<Account>("a-1", [opened("ann")])
        .given_command_as::<Account, Deposit>("dep-1", "a-1", Deposit { amount: 50, note: None })
        .when_as::<Account, Deposit>("dep-1", "a-1", Deposit { amount: 50, note: None })
        .then_duplicate()
        .then_reply(Balance { balance: 50 })
        .then_events::<Account>("a-1", [])
        .then_state::<Account>(
            "a-1",
            bank_domain::AccountState {
                owner: Some("ann".into()),
                balance: 50,
                ..Default::default()
            },
        );
}
// ANCHOR_END: resend

#[test]
fn reusing_a_command_id_for_a_different_command_is_refused() {
    bank()
        .given::<Account>("a-1", [opened("ann")])
        .given_command_as::<Account, Deposit>("dep-1", "a-1", Deposit { amount: 50, note: None })
        .when_as::<Account, Deposit>("dep-1", "a-1", Deposit { amount: 60, note: None })
        .then_command_id_reused()
        .then_events::<Account>("a-1", []);
}

// ANCHOR: unasserted-event
#[test]
#[should_panic(expected = "unasserted")]
fn an_unasserted_event_fails_the_story() {
    let _ = bank()
        .given::<Account>("a-1", [opened("ann")])
        .when::<Account, Deposit>("a-1", Deposit { amount: 5, note: None });
}
// ANCHOR_END: unasserted-event

#[test]
#[should_panic(expected = "then_events Account/a-1")]
fn policy_events_are_consequences_of_when() {
    // The bonus deposit lands on the same stream after settling: leaving it out is a mismatch.
    let _ = bank()
        .when::<Account, Open>("a-1", Open { owner: "ann".into(), holder: None })
        .then_events::<Account>("a-1", [opened("ann")]);
}

#[test]
#[should_panic(expected = "Deposited")]
fn unasserted_policy_events_are_listed() {
    // Asserting only the reply leaves both events unasserted, the policy's deposit included.
    let _ = bank()
        .when::<Account, Open>("a-1", Open { owner: "ann".into(), holder: None })
        .then_reply(());
}

#[test]
#[should_panic(expected = "unasserted")]
fn an_unasserted_rejection_fails_the_story() {
    let _ = bank().when::<Account, Withdraw>("a-1", Withdraw { amount: 1 });
}

#[test]
#[should_panic(expected = "then_events Account/a-1")]
fn wrong_events_fail_the_story() {
    let _ = bank()
        .given::<Account>("a-1", [opened("ann")])
        .when::<Account, Deposit>("a-1", Deposit { amount: 5, note: None })
        .then_events::<Account>("a-1", [Deposited { amount: 6, note: None }]);
}

// ANCHOR: bonus-under-faults
#[test]
fn the_welcome_bonus_is_paid_exactly_once_despite_faults() {
    // Deliveries fail or lose their acknowledgement half the time; redeliveries must be deduped
    // (policy checkpoint, then the deterministic command id at the account).
    for seed in 0..20 {
        bank()
            .with_faults(Faults { fail_delivery: 0.3, lose_ack: 0.3, seed, ..Faults::default() })
            .with_limits(Limits { max_attempts: 100, ..Limits::default() })
            .when::<Account, Open>("a-1", Open { owner: "ann".into(), holder: None })
            .then_events::<Account>(
                "a-1",
                [opened("ann"), Deposited { amount: WELCOME_BONUS, note: None }],
            )
            .then_view::<AccountSummary>(
                "a-1",
                Summary { owner: Some("ann".into()), balance: WELCOME_BONUS, transactions: 1 },
            );
    }
}
// ANCHOR_END: bonus-under-faults

// ---------------------------------------------------------------------------------------------
// The Accounts projection and recorded alerts, in the ledger database.
// ---------------------------------------------------------------------------------------------

// ANCHOR: accounts-projection-story
const ACCOUNTS: &str = "SELECT id, owner, balance, transactions FROM accounts ORDER BY id";

#[test]
fn the_accounts_projection_lists_every_account() {
    bank()
        .when::<Account, Open>("a-1", Open { owner: "ann".into(), holder: None })
        .then_reply(())
        .then_events::<Account>(
            "a-1",
            [opened("ann"), Deposited { amount: WELCOME_BONUS, note: None }],
        )
        .when::<Account, Open>("b-2", Open { owner: "bob".into(), holder: None })
        .then_reply(())
        .then_events::<Account>(
            "b-2",
            [opened("bob"), Deposited { amount: WELCOME_BONUS, note: None }],
        )
        .when::<Account, Withdraw>("a-1", Withdraw { amount: 4 })
        .then_reply(Balance { balance: 6 })
        .then_events::<Account>("a-1", [Withdrew { amount: 4 }])
        .then_rows(
            LEDGER,
            ACCOUNTS,
            [
                json!({"id": "a-1", "owner": "ann", "balance": 6, "transactions": 2}),
                json!({"id": "b-2", "owner": "bob", "balance": 10, "transactions": 1}),
            ],
        );
}
// ANCHOR_END: accounts-projection-story

#[test]
fn history_reaches_projections() {
    bank()
        .given::<Account>("a-1", [opened("ann"), Deposited { amount: 100, note: None }])
        .when::<Account, Deposit>("a-1", Deposit { amount: 5, note: None })
        .then_reply(Balance { balance: 105 })
        .then_events::<Account>("a-1", [Deposited { amount: 5, note: None }])
        .then_rows(
            LEDGER,
            ACCOUNTS,
            [json!({"id": "a-1", "owner": "ann", "balance": 105, "transactions": 2})],
        );
}

fn deposit<C: gesta_core::Command>(then: Then<C>, amount: u64, balance: u64) -> Then<Deposit> {
    then.when::<Account, Deposit>("a-1", Deposit { amount, note: None })
        .then_reply(Balance { balance })
        .then_events::<Account>("a-1", [Deposited { amount, note: None }])
}

#[test]
fn projections_apply_each_event_exactly_once_despite_faults() {
    // The projection's updates are not idempotent (`balance = balance + ?`): a redelivered event
    // applied twice would show in the balance. Lost acknowledgements make the drain resend.
    for seed in 1..=8 {
        let opened = bank()
            .with_faults(Faults { seed, fail_delivery: 0.3, lose_ack: 0.4, ..Faults::default() })
            .with_limits(Limits { max_attempts: 100, ..Limits::default() })
            .when::<Account, Open>("a-1", Open { owner: "ann".into(), holder: None })
            .then_reply(())
            .then_events::<Account>(
                "a-1",
                [opened("ann"), Deposited { amount: WELCOME_BONUS, note: None }],
            );
        let mut story = deposit(opened, 1, WELCOME_BONUS + 1);
        for amount in 2..=5 {
            story = deposit(story, amount, WELCOME_BONUS + amount * (amount + 1) / 2);
        }
        story.then_rows(
            LEDGER,
            ACCOUNTS,
            [json!({"id": "a-1", "owner": "ann", "balance": 25, "transactions": 6})],
        );
    }
}

#[test]
fn the_consumer_records_each_alert_once() {
    let then = bank()
        .with_faults(Faults { seed: 3, fail_delivery: 0.2, lose_ack: 0.5, ..Faults::default() })
        .with_limits(Limits { max_attempts: 100, ..Limits::default() })
        .given::<Account>("a-1", [opened("ann"), Deposited { amount: 10_000, note: None }])
        .when::<Account, Withdraw>("a-1", Withdraw { amount: 2_500 })
        .then_reply(Balance { balance: 7_500 })
        .then_events::<Account>("a-1", [Withdrew { amount: 2_500 }])
        .then_enqueued(ALERTS, [Alert { account: "a-1".into(), amount: 2_500 }]);
    // What bank-worker's consumer does with every message the queue delivers, duplicates included.
    let memory = then.memory();
    let received = memory.queue("ALERTS");
    for message in received.iter().chain(&received) {
        let alert = serde_json::from_value(serde_json::to_value(message).unwrap()).unwrap();
        let statement = record_alert(&alert);
        memory.query(LEDGER.name(), &statement.sql, statement.params).unwrap();
    }
    then.then_rows(
        LEDGER,
        "SELECT account, amount FROM alerts",
        [json!({"account": "a-1", "amount": 2_500})],
    );
}

#[test]
fn migrations_lists_every_file_in_the_migrations_directory() {
    let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("migrations");
    let mut files: Vec<String> = std::fs::read_dir(dir)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .filter(|name| name.ends_with(".sql"))
        .collect();
    files.sort();
    let listed: Vec<&str> = MIGRATIONS.iter().map(|m| m.name).collect();
    assert_eq!(files, listed, "bank_domain::MIGRATIONS must list migrations/*.sql, in order");
}
