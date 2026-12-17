//! The tutorial's code that the bank example does not show: the account registered on its own,
//! the bank's history archived and refolded in memory, and a revised account event with an
//! upcaster. Every example runs, against the bank's real model where it can.

use bank_domain::{Account, AccountEvent::*, Deposit, LEDGER, MIGRATIONS, model};
use gesta_core::{Address, Model, StreamId};
use gesta_host::HostError;
use gesta_memory::{Limits, Story};
use serde_json::json;

#[test]
fn the_account_alone_makes_a_model() {
    // ANCHOR: model-account
    let model = Model::builder("Bank").aggregate::<Account>(Account::handles_all).build();
    // ANCHOR_END: model-account
    let manifest = model.expect("the account alone is a valid model").manifest();
    assert_eq!(manifest.class_name, "BankDomain");
    assert_eq!(manifest.aggregates.len(), 1);
    assert_eq!(manifest.aggregates[0].name, "Account");
    assert_eq!(
        manifest.aggregates[0].commands,
        [
            "Credit",
            "Debit",
            "Deposit",
            "Erase",
            "Open",
            "Pay",
            "ReceiveTransfer",
            "Refund",
            "Transfer",
            "Withdraw"
        ]
    );
}

#[test]
fn an_unasserted_event_is_reported_by_name() {
    // The message the "Stories" page shows for `an_unasserted_event_fails_the_story`.
    let failed = std::panic::catch_unwind(|| {
        let _ = Story::new(model())
            .with_database(LEDGER, MIGRATIONS)
            .given::<Account>("a-1", [Opened { owner: "ann".into(), holder: None }])
            .when::<Account, Deposit>("a-1", Deposit { amount: 5, note: None });
    });
    let payload = failed.expect_err("the story fails");
    let message = payload.downcast_ref::<String>().expect("a formatted panic message");
    assert_eq!(
        message,
        "story: unasserted outcomes:\n  - Account/a-1 committed [{\"amount\":5,\"type\":\"Deposited\"}] (assert them with then_events)"
    );
}

// ANCHOR: archive-in-memory
/// The bank with a long account: opened, then 30 deposits, under archive knobs small enough to
/// archive most of it.
fn long_history() -> Story {
    let deposits = (0..30).map(|_| Deposited { amount: 1, note: None });
    Story::new(model())
        .with_database(LEDGER, MIGRATIONS)
        .with_limits(Limits { archive_keep: 5, segment_rows: 10, ..Limits::default() })
        .given::<Account>(
            "a-1",
            [Opened { owner: "ann".into(), holder: None }].into_iter().chain(deposits),
        )
}
// ANCHOR_END: archive-in-memory

#[test]
fn old_history_moves_to_the_archive_and_reads_back_whole() {
    let story = long_history();
    // ANCHOR: archive-read-back
    let memory = story.memory();
    let sealed = memory.segments(&Address::aggregate("Account", "a-1")).unwrap();
    let ranges: Vec<(u64, u64)> = sealed.iter().map(|s| (s.first, s.last)).collect();
    assert_eq!(ranges, [(1, 10), (11, 20)]);

    let events = memory.events(&StreamId::new("Account", "a-1")).unwrap();
    let seqs: Vec<u64> = events.iter().map(|e| e.seq).collect();
    assert_eq!(seqs, (1..=31).collect::<Vec<_>>());
    // ANCHOR_END: archive-read-back
    let keys = memory.archive_keys();
    assert_eq!(
        keys.len(),
        6,
        "the account's two segments, and two for each view's inbox: {keys:?}"
    );
}

#[test]
fn a_revision_bump_refolds_archived_history_in_the_background() {
    let story = long_history();
    let account = Address::aggregate("Account", "a-1");
    // ANCHOR: refold-in-memory
    let story = story.upgrade(revised::model());
    let memory = story.memory();

    let refused = memory.read(&account).unwrap_err();
    assert_eq!(refused, HostError::Refolding { through: 0, of: 31 });
    assert_eq!(refused.defer(), Some(5_000));

    memory.settle().unwrap();
    let state = memory.read(&account).unwrap().state;
    assert_eq!(state, json!({ "owner": "ann", "currency": "EUR", "balance": 30 }));
    // ANCHOR_END: refold-in-memory
}

#[test]
fn an_upcaster_reads_old_events_in_the_new_shape() {
    use revised::{Account, AccountEvent, AccountState, Deposit};
    // ANCHOR: upcaster-story
    let then = Story::new(revised::model())
        .given_stored::<Account>("a-1", "Opened", 1, json!({ "type": "Opened", "owner": "ann" }))
        .when::<Account, Deposit>("a-1", Deposit { amount: 5 })
        .then_reply(bank_domain::Balance { balance: 5 })
        .then_events::<Account>("a-1", [AccountEvent::Deposited { amount: 5 }])
        .then_state::<Account>(
            "a-1",
            AccountState { owner: Some("ann".into()), currency: Some("EUR".into()), balance: 5 },
        );
    // ANCHOR_END: upcaster-story
    // ANCHOR: stored-as-is
    let stored = then.memory().events(&StreamId::new("Account", "a-1")).unwrap();
    assert_eq!((stored[0].kind.as_str(), stored[0].rev), ("Opened", 1));
    assert_eq!(stored[0].payload, json!({ "type": "Opened", "owner": "ann" }));
    // ANCHOR_END: stored-as-is
}

#[test]
fn a_failing_upcaster_is_an_error_not_a_panic() {
    let error = revised::opened_v1(json!("not an object")).unwrap_err();
    assert_eq!(error, "an Opened event is a JSON object");
}

/// The bank's account after a change: accounts gained a currency. Events stored before the
/// change have none; they were all in euros.
mod revised {
    use bank_domain::{ARCHIVE, Balance, Rejection};
    use gesta_core::{Command, DefinitionError, Event, Json, Model, aggregate};
    use serde::{Deserialize, Serialize};

    pub struct Account;

    // ANCHOR: revised-event
    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Event)]
    #[serde(tag = "type")]
    pub enum AccountEvent {
        /// Revision 1 had no currency.
        #[event(rev = 2, upcast = [opened_v1])]
        Opened {
            owner: String,
            currency: String,
        },
        Deposited {
            amount: u64,
        },
        Withdrew {
            amount: u64,
        },
    }
    // ANCHOR_END: revised-event

    // ANCHOR: upcaster
    /// An `Opened` event stored at revision 1, as revision 2: every account was in euros.
    pub fn opened_v1(mut payload: Json) -> Result<Json, String> {
        let fields = payload.as_object_mut().ok_or("an Opened event is a JSON object")?;
        fields.insert("currency".into(), "EUR".into());
        Ok(payload)
    }
    // ANCHOR_END: upcaster

    #[derive(Debug, Clone, Serialize, Deserialize, Command)]
    #[command(reply = Balance, rejection = Rejection)]
    pub struct Deposit {
        pub amount: u64,
    }

    // ANCHOR: revised-state
    #[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
    pub struct AccountState {
        pub owner: Option<String>,
        pub currency: Option<String>,
        pub balance: u64,
    }

    #[aggregate(state = AccountState, event = AccountEvent, state_rev = 2)]
    impl Account {
        fn evolve(state: &mut AccountState, event: &AccountEvent) {
            match event {
                AccountEvent::Opened { owner, currency } => {
                    state.owner = Some(owner.clone());
                    state.currency = Some(currency.clone());
                }
                AccountEvent::Deposited { amount } => {
                    state.balance = state.balance.saturating_add(*amount)
                }
                AccountEvent::Withdrew { amount } => {
                    state.balance = state.balance.saturating_sub(*amount)
                }
            }
        }
        // ANCHOR_END: revised-state

        #[handles(reply = balance)]
        fn deposit(
            state: &AccountState,
            command: &Deposit,
        ) -> Result<Vec<AccountEvent>, Rejection> {
            if state.owner.is_none() {
                return Err(Rejection::NotOpen);
            }
            Ok(vec![AccountEvent::Deposited { amount: command.amount }])
        }

        fn balance(state: &AccountState, _: &[AccountEvent]) -> Balance {
            Balance { balance: state.balance }
        }
    }

    pub fn definition() -> Result<Model, Vec<DefinitionError>> {
        Model::builder("Bank").archive(ARCHIVE).aggregate::<Account>(Account::handles_all).build()
    }

    pub fn model() -> Model {
        definition().expect("the revised account is a valid model")
    }
}
