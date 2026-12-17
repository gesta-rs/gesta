//! Personal data in the bank: an account's holder sealed under its owner, a payment's memo under
//! the payer's account, and erasing an account.

use bank_domain::{
    Account, AccountEvent::*, AccountState, Deposit, Erase, LEDGER, MIGRATIONS, Open, Pay, Paying,
    Rejection, WELCOME_BONUS, model,
};
use gesta_core::{Address, Sealed, SendMeta, derive_id};
use gesta_host::CommandRequest;
use gesta_memory::Story;

fn bank() -> Story {
    Story::new(model()).with_database(LEDGER, MIGRATIONS)
}

// ANCHOR: sealed-helpers
fn holder(owner: &str, name: &str) -> Option<Sealed<String>> {
    Some(Sealed::to(format!("owner:{owner}"), name.to_string()))
}

fn open(owner: &str, name: &str) -> Open {
    Open { owner: owner.into(), holder: holder(owner, name) }
}

fn memo(text: &str) -> Option<Sealed<String>> {
    Some(Sealed::own(text.to_string()))
}
// ANCHOR_END: sealed-helpers

// ANCHOR: holder-story
#[test]
fn an_accounts_holder_is_sealed_under_its_owner() {
    let then = bank()
        .when::<Account, Open>("ann.1", open("ann", "Ann Smith"))
        .then_reply(())
        .then_events::<Account>(
        "ann.1",
        [
            Opened { owner: "ann".into(), holder: holder("ann", "Ann Smith") },
            Deposited { amount: WELCOME_BONUS, note: None },
        ],
    );
    // The ledger keeps the box under the owner's subject, never the name.
    let rows = then.memory().query("LEDGER", "SELECT holder FROM accounts", []).unwrap();
    let text = rows[0]["holder"].as_str().unwrap();
    assert!(text.contains(r#""to":"s:owner:ann""#), "{text}");
    assert!(text.contains(r#""box":"v1."#), "{text}");
    assert!(!text.contains("Ann"), "{text}");
}
// ANCHOR_END: holder-story

#[test]
fn a_holder_sealed_under_anyone_but_the_owner_is_refused() {
    bank()
        .when::<Account, Open>("ann.1", Open { owner: "ann".into(), holder: holder("bob", "Ann") })
        .then_rejected(Rejection::HolderNotTheOwners);
}

// ANCHOR: forget-story
#[test]
fn forgetting_an_owner_shreds_the_holder_of_every_account_they_own() {
    let forgotten = Some(Sealed::forgotten("owner:ann"));
    bank()
        .given_command::<Account, Open>("ann.1", open("ann", "Ann Smith"))
        .given_command::<Account, Open>("ann.2", open("ann", "Ann Smith"))
        .given_command::<Account, Open>("bob.1", open("bob", "Bob Jones"))
        .forget("owner:ann")
        .when::<Account, Deposit>("ann.1", Deposit { amount: 5, note: None })
        .then_reply(bank_domain::Balance { balance: WELCOME_BONUS + 5 })
        .then_events::<Account>("ann.1", [Deposited { amount: 5, note: None }])
        .then_state::<Account>(
            "ann.1",
            AccountState {
                owner: Some("ann".into()),
                holder: forgotten.clone(),
                balance: WELCOME_BONUS + 5,
                erased: false,
            },
        )
        .then_state::<Account>(
            "ann.2",
            AccountState {
                owner: Some("ann".into()),
                holder: forgotten,
                balance: WELCOME_BONUS,
                erased: false,
            },
        )
        .then_state::<Account>(
            "bob.1",
            AccountState {
                owner: Some("bob".into()),
                holder: holder("bob", "Bob Jones"),
                balance: WELCOME_BONUS,
                erased: false,
            },
        )
        .then_forgotten("owner:ann");
}
// ANCHOR_END: forget-story

// ANCHOR: memo-story
#[test]
fn a_memo_is_sealed_under_the_payer_and_reaches_the_payee() {
    let payment = derive_id(&["pay-1", "payment"]);
    bank()
        .given_command::<Account, Open>("ann.1", open("ann", "Ann"))
        .given_command::<Account, Open>("bob.1", open("bob", "Bob"))
        .when_as::<Account, Pay>(
            "pay-1",
            "ann.1",
            Pay { to: "bob.1".into(), amount: 5, memo: memo("rent") },
        )
        .then_reply(Paying { payment: payment.clone() })
        .then_events::<Account>(
            "ann.1",
            [
                PaymentRequested {
                    payment: payment.clone(),
                    to: "bob.1".into(),
                    amount: 5,
                    memo: memo("rent"),
                },
                Debited { payment: payment.clone(), amount: 5 },
            ],
        )
        // The payee holds the payer's box: stories show an aggregate's own subject as `own`.
        .then_events::<Account>(
            "bob.1",
            [Credited { payment, from: "ann.1".into(), amount: 5, memo: memo("rent") }],
        );
}
// ANCHOR_END: memo-story

#[test]
fn erasing_an_account_forgets_its_memos_in_the_commit_that_records_it() {
    let payment = derive_id(&["pay-1", "payment"]);
    let then = bank()
        .given_command::<Account, Open>("ann.1", open("ann", "Ann"))
        .given_command::<Account, Open>("bob.1", open("bob", "Bob"))
        .given_command_as::<Account, Pay>(
            "pay-1",
            "ann.1",
            Pay { to: "bob.1".into(), amount: 5, memo: memo("rent") },
        )
        .when::<Account, Erase>("ann.1", Erase {})
        .then_reply(())
        .then_events::<Account>("ann.1", [Erased]);
    // The payer's own subject is gone: the memo reads forgotten in both accounts.
    let then = then.then_events::<Account>("bob.1", []);
    let state = then.memory().read(&Address::aggregate("Account", "ann.1")).unwrap();
    assert_eq!(state.state["erased"], true);
    let credited = then.memory().events(&gesta_core::StreamId::new("Account", "bob.1")).unwrap();
    let boxed = credited.iter().find_map(|e| e.payload.get("memo").cloned()).unwrap();
    let answers = then.memory().reveal(&[boxed]).unwrap();
    assert_eq!(answers, [Ok(gesta_host::Revealed::Forgotten)], "payment {payment}");
    // An erased account refuses what needs it open.
    let refused = then
        .memory()
        .send(
            &Address::aggregate("Account", "ann.1"),
            &CommandRequest {
                command: "Deposit".into(),
                payload: serde_json::json!({ "amount": 1 }),
                meta: SendMeta { command_id: "after".into(), ..SendMeta::default() },
            },
        )
        .unwrap();
    assert!(format!("{refused:?}").contains("Erased"), "{refused:?}");
}
