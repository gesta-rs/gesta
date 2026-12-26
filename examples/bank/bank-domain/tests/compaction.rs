//! Compacting an account ([`bank_domain::BringForward`]): what stays right for the views, the
//! ledger and the feed, what a consumer added later sees, and how a rewrite or a delete reaches
//! the copies of events the account no longer holds. The note stories run in the base build and
//! with `--features sealed-notes`.

use bank_domain::{
    Account, AccountEvent, AccountEvent::*, AccountState, AccountSummary, AccountTotals,
    BringForward, Deposit, Feed, LEDGER, MIGRATIONS, Open, OwnerBalance, OwnerTotal, Summary,
    Totals, WELCOME_BONUS, compacted, definition, definition_with_late_consumers,
};
use gesta_core::{Address, DefinitionError, Handler, Model, StreamId};
use gesta_memory::{Memory, Story};
use serde_json::{Value, json};

fn opened(owner: &str) -> AccountEvent {
    Opened { owner: owner.into(), holder: None }
}

fn deposited(amount: u64) -> AccountEvent {
    Deposited { amount, note: None }
}

fn brought_forward(owner: &str, balance: u64) -> AccountEvent {
    BroughtForward { owner: Some(owner.into()), holder: None, balance, erased: false }
}

fn built(model: Result<Model, Vec<DefinitionError>>) -> Model {
    model.unwrap_or_else(|errors| panic!("{errors:?}"))
}

fn bank(model: Result<Model, Vec<DefinitionError>>) -> Story {
    Story::new(built(model)).with_database(LEDGER, MIGRATIONS)
}

fn ledger(memory: &Memory, sql: &str) -> Vec<Value> {
    memory.query(LEDGER.name(), sql, []).unwrap_or_else(|e| panic!("{sql}: {e}"))
}

/// The seqs of `events`.
fn seqs(events: impl IntoIterator<Item = u64>) -> Vec<u64> {
    events.into_iter().collect()
}

// ANCHOR: compact-story
#[test]
fn a_compacted_account_keeps_its_state_and_everything_built_from_its_history() {
    let then = bank(definition())
        .given::<Account>(
            "ann.1",
            [opened("ann"), deposited(100), Withdrew { amount: 30 }, deposited(5)],
        )
        .compact::<BringForward>("ann.1")
        .when::<Account, Deposit>("ann.1", Deposit { amount: 1, note: None })
        .then_events::<Account>("ann.1", [deposited(1)])
        // One event stands for the four that made the balance, whose places stay.
        .then_history::<Account>(
            "ann.1",
            [None, None, None, None, Some(brought_forward("ann", 75)), Some(deposited(1))],
        )
        .then_state::<Account>(
            "ann.1",
            AccountState { owner: Some("ann".into()), balance: 76, ..Default::default() },
        )
        // What was built from the events is kept, and never hears the event that replaced them.
        .then_view::<AccountSummary>(
            "ann.1",
            Summary { owner: Some("ann".into()), balance: 76, transactions: 4 },
        )
        .then_view::<OwnerBalance>("ann", OwnerTotal { balance: 76 })
        .then_rows(
            LEDGER,
            "SELECT id, balance, transactions FROM accounts",
            [json!({ "id": "ann.1", "balance": 76, "transactions": 4 })],
        );
    let memory = then.memory();
    let stream = StreamId::new("Account", "ann.1");
    assert_eq!(seqs(memory.kept(&stream).iter().map(|event| event.seq)), [1, 2, 3, 4]);
    assert_eq!(seqs(memory.sink(Feed::NAME).iter().map(|entry| entry.seq)), [1, 2, 3, 4, 6]);
}
// ANCHOR_END: compact-story

// ANCHOR: late-consumer-story
#[test]
fn a_consumer_added_after_a_compaction_starts_from_what_was_brought_forward() {
    bank(definition())
        .given::<Account>("ann.1", [opened("ann"), deposited(100), Withdrew { amount: 30 }])
        .compact::<BringForward>("ann.1")
        .upgrade(built(definition_with_late_consumers()))
        .when::<Account, Deposit>("ann.1", Deposit { amount: 1, note: None })
        .then_events::<Account>("ann.1", [deposited(1)])
        .then_view::<AccountTotals>(
            "ann.1",
            Totals { brought_forward: 70, deposited: 1, ..Totals::default() },
        )
        .then_rows(
            LEDGER,
            "SELECT seq, kind, amount FROM movements ORDER BY seq",
            [
                json!({ "seq": 4, "kind": "BroughtForward", "amount": 70 }),
                json!({ "seq": 5, "kind": "Deposited", "amount": 1 }),
            ],
        );
}
// ANCHOR_END: late-consumer-story

#[test]
fn an_account_never_opened_or_deleted_rolls_up_to_nothing() {
    let story = bank(definition())
        .given::<Account>("ann.1", [opened("ann"), deposited(5)])
        .delete::<Account>("ann.1")
        .compact::<BringForward>("ann.1")
        .compact::<BringForward>("bob.1");
    for id in ["ann.1", "bob.1"] {
        let state = story.memory().read(&Address::aggregate("Account", id)).unwrap();
        assert_eq!(state.state, json!(AccountState::default()), "{id}");
    }
}

#[test]
fn an_erased_account_stays_erased_and_its_holder_sealed() {
    use bank_domain::{Erase, Rejection};
    use gesta_core::Sealed;

    let holder = Some(Sealed::to("owner:ann", "Ann Example".to_string()));
    let then = bank(definition())
        .given_command::<Account, Open>("ann.1", Open { owner: "ann".into(), holder })
        .given_command::<Account, Erase>("ann.1", Erase {})
        .compact::<BringForward>("ann.1")
        .when::<Account, Deposit>("ann.1", Deposit { amount: 1, note: None })
        .then_rejected(Rejection::Erased);
    let memory = then.memory();
    let state = memory.read(&Address::aggregate("Account", "ann.1")).unwrap().state;
    let opened = memory.reveal(&[state["holder"].clone()]).unwrap();
    assert!(format!("{opened:?}").contains("Ann Example"), "{opened:?}");
    assert_eq!(memory.find("Ann Example").unwrap(), Vec::<String>::new());
}

// ANCHOR: delete-compacted-story
#[test]
fn deleting_a_compacted_account_reaches_the_copies_of_events_it_no_longer_holds() {
    let then = bank(definition_with_late_consumers())
        .given::<Account>("ann.1", [opened("ann"), deposited(100), Withdrew { amount: 30 }])
        .given::<Account>("bob.1", [opened("bob"), deposited(7)])
        .compact::<BringForward>("ann.1")
        .given::<Account>("ann.1", [deposited(5)])
        .delete::<Account>("ann.1")
        .when::<Account, Open>("ann.1", Open { owner: "ann".into(), holder: None })
        .then_events::<Account>("ann.1", [opened("ann"), deposited(WELCOME_BONUS)])
        .then_view::<AccountSummary>(
            "ann.1",
            Summary { owner: Some("ann".into()), balance: WELCOME_BONUS, transactions: 1 },
        )
        .then_rows(
            LEDGER,
            "SELECT id, balance, transactions FROM accounts ORDER BY id",
            [
                json!({ "id": "ann.1", "balance": WELCOME_BONUS, "transactions": 1 }),
                json!({ "id": "bob.1", "balance": 7, "transactions": 1 }),
            ],
        );
    let memory = then.memory();
    assert_eq!(memory.kept(&StreamId::new("Account", "ann.1")), [], "the keeper dropped its pages");
    // Five events went; the account opened again at the sixth.
    let rows = ledger(memory, "SELECT account, seq FROM movements ORDER BY account, seq");
    assert_eq!(
        rows,
        [json!({ "account": "ann.1", "seq": 7 }), json!({ "account": "bob.1", "seq": 2 })]
    );
    let of_ann = |feed: &str| {
        let entries = memory.sink(feed).into_iter();
        seqs(entries.filter(|entry| entry.stream.id == "ann.1").map(|entry| entry.seq))
    };
    assert_eq!((of_ann("Feed"), of_ann("Audit")), (vec![6, 7], vec![6, 7]));
}
// ANCHOR_END: delete-compacted-story

// ANCHOR: seal-compacted-story
/// `SealNotes` over an account compacted before anyone noticed its notes were plain: the events
/// are gone from the account, and no copy of a note is left plain.
#[cfg(feature = "sealed-notes")]
#[test]
fn seal_notes_reaches_the_plain_notes_of_a_compacted_account() {
    use bank_domain::SealNotes;

    let mut story =
        bank(definition_with_late_consumers()).given::<Account>("ann.1", [opened("ann")]);
    for seq in 2..=4 {
        let payload =
            json!({ "type": "Deposited", "amount": seq, "note": format!("plain note {seq}") });
        story = story.given_stored::<Account>("ann.1", "Deposited", 1, payload);
    }
    // What the base build's `Movements` wrote of them: each note as written.
    let written = gesta_sqlite_migrations::Migration {
        name: "9999_plain_notes.sql",
        sql: "UPDATE movements SET note = 'plain note ' || seq WHERE seq BETWEEN 2 AND 4;",
    };
    story.memory().migrate(LEDGER.name(), &[written]).unwrap();
    let story = story.compact::<BringForward>("ann.1");
    assert!(!story.memory().find("plain note").unwrap().is_empty(), "copies outlive the events");

    let then = story
        .rewrite::<SealNotes>("ann.1", &())
        .when::<Account, Deposit>("ann.1", Deposit { amount: 1, note: None })
        .then_events::<Account>("ann.1", [deposited(1)])
        .then_history::<Account>(
            "ann.1",
            [None, None, None, None, Some(brought_forward("ann", 9)), Some(deposited(1))],
        )
        .then_view::<AccountSummary>(
            "ann.1",
            Summary { owner: Some("ann".into()), balance: 10, transactions: 4 },
        );
    let memory = then.memory();
    assert_eq!(memory.find("plain note").unwrap(), Vec::<String>::new());
    let stored = format!(
        "{:?} {:?} {:?}",
        memory.kept(&StreamId::new("Account", "ann.1")),
        memory.sink("Feed"),
        memory.sink("Audit")
    );
    assert!(!stored.contains("plain note"), "{stored}");
    // The ledger blanks what it cannot recompute, and keeps the movements.
    let rows = ledger(memory, "SELECT amount, note FROM movements ORDER BY seq");
    let blank = |amount: u64| json!({ "amount": amount, "note": null });
    assert_eq!(rows, [blank(2), blank(3), blank(4), blank(1)]);
}
// ANCHOR_END: seal-compacted-story

#[test]
fn no_accounts_pages_are_under_anothers_prefix() {
    let of = |id: &str| compacted(&StreamId::new("Account", id));
    assert_eq!(of("ann.1"), "compacted/Account/ann.1/");
    for (one, other) in [("ann", "ann/1"), ("a/b", "a%2Fb"), ("a%2Fb", "a%252Fb"), ("a", "a%")] {
        let (one, other) = (of(one), of(other));
        assert!(!one.starts_with(&other) && !other.starts_with(&one), "{one} and {other}");
    }
}

// ---------------------------------------------------------------------------------------------
// Every schedule.
// ---------------------------------------------------------------------------------------------

mod searches {
    use gesta_core::{SendMeta, View, directory::Shape};
    use gesta_host::{CommandRequest, CommandResponse, Limits};
    use gesta_memory::{Bounds, Explorer};

    use super::*;

    fn account(id: &str) -> Address {
        Address::aggregate("Account", id)
    }

    fn deposit(n: u64) -> CommandRequest {
        let meta = SendMeta { command_id: format!("deposit-{n}"), ..SendMeta::default() };
        CommandRequest { command: "Deposit".into(), payload: json!({ "amount": n }), meta }
    }

    /// What every consumer holds of `ann.1`, old and late alike: each counts every deposit once,
    /// itself or as part of a roll-up.
    fn agree(memory: &Memory, total: u64) -> Result<(), String> {
        let read = |address: &Address| {
            memory.read(address).map(|snapshot| snapshot.state).map_err(|e| e.to_string())
        };
        let view = |name: &str, key: &str| read(&Address::view(name, key));
        let balance = |state: Value| state["balance"].as_u64().unwrap_or(0);
        let row = |sql: &str| ledger(memory, sql).first().map(|row| row["n"].clone());
        let totals: Totals = serde_json::from_value(view(AccountTotals::NAME, "ann.1")?)
            .map_err(|e| e.to_string())?;
        let held = [
            ("the account", balance(read(&account("ann.1"))?)),
            ("AccountSummary", balance(view(AccountSummary::NAME, "ann.1")?)),
            ("OwnerBalance", balance(view(OwnerBalance::NAME, "ann")?)),
            ("AccountTotals", totals.brought_forward + totals.deposited),
            (
                "Accounts",
                row("SELECT balance AS n FROM accounts").and_then(|n| n.as_u64()).unwrap_or(0),
            ),
            (
                "Movements",
                row("SELECT sum(amount) AS n FROM movements").and_then(|n| n.as_u64()).unwrap_or(0),
            ),
        ];
        match held.iter().find(|(_, held)| *held != total) {
            Some((who, held)) => Err(format!("{who} holds {held}, not {total}")),
            None => Ok(()),
        }
    }

    // ANCHOR: compaction-search
    /// Deposits race a compaction and the arrival of the late consumers. Under every schedule
    /// each consumer counts every deposit once. `gesta-memory`'s searches fault and crash the same
    /// steps; `EXPLORE_FAULTS=1` or `EXPLORE_CRASHES=1` adds either here, and takes minutes.
    #[test]
    fn deposits_racing_a_compaction_and_a_late_consumer_count_once_under_every_schedule() {
        let explored = Explorer::new(built(definition()))
            .limits(Limits {
                directory: Shape { depth: 0, leaf: 256 },
                compact_rows: 2,
                ..Limits::default()
            })
            .bounds(Bounds { deviations: 1, faults: 0, crashes: 0, depth: 600 }.with_env())
            // The version, and what the late consumers hear one by one, are the schedule's.
            .fingerprint(|memory| Ok(json!(memory.read(&account("ann.1")).unwrap().state)))
            .check(|memory| agree(memory, WELCOME_BONUS + 100 + 20 + 3))
            .explore(|world| {
                let memory = world.memory();
                memory.migrate(LEDGER.name(), MIGRATIONS).unwrap();
                let open = CommandRequest {
                    command: "Open".into(),
                    payload: json!({ "owner": "ann" }),
                    meta: SendMeta { command_id: "open".into(), ..SendMeta::default() },
                };
                for request in [open, deposit(100)] {
                    let sent = memory.send(&account("ann.1"), &request).unwrap();
                    assert!(matches!(sent, CommandResponse::Accepted { .. }), "{sent:?}");
                }
                memory.settle().unwrap();
                world.send(&account("ann.1"), &deposit(20)).unwrap();
                world.compact(&account("ann.1")).unwrap();
                memory.upgrade(built(definition_with_late_consumers()));
                world.send(&account("ann.1"), &deposit(3)).unwrap();
            })
            .unwrap();
        println!("a deposit racing a compaction: {explored}");
        assert!(explored.schedules > 30, "{explored}");
    }
    // ANCHOR_END: compaction-search
}
