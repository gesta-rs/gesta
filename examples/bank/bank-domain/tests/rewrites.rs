//! Rewriting the bank's history: a deposit's note, stored plain by the base build and sealed by
//! the `sealed-notes` build's `SealNotes`, and an account's delete. The base build's stories run
//! by default; the others with `--features sealed-notes`.

use bank_domain::{
    Account, AccountEvent::*, AccountState, AccountSummary, Deposit, LEDGER, MIGRATIONS, Open,
    Summary, WELCOME_BONUS, definition_with_late_consumers,
};
use gesta_core::{Address, DELETE_REWRITE, Model, SendMeta};
use gesta_host::{CommandRequest, CommandResponse, RewriteRequest};
use gesta_memory::{Faults, Memory, Story};
use serde_json::{Value, json};

fn opened(owner: &str) -> bank_domain::AccountEvent {
    Opened { owner: owner.into(), holder: None }
}

/// The bank with its late consumers, among them the ledger's `Movements`, which copies notes.
fn late_bank() -> Model {
    match definition_with_late_consumers() {
        Ok(model) => model,
        Err(errors) => panic!("{errors:?}"),
    }
}

fn bank() -> Story {
    Story::new(late_bank()).with_database(LEDGER, MIGRATIONS)
}

/// Where `needle` is stored, anywhere: every object, the archive, the ledger and the queues.
fn found(memory: &Memory, needle: &str) -> Vec<String> {
    memory.find(needle).unwrap_or_else(|e| panic!("find {needle}: {e}"))
}

fn ledger(memory: &Memory, sql: &str) -> Vec<Value> {
    memory.query(LEDGER.name(), sql, []).unwrap_or_else(|e| panic!("{sql}: {e}"))
}

// ANCHOR: delete-story
#[test]
fn a_deleted_account_keeps_no_history_and_no_ledger_rows_and_can_be_opened_again() {
    let then = bank()
        .given::<Account>(
            "ann.1",
            [opened("ann"), Deposited { amount: 100, note: None }, Withdrew { amount: 30 }],
        )
        .given::<Account>("bob.1", [opened("bob"), Deposited { amount: 7, note: None }])
        .delete::<Account>("ann.1")
        .when::<Account, Open>("ann.1", Open { owner: "ann".into(), holder: None })
        .then_events::<Account>(
            "ann.1",
            [opened("ann"), Deposited { amount: WELCOME_BONUS, note: None }],
        )
        // The deleted events keep their places, and the version goes on from them.
        .then_history::<Account>(
            "ann.1",
            [
                None,
                None,
                None,
                Some(opened("ann")),
                Some(Deposited { amount: WELCOME_BONUS, note: None }),
            ],
        )
        .then_state::<Account>(
            "ann.1",
            AccountState {
                owner: Some("ann".into()),
                balance: WELCOME_BONUS,
                ..Default::default()
            },
        )
        .then_view::<AccountSummary>(
            "ann.1",
            Summary { owner: Some("ann".into()), balance: WELCOME_BONUS, transactions: 1 },
        )
        // The ledger's handlers removed the deleted rows; the new account's are projected anew.
        .then_rows(
            LEDGER,
            "SELECT id, balance, transactions FROM accounts ORDER BY id",
            [
                json!({ "id": "ann.1", "balance": WELCOME_BONUS, "transactions": 1 }),
                json!({ "id": "bob.1", "balance": 7, "transactions": 1 }),
            ],
        );
    then.then_rows(
        LEDGER,
        "SELECT account, seq, kind FROM movements ORDER BY account, seq",
        [
            json!({ "account": "ann.1", "seq": 5, "kind": "Deposited" }),
            json!({ "account": "bob.1", "seq": 2, "kind": "Deposited" }),
        ],
    );
}
// ANCHOR_END: delete-story

/// A rewrite the bank does not ship: it drops deposits above `max`. The ledger's handlers must
/// keep any rewrite's rows right, not only `SealNotes`' and a delete's.
struct DropLargeDeposits;

impl gesta_core::Rewrite for DropLargeDeposits {
    const NAME: &'static str = "DropLargeDeposits";
    type Of = Account;
    type Input = u64;

    fn rewrite(
        event: &gesta_core::Stored<'_, Account>,
        max: &u64,
    ) -> gesta_core::Rewritten<bank_domain::AccountEvent> {
        match event.event() {
            Ok(Deposited { amount, .. }) if amount > max => gesta_core::Rewritten::Drop,
            _ => gesta_core::Rewritten::Keep,
        }
    }
}

#[test]
fn a_rewrite_that_drops_deposits_takes_them_out_of_the_ledgers_balance_and_movements() {
    let model = bank_domain::late_consumers(bank_domain::builder())
        .rewrite::<DropLargeDeposits>()
        .build()
        .unwrap_or_else(|errors| panic!("{errors:?}"));
    Story::new(model)
        .with_database(LEDGER, MIGRATIONS)
        .given::<Account>(
            "ann.1",
            [
                opened("ann"),
                Deposited { amount: 100, note: None },
                Deposited { amount: 5, note: None },
                Deposited { amount: 70, note: None },
                Withdrew { amount: 3 },
            ],
        )
        .rewrite::<DropLargeDeposits>("ann.1", &50)
        .when::<Account, Deposit>("ann.1", Deposit { amount: 1, note: None })
        .then_events::<Account>("ann.1", [Deposited { amount: 1, note: None }])
        .then_state::<Account>(
            "ann.1",
            AccountState { owner: Some("ann".into()), balance: 3, ..Default::default() },
        )
        .then_rows(
            LEDGER,
            "SELECT balance, transactions FROM accounts WHERE id = 'ann.1'",
            [json!({ "balance": 3, "transactions": 3 })],
        )
        .then_rows(
            LEDGER,
            "SELECT seq, kind, amount FROM movements ORDER BY seq",
            [
                json!({ "seq": 3, "kind": "Deposited", "amount": 5 }),
                json!({ "seq": 5, "kind": "Withdrew", "amount": 3 }),
                json!({ "seq": 6, "kind": "Deposited", "amount": 1 }),
            ],
        );
}

/// The base build: a note is stored as written, and the ledger copies it. A mistake, which the
/// `sealed-notes` build repairs.
#[cfg(not(feature = "sealed-notes"))]
mod plain {
    use super::*;

    // ANCHOR: plain-note-story
    #[test]
    fn a_note_is_stored_as_written_and_the_ledger_copies_it() {
        let note = || Some("rent for May".to_string());
        let then = bank()
            .given::<Account>("ann.1", [opened("ann")])
            .when::<Account, Deposit>("ann.1", Deposit { amount: 5, note: note() })
            .then_events::<Account>("ann.1", [Deposited { amount: 5, note: note() }])
            .then_rows(
                LEDGER,
                "SELECT seq, amount, note FROM movements WHERE account = 'ann.1'",
                [json!({ "seq": 2, "amount": 5, "note": "rent for May" })],
            );
        assert!(!found(then.memory(), "rent for May").is_empty());
    }
    // ANCHOR_END: plain-note-story

    #[test]
    fn a_delete_leaves_no_copy_of_a_note_anywhere() {
        let then = bank()
            .given::<Account>("ann.1", [opened("ann")])
            .given_command::<Account, Deposit>(
                "ann.1",
                Deposit { amount: 5, note: Some("rent for May".into()) },
            )
            .delete::<Account>("ann.1")
            .when::<Account, Open>("ann.1", Open { owner: "ann".into(), holder: None })
            .then_events::<Account>(
                "ann.1",
                [opened("ann"), Deposited { amount: WELCOME_BONUS, note: None }],
            );
        assert_eq!(found(then.memory(), "rent for May"), Vec::<String>::new());
        assert_eq!(ledger(then.memory(), "SELECT note FROM movements"), [json!({ "note": null })]);
    }
}

/// The `sealed-notes` build: a note is sealed under the account at ingress, and `SealNotes` seals
/// the notes the base build stored plain, in history, archived segments, every copy and the
/// ledger.
#[cfg(feature = "sealed-notes")]
mod sealed {
    use bank_domain::SealNotes;
    use gesta_core::Sealed;
    use gesta_host::Revealed;
    use gesta_memory::Limits;
    use gesta_sqlite_migrations::Migration;

    use super::*;

    fn sealed(text: &str) -> Option<Sealed<String>> {
        Some(Sealed::own(text.to_string()))
    }

    /// The ledger's notes, each opened by the account that sealed it.
    fn ledger_notes(memory: &Memory) -> Vec<Value> {
        let rows = ledger(memory, "SELECT note FROM movements ORDER BY account, seq");
        rows.iter()
            .map(|row| match row["note"].as_str().map(serde_json::from_str::<Value>) {
                None => Value::Null,
                Some(Ok(boxed)) => match memory.reveal(&[boxed]).as_deref() {
                    Ok([Ok(Revealed::Value(value))]) => value.clone(),
                    other => panic!("revealing {row}: {other:?}"),
                },
                Some(Err(e)) => panic!("{row} holds no box: {e}"),
            })
            .collect()
    }

    #[test]
    fn a_note_is_sealed_under_the_account_and_the_ledger_copies_its_box() {
        let then = bank()
            .given::<Account>("ann.1", [opened("ann")])
            .when::<Account, Deposit>("ann.1", Deposit { amount: 5, note: sealed("rent for May") })
            .then_events::<Account>(
                "ann.1",
                [Deposited { amount: 5, note: sealed("rent for May") }],
            );
        assert_eq!(found(then.memory(), "rent for May"), Vec::<String>::new());
        assert_eq!(ledger_notes(then.memory()), [json!("rent for May")]);
    }

    /// What the base build's `Movements` wrote of the deposits below: each note as written.
    const PLAIN_LEDGER: &[Migration] = &[Migration {
        name: "9999_plain_notes.sql",
        sql: "UPDATE movements SET note = 'plain note ' || seq
              WHERE account = 'ann.1' AND kind = 'Deposited' AND seq BETWEEN 2 AND 7;",
    }];

    // ANCHOR: seal-notes-story
    #[test]
    fn seal_notes_seals_what_the_base_build_stored_plain_archived_history_and_ledger_included() {
        // Six deposits the base build stored at revision 1 with plain notes, and one without.
        let mut story = bank()
            .with_limits(Limits { archive_keep: 2, segment_rows: 3, ..Limits::default() })
            .given::<Account>("ann.1", [opened("ann")]);
        for seq in 2..=7 {
            let payload =
                json!({ "type": "Deposited", "amount": seq, "note": format!("plain note {seq}") });
            story = story.given_stored::<Account>("ann.1", "Deposited", 1, payload);
        }
        story = story.given_stored::<Account>(
            "ann.1",
            "Deposited",
            1,
            json!({ "type": "Deposited", "amount": 8 }),
        );
        story.memory().migrate(LEDGER.name(), PLAIN_LEDGER).unwrap();
        assert!(!found(story.memory(), "plain note").is_empty(), "the plain notes are stored");

        let then = story
            .rewrite::<SealNotes>("ann.1", &())
            .when::<Account, Deposit>("ann.1", Deposit { amount: 1, note: sealed("new note") })
            .then_events::<Account>("ann.1", [Deposited { amount: 1, note: sealed("new note") }]);
        let mut history = vec![Some(opened("ann"))];
        for seq in 2..=7 {
            history
                .push(Some(Deposited { amount: seq, note: sealed(&format!("plain note {seq}")) }));
        }
        history.push(Some(Deposited { amount: 8, note: None }));
        history.push(Some(Deposited { amount: 1, note: sealed("new note") }));
        let then = then.then_history::<Account>("ann.1", history);
        assert_eq!(found(then.memory(), "plain note"), Vec::<String>::new());
        let mut notes: Vec<Value> = (2..=7).map(|seq| json!(format!("plain note {seq}"))).collect();
        notes.extend([Value::Null, json!("new note")]);
        assert_eq!(ledger_notes(then.memory()), notes);
    }
    // ANCHOR_END: seal-notes-story
}

// ---------------------------------------------------------------------------------------------
// Searches: the explorer runs each scenario under every schedule within bounds. No delivery
// faults by default: `gesta-memory`'s rewrite searches fault the same steps, and one fault makes
// these minutes long in a release build. `EXPLORE_FAULTS=1` adds it.
// ---------------------------------------------------------------------------------------------

mod searches {
    use std::collections::BTreeSet;

    use bank_domain::{NoteText, OwnerActivity, OwnerBalance};
    use gesta_core::{Address, SendMeta, StreamId, View, directory::Shape};
    use gesta_host::{CommandRequest, CommandResponse, Limits, RewriteResponse};
    use gesta_memory::{Bounds, Explorer, World};

    use super::*;

    const OWNERS: [&str; 2] = ["ann.1", "ann.2"];

    #[cfg(not(feature = "sealed-notes"))]
    pub(super) fn note(text: &str) -> Option<NoteText> {
        Some(text.to_string())
    }

    #[cfg(feature = "sealed-notes")]
    pub(super) fn note(text: &str) -> Option<NoteText> {
        Some(gesta_core::Sealed::own(text.to_string()))
    }

    pub(super) fn account(id: &str) -> Address {
        Address::aggregate("Account", id)
    }

    /// A one-node directory and small segments: most of a short history is archived, so a
    /// rewrite of it runs in background steps the explorer can reorder.
    pub(super) fn limits() -> Limits {
        Limits {
            directory: Shape { depth: 0, leaf: 256 },
            archive_keep: 2,
            segment_rows: 3,
            ..Limits::default()
        }
    }

    fn request(id: &str, command: &str, payload: Value) -> CommandRequest {
        let meta = SendMeta {
            command_id: format!("{command}-{id}-{}", payload["amount"]),
            ..SendMeta::default()
        };
        CommandRequest { command: command.into(), payload, meta }
    }

    /// Setup: a command sent and accepted before the schedule starts.
    pub(super) fn given(memory: &Memory, id: &str, command: &str, payload: Value) {
        match memory.send(&account(id), &request(id, command, payload)) {
            Ok(CommandResponse::Accepted { .. }) => {}
            other => panic!("{command} to {id}: {other:?}"),
        }
    }

    /// A step of the schedule: a command sent through the front door.
    pub(super) fn send(world: &World, id: &str, command: &str, payload: Value) -> CommandResponse {
        match world.send(&account(id), &request(id, command, payload)) {
            Ok(response) => response,
            Err(error) => panic!("{command} to {id}: {error}"),
        }
    }

    pub(super) fn deposit(amount: u64, text: Option<&str>) -> Value {
        serde_json::to_value(Deposit { amount, note: text.and_then(note) }).unwrap_or(Value::Null)
    }

    fn rows(memory: &Memory, sql: &str) -> Result<Vec<Value>, String> {
        memory.query(LEDGER.name(), sql, []).map_err(|e| format!("{sql}: {e}"))
    }

    /// Each account's live events, as stored: what the ledger and the views must agree with.
    pub(super) fn live(memory: &Memory, id: &str) -> Result<Vec<Value>, String> {
        let events = memory.events(&StreamId::new("Account", id)).map_err(|e| e.to_string())?;
        Ok(events
            .into_iter()
            .filter(|event| !event.is_dropped())
            .map(|event| json!({ "seq": event.seq, "kind": event.kind, "amount": event.payload["amount"] }))
            .collect())
    }

    /// The ledger equals a replay of the accounts' live history: a row per opened account with
    /// its balance and count, a movement per deposit.
    pub(super) fn ledger_is_the_history(memory: &Memory) -> Result<(), String> {
        let (mut accounts, mut movements) = (Vec::new(), Vec::new());
        for id in OWNERS {
            let mut row: Option<(u64, u64)> = None;
            for event in live(memory, id)? {
                let amount = event["amount"].as_u64().unwrap_or(0);
                match event["kind"].as_str() {
                    Some("Opened") => row = Some((0, 0)),
                    Some("Deposited") => {
                        let (balance, count) =
                            row.ok_or(format!("{id}: a deposit before Opened"))?;
                        row = Some((balance + amount, count + 1));
                        let seq = &event["seq"];
                        movements.push(json!({ "account": id, "seq": seq, "amount": amount }));
                    }
                    other => return Err(format!("{id}: unexpected {other:?}")),
                }
            }
            if let Some((balance, transactions)) = row {
                accounts
                    .push(json!({ "id": id, "balance": balance, "transactions": transactions }));
            }
        }
        let ledger = rows(memory, "SELECT id, balance, transactions FROM accounts ORDER BY id")?;
        if ledger != accounts {
            return Err(format!("accounts {ledger:?}, history {accounts:?}"));
        }
        let ledger =
            rows(memory, "SELECT account, seq, amount FROM movements ORDER BY account, seq")?;
        if ledger != movements {
            return Err(format!("movements {ledger:?}, history {movements:?}"));
        }
        Ok(())
    }

    /// Ann's views agree with her accounts' live history: her balance is their sum, and her
    /// activity holds each live event once.
    pub(super) fn views_are_the_history(memory: &Memory) -> Result<(), String> {
        let mut total = 0;
        let mut events = BTreeSet::new();
        for id in OWNERS {
            for event in live(memory, id)? {
                total += event["amount"].as_u64().unwrap_or(0);
                events.insert((id.to_string(), event["seq"].as_u64().unwrap_or(0)));
            }
        }
        let read = |view: &str| {
            memory.read(&Address::view(view, "ann")).map(|s| s.state).map_err(|e| e.to_string())
        };
        let balance = read(OwnerBalance::NAME)?["balance"].as_u64();
        if balance != Some(total) {
            return Err(format!("OwnerBalance/ann {balance:?}, history {total}"));
        }
        let lines = read(OwnerActivity::NAME)?;
        let lines: BTreeSet<(String, u64)> = lines
            .as_array()
            .into_iter()
            .flatten()
            .map(|l| {
                (l["account"].as_str().unwrap_or("").to_string(), l["seq"].as_u64().unwrap_or(0))
            })
            .collect();
        if lines != events {
            return Err(format!("OwnerActivity/ann {lines:?}, history {events:?}"));
        }
        Ok(())
    }

    /// What every schedule must agree on: the live history, the ledger and Ann's balance (her
    /// activity's lines arrive in delivery order, which schedules may change).
    pub(super) fn outcome(memory: &Memory) -> Result<Value, String> {
        let mut out = json!({});
        for id in OWNERS {
            out[id] = json!(live(memory, id)?);
        }
        out["accounts"] = json!(rows(memory, "SELECT * FROM accounts ORDER BY id")?);
        out["movements"] = json!(rows(
            memory,
            "SELECT account, seq, amount FROM movements ORDER BY account, seq"
        )?);
        out["owner"] = memory
            .read(&Address::view(OwnerBalance::NAME, "ann"))
            .map_err(|e| e.to_string())?
            .state;
        Ok(out)
    }

    // ANCHOR: delete-search
    #[test]
    fn a_delete_racing_deposits_to_the_owners_other_account_leaves_views_and_ledger_equal_to_history()
     {
        let explored = Explorer::new(late_bank())
            .limits(limits())
            .bounds(Bounds { deviations: 1, faults: 0, crashes: 0, depth: 400 }.with_env())
            .fingerprint(outcome)
            .check(ledger_is_the_history)
            .check(views_are_the_history)
            .check(|memory| match found(memory, "kept note").is_empty() {
                true => Ok(()),
                false => Err("a deleted note is still stored".into()),
            })
            .explore(|world| {
                let memory = world.memory();
                memory.migrate(LEDGER.name(), MIGRATIONS).unwrap();
                for id in OWNERS {
                    given(memory, id, "Open", json!({ "owner": "ann" }));
                }
                for amount in [100, 20, 3] {
                    given(memory, "ann.1", "Deposit", deposit(amount, Some("kept note")));
                }
                memory.settle().unwrap();
                // The schedule: the delete, run in background steps, and what races it.
                let deleted = world.delete(&account("ann.1"), "d-1");
                assert!(matches!(deleted, Ok(RewriteResponse::Accepted { .. })), "{deleted:?}");
                send(world, "ann.2", "Deposit", deposit(5, Some("ann.2 note")));
            })
            .unwrap();
        println!("{explored}");
        assert!(explored.schedules > 10, "{explored}");
    }
    // ANCHOR_END: delete-search
}

#[cfg(feature = "sealed-notes")]
mod sealed_searches {
    use bank_domain::SealNotes;
    use gesta_core::{Rewrite, SendMeta, StreamId};
    use gesta_host::RunState;
    use gesta_memory::{Bounds, Explorer};

    use super::{searches::*, *};

    /// No deposit with a note is still stored at revision 1, plain.
    fn every_note_sealed(memory: &Memory) -> Result<(), String> {
        for id in ["ann.1", "ann.2"] {
            let events = memory.events(&StreamId::new("Account", id)).map_err(|e| e.to_string())?;
            if let Some(plain) =
                events.iter().find(|e| e.rev == 1 && e.payload.get("note").is_some())
            {
                return Err(format!("{id}: {plain:?}"));
            }
        }
        match found(memory, "plain note").as_slice() {
            [] => Ok(()),
            places => Err(format!("plain notes in {places:?}")),
        }
    }

    // ANCHOR: seal-notes-search
    #[test]
    fn a_seal_notes_run_racing_deposits_leaves_no_plain_note_under_every_schedule() {
        let explored = Explorer::new(late_bank())
            .limits(limits())
            .bounds(Bounds { deviations: 1, faults: 0, crashes: 0, depth: 400 }.with_env())
            .fingerprint(outcome)
            .check(every_note_sealed)
            .check(ledger_is_the_history)
            .check(views_are_the_history)
            .check(|memory| {
                let status = memory.rewrite_run_status(SealNotes::NAME, "r1").map_err(|e| e.to_string())?;
                match (status.state, status.failures.is_empty()) {
                    (RunState::Complete, true) => Ok(()),
                    _ => Err(format!("{status:?}")),
                }
            })
            .explore(|world| {
                let memory = world.memory();
                memory.migrate(LEDGER.name(), MIGRATIONS).unwrap();
                // History the base build wrote: each account opened, with notes stored plain.
                for (n, id) in ["ann.1", "ann.2"].into_iter().enumerate() {
                    let stream = StreamId::new("Account", id);
                    let meta = |i: usize| SendMeta { command_id: format!("seed-{id}-{i}"), ..SendMeta::default() };
                    memory.record(&stream, &[json!({ "type": "Opened", "owner": "ann" })], &meta(0)).unwrap();
                    for i in 1..=(3 - n) {
                        let stored = [(
                            "Deposited".to_string(),
                            1,
                            json!({ "type": "Deposited", "amount": i, "note": format!("plain note {id} {i}") }),
                        )];
                        memory.record_stored(&stream, &stored, &meta(i)).unwrap();
                    }
                }
                memory.settle().unwrap();
                // The schedule: the run, and deposits racing it.
                world.run_rewrite(SealNotes::NAME, "r1", &Value::Null).unwrap();
                send(world, "ann.1", "Deposit", deposit(5, Some("sealed note")));
                send(world, "ann.2", "Deposit", deposit(6, None));
            })
            .unwrap();
        println!("{explored}");
        assert!(explored.schedules > 10, "{explored}");
    }
    // ANCHOR_END: seal-notes-search
}

/// The policy's deposit lands and its answer is lost. The account is deleted and opened again
/// before the policy sends the deposit a second time: that one must not pay another bonus.
#[test]
fn a_deposit_sent_again_after_its_account_was_deleted_is_not_paid_twice() {
    let account = Address::aggregate("Account", "x");
    let open = |id: &str| CommandRequest {
        command: "Open".into(),
        payload: json!({ "owner": "ann" }),
        meta: SendMeta { command_id: id.into(), ..SendMeta::default() },
    };
    let accepted = |memory: &Memory, id: &str| match memory.send(&account, &open(id)) {
        Ok(CommandResponse::Accepted { .. }) => {}
        other => panic!("{id}: {other:?}"),
    };
    let balance =
        |memory: &Memory| memory.read(&account).expect("read").state["balance"].as_u64().unwrap();

    let wrong: Vec<(u64, u64)> = (0..40)
        .filter_map(|seed| {
            let memory = Memory::new(late_bank());
            memory.migrate(LEDGER.name(), MIGRATIONS).expect("migrate");
            memory.set_faults(Faults { lose_ack: 0.3, seed, ..Faults::default() });
            accepted(&memory, "open-1");
            while balance(&memory) == 0 {
                memory.settle_for(1).expect("settle");
                memory.advance(1);
            }
            let delete = RewriteRequest {
                rewrite: DELETE_REWRITE.into(),
                input: Value::Null,
                id: "delete-1".into(),
            };
            memory.rewrite(&account, &delete).expect("delete");
            accepted(&memory, "open-2");
            memory.settle().expect("settle");
            let balance = balance(&memory);
            (balance != WELCOME_BONUS).then_some((seed, balance))
        })
        .collect();
    assert_eq!(wrong, [], "(seed, balance) of each account paid other than once");
}
