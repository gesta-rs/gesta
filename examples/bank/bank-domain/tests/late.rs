//! The late consumers ([`bank_domain::late_consumers`]) added to a bank whose accounts already
//! have history, much of it archived: backfill fills them as a replay of that history would.

use std::collections::BTreeSet;

use bank_domain::{
    AccountEvent, AccountTotals, Line, MIGRATIONS, OwnerActivity, Totals, definition,
    definition_with_late_consumers, owner_of,
};
use gesta_core::{Address, Model, SendMeta, StreamId, View, ViewOf};
use gesta_host::{CommandRequest, CommandResponse, RunState};
use gesta_memory::{Limits, Memory};
use serde_json::{Value, json};

const LATE: [&str; 3] = ["view:OwnerActivity", "view:AccountTotals", "projection:Movements"];

/// Owner `o{i}` has 2–5 accounts, named `o{i}.{n}`: 19 accounts in all.
fn accounts() -> Vec<String> {
    (0..6).flat_map(|i| (0..2 + i % 4).map(move |n| format!("o{i}.{n}"))).collect()
}

fn owners() -> BTreeSet<String> {
    accounts().iter().map(|account| owner_of(account).to_string()).collect()
}

fn account(id: &str) -> Address {
    Address::aggregate("Account", id)
}

/// A bank whose ledger is migrated and whose accounts archive all but their last few events.
fn bank(model: Model) -> Memory {
    let memory = Memory::new(model);
    memory.migrate("LEDGER", MIGRATIONS).unwrap();
    memory.set_limits(Limits { archive_keep: 4, segment_rows: 5, ..Limits::default() }).unwrap();
    memory
}

fn send(memory: &Memory, to: &str, command: &str, payload: Value, id: &str) {
    let meta = SendMeta { command_id: id.into(), correlation_id: id.into(), ..SendMeta::default() };
    let request = CommandRequest { command: command.into(), payload, meta };
    let response = memory.send(&account(to), &request).unwrap();
    assert!(matches!(response, CommandResponse::Accepted { .. }), "{command} {to}: {response:?}");
}

/// The same history every time: every account opens, then each round deposits, transfers (to
/// the next account, often the same owner's, or to one halfway round) and sometimes withdraws.
fn write_history(memory: &Memory, rounds: usize) {
    let accounts = accounts();
    for id in &accounts {
        send(memory, id, "Open", json!({ "owner": owner_of(id) }), &format!("open-{id}"));
    }
    memory.settle().unwrap();
    for round in 0..rounds {
        for (k, id) in accounts.iter().enumerate() {
            let command_id = |what: &str| format!("{what}-{round}-{id}");
            send(memory, id, "Deposit", json!({ "amount": 5 + k % 7 }), &command_id("deposit"));
            let step = if round % 2 == 0 { 1 } else { 1 + accounts.len() / 2 };
            let to = &accounts[(k + step) % accounts.len()];
            let transfer = json!({ "to": to, "amount": 1 + round % 3 });
            send(memory, id, "Transfer", transfer, &command_id("transfer"));
            if k % 3 == round % 3 {
                send(memory, id, "Withdraw", json!({ "amount": 2 }), &command_id("withdraw"));
            }
            memory.advance(7);
        }
        memory.settle().unwrap();
    }
}

/// Each account's stored history, decoded: (account, seq, stamp, event), archived part first.
fn history(memory: &Memory) -> Vec<Line> {
    let mut lines = Vec::new();
    for id in accounts() {
        for stored in memory.events(&StreamId::new("Account", &id)).unwrap() {
            let event: AccountEvent = serde_json::from_value(stored.payload.clone()).unwrap();
            lines.push(Line {
                account: id.clone(),
                seq: stored.seq,
                stamp: stored.meta.stamp(),
                event,
            });
        }
    }
    lines
}

/// What `OwnerActivity` lists for `owner` if it merges in causal order: the owner's events by
/// stamp, ties broken by source and position.
fn replayed_activity(history: &[Line], owner: &str) -> Vec<Line> {
    let mut lines: Vec<Line> =
        history.iter().filter(|line| owner_of(&line.account) == owner).cloned().collect();
    lines.sort_by(|a, b| (a.stamp, &a.account, a.seq).cmp(&(b.stamp, &b.account, b.seq)));
    lines
}

fn activity(memory: &Memory, owner: &str) -> Vec<Line> {
    let snapshot = memory.read(&Address::view(OwnerActivity::NAME, owner)).unwrap();
    serde_json::from_value(snapshot.state).unwrap()
}

fn totals(memory: &Memory, id: &str) -> Totals {
    let snapshot = memory.read(&Address::view(AccountTotals::NAME, id)).unwrap();
    serde_json::from_value(snapshot.state).unwrap()
}

fn movements(memory: &Memory) -> Vec<Value> {
    memory
        .query(
            "LEDGER",
            "SELECT account, seq, kind, amount, counterparty FROM movements ORDER BY account, seq",
            [],
        )
        .unwrap()
}

// ANCHOR: backfill-in-memory
/// Add the late consumers to `memory`'s bank and run their backfill to the end.
fn add_late_consumers(memory: &Memory) {
    memory.upgrade(definition_with_late_consumers().unwrap());
    for target in LATE {
        memory.backfill(target).unwrap();
    }
    memory.settle().unwrap();
    for target in LATE {
        let status = memory.backfill_status(target).unwrap();
        assert_eq!(status.state, RunState::Complete, "{target}: {status:?}");
    }
    assert_eq!(memory.pending().unwrap(), 0);
}
// ANCHOR_END: backfill-in-memory

#[test]
fn late_consumers_over_archived_history_equal_a_replay_of_it() {
    let memory = bank(definition().unwrap());
    write_history(&memory, 6);
    assert!(memory.archive_keys().len() > 19, "history must be archived");
    add_late_consumers(&memory);

    let history = history(&memory);
    for owner in owners() {
        assert_eq!(activity(&memory, &owner), replayed_activity(&history, &owner), "{owner}");
    }
    let mut expected_rows = Vec::new();
    for id in accounts() {
        let mut expected = Totals::default();
        for line in history.iter().filter(|line| line.account == id) {
            let envelope = gesta_core::Envelope {
                stream: StreamId::new("Account", &id),
                seq: line.seq,
                at: 0,
                hlc: line.stamp,
                command_id: String::new(),
                correlation_id: String::new(),
                event: line.event.clone(),
            };
            <AccountTotals as ViewOf<bank_domain::Account>>::evolve(&mut expected, &envelope);
            let (kind, amount, counterparty) = match &line.event {
                AccountEvent::Opened { .. }
                | AccountEvent::PaymentRequested { .. }
                | AccountEvent::Erased => continue,
                AccountEvent::Deposited { amount, .. } => ("Deposited", amount, Value::Null),
                AccountEvent::Withdrew { amount } => ("Withdrew", amount, Value::Null),
                AccountEvent::TransferredOut { to, amount, .. } => {
                    ("TransferredOut", amount, json!(to))
                }
                AccountEvent::TransferredIn { from, amount } => {
                    ("TransferredIn", amount, json!(from))
                }
                AccountEvent::Debited { amount, .. } => ("Debited", amount, Value::Null),
                AccountEvent::Credited { from, amount, .. } => ("Credited", amount, json!(from)),
                AccountEvent::Refunded { amount, .. } => ("Refunded", amount, Value::Null),
                AccountEvent::BroughtForward { balance, .. } => {
                    ("BroughtForward", balance, Value::Null)
                }
            };
            expected_rows.push(json!({
                "account": id, "seq": line.seq, "kind": kind, "amount": amount,
                "counterparty": counterparty,
            }));
        }
        assert_eq!(totals(&memory, &id), expected, "{id}");
    }
    assert_eq!(movements(&memory), expected_rows);
}

#[test]
fn late_consumers_equal_a_bank_that_had_them_from_the_start() {
    let from_start = bank(definition_with_late_consumers().unwrap());
    write_history(&from_start, 6);
    let late = bank(definition().unwrap());
    write_history(&late, 6);
    add_late_consumers(&late);

    assert_eq!(history(&late), history(&from_start), "the same commands make the same history");
    for id in accounts() {
        assert_eq!(totals(&late, &id), totals(&from_start, &id), "{id}");
    }
    assert_eq!(movements(&late), movements(&from_start));
    for owner in owners() {
        let (backfilled, live) = (activity(&late, &owner), activity(&from_start, &owner));
        let key = |lines: &[Line]| -> BTreeSet<(String, u64)> {
            lines.iter().map(|line| (line.account.clone(), line.seq)).collect()
        };
        assert_eq!(key(&backfilled), key(&live), "{owner}: the same events");
        assert_eq!(backfilled.len(), live.len(), "{owner}: each once");
    }
}

/// Each transfer between two of an owner's accounts is a cause (money out) and its effect (money
/// in), committed by different objects. With their clocks 25 s apart, wall time would put some
/// effects first; the merge, by causal stamp, never does.
#[test]
fn owner_activity_lists_every_cause_before_its_effect_under_clock_skew() {
    let memory = bank(definition().unwrap());
    for (k, id) in accounts().iter().enumerate() {
        memory.set_skew(&account(id), [0, 25_000, -25_000, 900, -900][k % 5]);
    }
    write_history(&memory, 4);
    add_late_consumers(&memory);

    let (mut pairs, mut inverted) = (0, 0);
    for owner in owners() {
        let lines = activity(&memory, &owner);
        // The k-th transfer from A to B is received as B's k-th transfer from A.
        for (at, line) in lines.iter().enumerate() {
            let AccountEvent::TransferredIn { from, .. } = &line.event else { continue };
            if owner_of(from) != owner {
                continue;
            }
            let nth = lines[..at]
                .iter()
                .filter(|earlier| {
                    earlier.account == line.account
                        && matches!(&earlier.event, AccountEvent::TransferredIn { from: f, .. } if f == from)
                })
                .count();
            let sent_before = lines[..at]
                .iter()
                .filter(|earlier| {
                    &earlier.account == from
                        && matches!(&earlier.event, AccountEvent::TransferredOut { to, .. } if *to == line.account)
                })
                .count();
            assert!(sent_before > nth, "{owner}: {line:?} listed before its cause");
            pairs += 1;
            // By wall time, was this effect earlier than its cause?
            let cause = lines[..at]
                .iter()
                .filter(|earlier| {
                    &earlier.account == from
                        && matches!(&earlier.event, AccountEvent::TransferredOut { to, .. } if *to == line.account)
                })
                .nth(nth)
                .map(|cause| wall(&memory, &cause.account, cause.seq));
            if cause.is_some_and(|cause| wall(&memory, &line.account, line.seq) < cause) {
                inverted += 1;
            }
        }
        assert!(lines.windows(2).all(|w| w[0].stamp <= w[1].stamp), "{owner}: stamps go down");
    }
    assert!(pairs > 20, "only {pairs} transfers within an owner");
    assert!(inverted > 5, "only {inverted} effects earlier than their cause by wall time");
}

/// The wall time an account committed its event `seq` at, by its own (skewed) clock.
fn wall(memory: &Memory, id: &str, seq: u64) -> u64 {
    let events = memory.events(&StreamId::new("Account", id)).unwrap();
    events.iter().find(|stored| stored.seq == seq).map(|stored| stored.meta.at).unwrap()
}

/// To rebuild a view, rename it: the new name's objects are empty, and backfill fills them. Two
/// rebuilds of the same view, one under a new name, give identical state.
#[test]
fn two_rebuilds_one_under_a_renamed_view_give_identical_state() {
    struct Renamed;
    impl View for Renamed {
        const NAME: &'static str = "OwnerActivityV2";
        type State = Vec<Line>;
        fn initial(key: &str) -> Vec<Line> {
            OwnerActivity::initial(key)
        }
    }
    impl ViewOf<bank_domain::Account> for Renamed {
        fn keys(e: &gesta_core::Envelope<AccountEvent>) -> gesta_core::Keys {
            <OwnerActivity as ViewOf<bank_domain::Account>>::keys(e)
        }
        fn evolve(lines: &mut Vec<Line>, e: &gesta_core::Envelope<AccountEvent>) {
            <OwnerActivity as ViewOf<bank_domain::Account>>::evolve(lines, e)
        }
    }

    let memory = bank(definition().unwrap());
    write_history(&memory, 4);
    add_late_consumers(&memory);
    let renamed = bank_domain::late_consumers(bank_domain::builder())
        .view::<Renamed>(|v| v.of::<bank_domain::Account>())
        .build()
        .unwrap();
    memory.upgrade(renamed);
    memory.backfill("view:OwnerActivityV2").unwrap();
    memory.settle().unwrap();
    for owner in owners() {
        let rebuilt = memory.read(&Address::view(Renamed::NAME, &owner)).unwrap();
        let rebuilt: Vec<Line> = serde_json::from_value(rebuilt.state).unwrap();
        assert_eq!(rebuilt, activity(&memory, &owner), "{owner}");
    }
}

#[test]
fn a_merge_key_buffers_at_most_a_page_per_feed() {
    // Pages of 3 events, against owners with up to 5 accounts of about 20 events each, merged one
    // event per transaction: a key pulls most of its history, a page at a time, and never holds
    // more than a page per feed.
    let memory = bank(definition().unwrap());
    write_history(&memory, 6);
    memory.upgrade(definition_with_late_consumers().unwrap());
    let limits = Limits {
        archive_keep: 4,
        segment_rows: 5,
        feed_page: 3,
        merge_rows: 1,
        ..Limits::default()
    };
    memory.set_limits(limits).unwrap();
    memory.backfill("view:OwnerActivity").unwrap();
    memory.settle().unwrap();

    let peak = owners()
        .iter()
        .map(|owner| memory.merge_peak(&Address::view(OwnerActivity::NAME, owner)))
        .max()
        .unwrap();
    let feeds = owners()
        .iter()
        .map(|owner| accounts().iter().filter(|id| owner_of(id) == owner).count() as u64)
        .max()
        .unwrap();
    println!("peak merge buffer: {peak} events ({feeds} feeds at most, pages of 3)");
    assert!(peak > 3, "a key buffers several feeds at once: {peak}");
    assert!(peak <= feeds * 3, "{peak} events buffered, more than a page per feed");

    let history = history(&memory);
    for owner in owners() {
        assert_eq!(activity(&memory, &owner), replayed_activity(&history, &owner), "{owner}");
    }
}
