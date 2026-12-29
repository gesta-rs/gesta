//! The feed: every account event posted to the recorder by `Feed`'s writer, the built-in HTTP
//! handler, here against memory's fake endpoint. Each account's events arrive in order, at least
//! once; the recorder keeps each once, by key.

use std::sync::atomic::{AtomicU64, Ordering};

use bank_domain::{
    BringForward, Deposit, Feed, LEDGER, MIGRATIONS, Open, Transfer, Withdraw, feed,
};
use gesta_core::{Address, Command, DELETE_REWRITE, Handler, SendMeta, StreamId};
use gesta_host::{
    CommandRequest, CommandResponse, DomainExt, RewriteRequest, RewriteResponse, Token,
    compaction::Discard,
};
use gesta_memory::{EndpointFaults, FakeEndpoint, Faults, Memory};
use serde_json::{Value, json};

const RECORDER: &str = "https://recorder.bank.invalid/entries";
const HOUR: u64 = 3_600_000;

// ANCHOR: feed-memory
/// The bank, with `Feed` posting to `recorder`. No story here compacts an account, so the keeper
/// the model asks for keeps nothing.
fn bank(recorder: &FakeEndpoint) -> Memory {
    let handlers = feed(recorder.clone(), RECORDER, None).keeper::<BringForward, _>(Discard);
    let memory = Memory::new(bank_domain::model())
        .with_handlers(handlers)
        .unwrap_or_else(|error| panic!("{error}"));
    memory.migrate(LEDGER.name(), MIGRATIONS).unwrap();
    memory
}
// ANCHOR_END: feed-memory

fn account(id: &str) -> Address {
    Address::aggregate("Account", id)
}

fn send(memory: &Memory, id: &str, command: &str, payload: Value) -> Token {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let command_id = format!("{command}-{id}-{}", NEXT.fetch_add(1, Ordering::Relaxed));
    let meta = SendMeta { command_id, ..SendMeta::default() };
    let request = CommandRequest { command: command.into(), payload, meta };
    match memory.send(&account(id), &request).unwrap() {
        CommandResponse::Accepted { receipt } => Token::decode(&receipt.token).unwrap(),
        other => panic!("{other:?}"),
    }
}

/// Account `id`'s seqs, 1 to its version.
fn all_of(memory: &Memory, id: &str) -> Vec<u64> {
    (1..=memory.read(&account(id)).unwrap().version).collect()
}

/// Ann and Bob open accounts, deposit, withdraw and transfer: every account has a few events.
fn trade(memory: &Memory) {
    for (id, owner) in [("ann.1", "ann"), ("bob.1", "bob")] {
        send(memory, id, Open::NAME, json!({ "owner": owner }));
    }
    // The welcome bonuses land first, so Bob can withdraw.
    memory.settle().unwrap();
    for amount in [40, 25] {
        send(memory, "ann.1", Deposit::NAME, json!({ "amount": amount }));
    }
    send(memory, "bob.1", Withdraw::NAME, json!({ "amount": 5 }));
    send(memory, "ann.1", Transfer::NAME, json!({ "to": "bob.1", "amount": 30 }));
}

#[test]
fn every_accounts_events_reach_the_recorder_in_order_whatever_posts_fail_or_lose_their_answer() {
    for seed in 0..6 {
        let faults = EndpointFaults { fail: 0.2, lose: 0.2, partial: 0.2, seed };
        let recorder = FakeEndpoint::new().with_faults(faults);
        let memory = bank(&recorder);
        memory.set_fault_targets(["sink:"]);
        memory.set_faults(Faults { fail_delivery: 0.2, lose_ack: 0.2, seed, ..Faults::default() });
        trade(&memory);
        memory.settle().unwrap();
        for id in ["ann.1", "bob.1"] {
            let stream = format!("Account/{id}");
            assert_eq!(recorder.held(&stream), all_of(&memory, id), "seed {seed}: {id}");
            // Sent again, never ahead: each arrival is at most one past the highest before it.
            let mut highest = 0;
            for seq in recorder.arrivals(&stream) {
                assert!(seq <= highest + 1, "seed {seed}: {id} skipped to {seq}");
                highest = highest.max(seq);
            }
            assert_eq!(memory.dead_letters(&account(id)).unwrap(), [], "seed {seed}: {id}");
        }
    }
}

// ANCHOR: feed-handled
#[test]
fn a_read_after_a_receipt_waits_until_the_recorder_holds_its_write() {
    let recorder = FakeEndpoint::new();
    let memory = bank(&recorder);
    send(&memory, "ann.1", Open::NAME, json!({ "owner": "ann" }));
    let token = send(&memory, "ann.1", Deposit::NAME, json!({ "amount": 40 }));
    // Memory settles while it waits, as a Worker's lanes drain while a client waits.
    assert!(pollster::block_on(memory.handled::<Feed>(&token)).unwrap().caught_up);
    let held = recorder.held("Account/ann.1");
    assert!(held.starts_with(&[1, 2]), "{held:?}");
}
// ANCHOR_END: feed-handled

#[test]
fn a_lost_feed_answer_and_outage_do_not_block_the_refund_or_duplicate_the_debit() {
    use std::{cell::Cell, rc::Rc};

    use bank_domain::{AccountEvent, PAYMENT_TIMEOUT, Pay, Payments};
    use gesta_core::{View, derive_id};
    use gesta_host::{
        Change, Limits,
        fetch::{Fetch, HttpRequest, HttpResponse},
        observe::{EntryClass, Fact, LaneFamily, Outcome},
    };

    #[derive(Clone, Default)]
    struct Transport {
        recorder: FakeEndpoint,
        armed: Rc<Cell<bool>>,
        down: Rc<Cell<bool>>,
        unavailable: Rc<Cell<usize>>,
    }

    impl Fetch for Transport {
        async fn post(&self, request: HttpRequest) -> Result<HttpResponse, String> {
            if self.down.get() {
                self.unavailable.set(self.unavailable.get() + 1);
                return Ok(HttpResponse { status: 503, body: String::new() });
            }
            let body: Value = serde_json::from_str(&request.body).unwrap();
            let debit = body["entries"]
                .as_array()
                .unwrap()
                .iter()
                .any(|entry| entry["stream"] == "Account/ann.1" && entry["kind"] == "Debited");
            let response = self.recorder.post(request).await?;
            if debit && self.armed.replace(false) && (200..300).contains(&response.status) {
                self.down.set(true);
                return Err("lost-answer-canary".into());
            }
            Ok(response)
        }
    }

    let transport = Transport::default();
    let handlers = feed(transport.clone(), RECORDER, None).keeper::<BringForward, _>(Discard);
    let memory = Memory::new(bank_domain::model()).with_handlers(handlers).unwrap();
    memory.migrate(LEDGER.name(), MIGRATIONS).unwrap();
    memory.set_limits(Limits { projection_outage: 0, ..Limits::default() }).unwrap();
    let id = "ann.1";
    let payer = account(id);
    let stream = StreamId::new("Account", id);
    send(&memory, id, Open::NAME, json!({ "owner": "ann" }));
    send(&memory, id, Deposit::NAME, json!({ "amount": 100 }));
    memory.settle().unwrap();
    let initial = memory.read(&payer).unwrap().state["balance"].clone();
    assert_eq!(transport.recorder.held(&stream.to_string()), all_of(&memory, id));

    let memory = memory.with_observations();
    transport.armed.set(true);
    let request = CommandRequest {
        command: Pay::NAME.into(),
        payload: json!({ "to": "zed.1", "amount": 30 }),
        meta: SendMeta { command_id: "pay-refund".into(), ..SendMeta::default() },
    };
    assert!(matches!(memory.send(&payer, &request).unwrap(), CommandResponse::Accepted { .. }));
    memory.run_registered_for(PAYMENT_TIMEOUT).unwrap();
    assert!(transport.down.get() && transport.unavailable.get() > 0);
    let payment = derive_id(&["pay-refund", "payment"]);
    let view = memory.read(&Address::view(Payments::NAME, payment)).unwrap();
    let lines: <Payments as View>::State = serde_json::from_value(view.state).unwrap();
    assert!(matches!(lines.last().unwrap().event, AccountEvent::Refunded { amount: 30, .. }));
    assert_eq!(memory.read(&payer).unwrap().state["balance"], initial);
    let history = memory.events(&stream).unwrap();
    let debit = history.iter().find(|event| event.kind == "Debited").unwrap().seq;
    assert_eq!(history.iter().filter(|event| event.kind == "Debited").count(), 1);
    assert_eq!(transport.recorder.held(&stream.to_string()).last(), Some(&debit));
    assert_eq!(memory.projection_status(Feed::NAME).unwrap().unavailable, 1);

    transport.down.set(false);
    memory.run_registered_for(HOUR).unwrap();
    let status = memory.projection_status(Feed::NAME).unwrap();
    assert_eq!(status.unavailable, 0);
    assert!(status.lanes.is_empty());
    assert!(memory.dead_letters(&payer).unwrap().is_empty());
    assert_eq!(transport.recorder.held(&stream.to_string()), all_of(&memory, id));
    let arrivals = transport.recorder.arrivals(&stream.to_string());
    assert_eq!(arrivals.iter().filter(|seq| **seq == debit).count(), 2);
    let entries = transport.recorder.entries();
    for event in history {
        assert_eq!(entries[&format!("Feed/{stream}/{}", event.seq)]["kind"], event.kind);
    }

    let mut changes = Vec::new();
    let mut unavailable = 0;
    let observations = memory.take_observations();
    assert!(!format!("{observations:?}").contains("lost-answer-canary"));
    for observation in observations {
        match observation.fact {
            Fact::Send { lane, outcome: Outcome::Unavailable, .. }
                if lane.family == LaneFamily::Sink =>
            {
                unavailable += 1
            }
            Fact::Transition { lane, change, .. } if lane.family == LaneFamily::Sink => {
                changes.push(change)
            }
            Fact::Entries { class: EntryClass::Retrying | EntryClass::Dead, .. } => {
                panic!("an unavailable Feed spent an attempt")
            }
            _ => {}
        }
    }
    assert_eq!(unavailable, 1 + transport.unavailable.get());
    assert!(matches!(changes.as_slice(), [Change::Outage { .. }, Change::Recovered { .. }]));
}

#[test]
fn a_refused_entry_stops_its_accounts_feed_until_it_is_replayed() {
    let recorder = FakeEndpoint::new();
    let memory = bank(&recorder);
    let key = format!("{}/Account/ann.1/2", Feed::NAME);
    recorder.refuse(&key);
    trade(&memory);
    memory.settle_for(HOUR).unwrap();

    // Ann's lane stopped at her second event; Bob's carried on.
    let status = memory.projection_status(Feed::NAME).unwrap();
    let stopped: Vec<_> = status.lanes.iter().filter(|lane| lane.state == "stopped").collect();
    assert_eq!(stopped.len(), 1, "{status:?}");
    assert_eq!((stopped[0].stream.to_string(), stopped[0].seq), ("Account/ann.1".into(), Some(2)));
    assert_eq!(recorder.held("Account/ann.1"), [1]);
    assert_eq!(recorder.held("Account/bob.1"), all_of(&memory, "bob.1"));
    assert_eq!(memory.dead_letters(&account("ann.1")).unwrap().len(), 1);

    // Accepted again and replayed, the lane delivers the rest, and the dead letter goes.
    recorder.accept(&key);
    memory.replay(Feed::NAME, &StreamId::new("Account", "ann.1")).unwrap();
    memory.settle().unwrap();
    assert_eq!(recorder.held("Account/ann.1"), all_of(&memory, "ann.1"));
    assert_eq!(memory.dead_letters(&account("ann.1")).unwrap(), []);
    let status = memory.projection_status(Feed::NAME).unwrap();
    assert!(status.lanes.iter().all(|lane| lane.state != "stopped"), "{status:?}");
}

#[test]
fn a_deleted_accounts_entries_leave_the_recorder() {
    let recorder = FakeEndpoint::new();
    let memory = bank(&recorder);
    trade(&memory);
    memory.settle().unwrap();
    let delete =
        RewriteRequest { id: "d1".into(), rewrite: DELETE_REWRITE.into(), input: json!(null) };
    let answer = memory.rewrite(&account("bob.1"), &delete).unwrap();
    assert!(matches!(answer, RewriteResponse::Done { .. }), "{answer:?}");
    memory.settle().unwrap();
    assert_eq!(recorder.held("Account/bob.1"), Vec::<u64>::new());
    assert_eq!(recorder.held("Account/ann.1"), all_of(&memory, "ann.1"));
}

#[test]
fn without_a_writer_memory_keeps_the_feed_itself() {
    let memory = Memory::new(bank_domain::model());
    memory.migrate(LEDGER.name(), MIGRATIONS).unwrap();
    trade(&memory);
    memory.settle().unwrap();
    let kept: Vec<(String, u64)> = memory
        .sink(Feed::NAME)
        .into_iter()
        .filter(|entry| entry.stream.id == "ann.1")
        .map(|entry| (entry.kind, entry.seq))
        .collect();
    // Opened, the welcome bonus (settled before the deposits), two deposits, the transfer.
    let kinds = ["Opened", "Deposited", "Deposited", "Deposited", "TransferredOut"];
    let expected: Vec<(String, u64)> =
        kinds.iter().zip(1..).map(|(k, s)| (k.to_string(), s)).collect();
    assert_eq!(kept, expected);
}
