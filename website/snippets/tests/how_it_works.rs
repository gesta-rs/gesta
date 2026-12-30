//! The "How it works" pages' code: each guarantee the pages state, as a test of the bank (or, for
//! the IaC engine, of a one-resource stack) that fails if the guarantee does not hold.

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::rc::Rc;

use bank_domain::{LEDGER, MIGRATIONS, model};
use gesta_core::{Address, SendMeta, StoredEvent, StreamId, hlc};
use gesta_host::{CommandRequest, CommandResponse, HostError, MAX_TOKEN_LEN, Mark, Receipt, Token};
use gesta_iac::{
    Cx, Engine, MemoryStore, Observed, Owner, Prior, Provider, ProviderError, Providers, Resource,
    StageAddress, Status,
};
use gesta_memory::{Crash, Faults, JournalEntry, Limits, Memory};
use serde::{Deserialize, Serialize};
use serde_json::{Value as Json, json};

/// The bank in memory, its ledger database migrated.
fn bank() -> Memory {
    let memory = Memory::new(model());
    memory.migrate(LEDGER.name(), MIGRATIONS).unwrap();
    memory
}

fn request(command_id: &str, command: &str, payload: Json) -> CommandRequest {
    CommandRequest {
        command: command.into(),
        payload,
        meta: SendMeta {
            command_id: command_id.into(),
            correlation_id: command_id.into(),
            ..SendMeta::default()
        },
    }
}

fn account(id: &str) -> Address {
    Address::aggregate("Account", id)
}

fn summary(id: &str) -> Address {
    Address::view("AccountSummary", id)
}

fn accepted(response: CommandResponse) -> Receipt {
    match response {
        CommandResponse::Accepted { receipt } => receipt,
        other => panic!("expected a receipt, got {other:?}"),
    }
}

fn dead_letters(memory: &Memory) -> usize {
    memory.journal().iter().filter(|e| matches!(e, JournalEntry::DeadLettered { .. })).count()
}

// ---------------------------------------------------------------------------------------------
// Object protocol
// ---------------------------------------------------------------------------------------------

#[test]
fn every_object_has_one_name() {
    // ANCHOR: object-names
    let bank = model();
    assert_eq!(bank.object_name(&account("a-1")), "Bank.agg:Account/a-1");
    assert_eq!(bank.object_name(&summary("a-1")), "Bank.view:AccountSummary/a-1");
    assert_eq!(
        bank.object_name(&Address::policy("WelcomeBonus", "a-1")),
        "Bank.policy:WelcomeBonus/a-1"
    );
    // ANCHOR_END: object-names
}

#[test]
fn reading_an_object_never_creates_it() {
    let memory = bank();
    let untouched = memory.read(&account("nobody")).unwrap();
    assert_eq!(untouched.version, 0);
    assert_eq!(untouched.state, json!({ "owner": null, "balance": 0 }));
}

// ---------------------------------------------------------------------------------------------
// Commits and receipts
// ---------------------------------------------------------------------------------------------

#[test]
fn a_command_id_commits_once() {
    let memory = bank();
    // ANCHOR: receipts
    let open = request("open-a-1", "Open", json!({ "owner": "ann" }));
    let first = accepted(memory.send(&account("a-1"), &open).unwrap());
    assert_eq!((first.version, first.events, first.duplicate), (1, 1, false));

    // The same command again: the stored receipt, and nothing written.
    let again = accepted(memory.send(&account("a-1"), &open).unwrap());
    assert!(again.duplicate);
    assert_eq!(again, Receipt { duplicate: true, ..first });

    // The same id for a different command is refused.
    let other = request("open-a-1", "Open", json!({ "owner": "bob" }));
    assert_eq!(
        memory.send(&account("a-1"), &other).unwrap(),
        CommandResponse::CommandIdReused { command_id: "open-a-1".into() }
    );
    // ANCHOR_END: receipts

    // A rejection writes nothing, so resending it decides again.
    let zero = request("zero", "Deposit", json!({ "amount": 0 }));
    for _ in 0..2 {
        let response = memory.send(&account("a-1"), &zero).unwrap();
        assert!(matches!(response, CommandResponse::Rejected { .. }), "{response:?}");
    }
    assert_eq!(memory.read(&account("a-1")).unwrap().version, 1);
}

#[test]
fn receipts_outlive_the_retry_window() {
    // ANCHOR: retention
    let limits = Limits::default();
    // Retries 1 s, 2 s, 4 s, … 256 s after each failure: the last of 10 attempts is 511 s in.
    assert_eq!(limits.retry_window(), 511_000);
    // Receipts are kept 30 days, or the retry window and an hour if that is longer.
    assert_eq!(limits.retention(), 30 * 24 * 60 * 60 * 1_000);
    let short = Limits { receipt_retention: 1, ..limits };
    assert_eq!(short.retention(), 511_000 + 60 * 60 * 1_000);
    // ANCHOR_END: retention
}

#[test]
fn a_commit_that_is_too_large_writes_nothing() {
    let memory = bank();
    memory.set_limits(Limits { max_value_bytes: 1_000, ..Limits::default() }).unwrap();
    let open = request("open", "Open", json!({ "owner": "a".repeat(2_000) }));
    let error = memory.send(&account("a-1"), &open).unwrap_err();
    assert!(matches!(error, HostError::TooLarge { .. }), "{error:?}");
    assert_eq!(memory.read(&account("a-1")).unwrap().version, 0);
}

// ---------------------------------------------------------------------------------------------
// Outbox and delivery
// ---------------------------------------------------------------------------------------------

#[test]
fn every_effect_lands_once_through_faults() {
    // ANCHOR: effectively-once
    let memory = bank();
    // Fail 30% of deliveries, and lose the acknowledgement of 30% of those that succeed.
    memory.set_faults(Faults { fail_delivery: 0.3, lose_ack: 0.3, seed: 11, ..Faults::default() });
    memory.set_limits(Limits { max_attempts: 1_000, ..Limits::default() }).unwrap();
    for i in 0..5 {
        let open = request(&format!("open-{i}"), "Open", json!({ "owner": "ann" }));
        accepted(memory.send(&account(&format!("a-{i}")), &open).unwrap());
    }
    memory.settle().unwrap();

    for i in 0..5 {
        let id = format!("a-{i}");
        // The welcome bonus policy's deposit committed once: two events, not three.
        let events = memory.events(&StreamId::new("Account", &id)).unwrap();
        assert_eq!(events.len(), 2, "{id}");
        // The view applied each event once.
        let view = memory.read(&summary(&id)).unwrap();
        assert_eq!(view.state["balance"], 10, "{id}");
        assert_eq!(view.state["transactions"], 1, "{id}");
    }
    // The D1 projection applied each event once too.
    let rows = memory.query(LEDGER.name(), "SELECT SUM(balance) AS total FROM accounts", []);
    assert_eq!(rows.unwrap(), [json!({ "total": 50 })]);
    assert_eq!(dead_letters(&memory), 0);
    // ANCHOR_END: effectively-once
}

// ---------------------------------------------------------------------------------------------
// Crash safety
// ---------------------------------------------------------------------------------------------

/// What a run of [`archive_script`] leaves: the account's state and history, its summary, and
/// every key in the archive.
type Outcome = (Json, Vec<StoredEvent>, Json, Vec<String>);

/// An account opened and given 30 deposits, archived in segments of 10 events (keeping 5 in the
/// object), then one more deposit.
fn archive_script(memory: &Memory) -> Outcome {
    let limits =
        Limits { archive_keep: 5, segment_rows: 10, max_attempts: 1_000, ..Limits::default() };
    memory.set_limits(limits).unwrap();
    let open = request("open", "Open", json!({ "owner": "ann" }));
    accepted(memory.send(&account("a-1"), &open).unwrap());
    for n in 1..=31 {
        let deposit = request(&format!("d-{n}"), "Deposit", json!({ "amount": n }));
        accepted(memory.send(&account("a-1"), &deposit).unwrap());
        if n == 30 {
            memory.settle().unwrap();
        }
    }
    memory.settle().unwrap();
    (
        memory.read(&account("a-1")).unwrap().state,
        memory.events(&StreamId::new("Account", "a-1")).unwrap(),
        memory.read(&summary("a-1")).unwrap().state,
        memory.archive_keys(),
    )
}

#[test]
fn a_crash_at_any_archiving_step_converges() {
    // ANCHOR: crash-every-step
    let reference = bank();
    let expected = archive_script(&reference);
    let steps = reference.steps();
    for step in 0..steps {
        for crash in [Crash::Before, Crash::After] {
            let memory = bank();
            memory.crash_at(step, crash);
            // Same state, same history, same segments: nothing lost, doubled or leaked.
            assert_eq!(archive_script(&memory), expected, "crash {crash:?} step {step}");
            assert_eq!(dead_letters(&memory), 0);
        }
    }
    // ANCHOR_END: crash-every-step
    let balance = 10 + (1..=31).sum::<u64>();
    assert_eq!(expected.0, json!({ "owner": "ann", "balance": balance }));
    assert_eq!(expected.1.len(), 33);
    // The account's events, and the inboxes of `AccountSummary` and `OwnerBalance`: two each.
    assert_eq!(expected.3.len(), 6, "{:?}", expected.3);
    assert_eq!(dead_letters(&reference), 0);
    assert!(steps > 20, "{steps} steps");
}

// ---------------------------------------------------------------------------------------------
// Consistency tokens
// ---------------------------------------------------------------------------------------------

#[test]
fn a_token_names_the_view_keys_a_command_reached() {
    let memory = bank();
    // ANCHOR: token
    let open = request("open-a-1", "Open", json!({ "owner": "ann" }));
    let receipt = accepted(memory.send(&account("a-1"), &open).unwrap());
    assert!(receipt.token.starts_with("ct3."));

    let token = Token::decode(&receipt.token).unwrap();
    let marks: Vec<Mark> = token.marks().collect();
    let mark = |view: &str| Mark {
        view: view.into(),
        key: "a-1".into(),
        source: StreamId::new("Account", "a-1"),
        seq: 1,
    };
    assert_eq!(marks, [mark("AccountSummary"), mark("OwnerBalance")]);
    assert_eq!(token.hlc(), receipt.hlc);

    // A read after the token waits for that delivery, and no other.
    let read = memory.read_after(&summary("a-1"), &token).unwrap();
    assert!(read.caught_up);
    assert_eq!(read.snapshot.state["owner"], "ann");
    // ANCHOR_END: token
}

#[test]
fn tokens_are_capped() {
    let long = format!("ct2.{}", "A".repeat(MAX_TOKEN_LEN));
    assert!(Token::decode(&long).is_err());
    assert!(Token::decode("ct9.e30").is_err());
    assert_eq!(Token::decode("").unwrap(), Token::new());
}

// ---------------------------------------------------------------------------------------------
// Causal stamps
// ---------------------------------------------------------------------------------------------

#[test]
fn a_stamp_is_after_everything_it_saw() {
    // ANCHOR: hlc-next
    let now = 1_767_225_600_000; // ms since the Unix epoch
    // A quiet object: the stamp is the wall clock, with a zero counter.
    assert_eq!(hlc::next(now, 0, 0), now << 10);
    // A second stamp in the same millisecond counts up.
    let first = hlc::next(now, 0, 0);
    assert_eq!(hlc::next(now, first, 0), first + 1);
    // A cause stamped ahead of this clock: the effect follows it, not the clock.
    let cause = hlc::from_millis(now + 30_000);
    assert_eq!(hlc::next(now, first, cause), cause + 1);
    assert_eq!(hlc::millis(cause + 1), now + 30_000);
    // ANCHOR_END: hlc-next
}

#[test]
fn a_command_sent_after_a_receipt_is_stamped_after_it() {
    let memory = bank();
    // ANCHOR: stamp-order
    // a-1's clock runs 30 s ahead of a-2's.
    memory.set_skew(&account("a-1"), 30_000);
    memory.set_skew(&account("a-2"), -20_000);
    let open = request("open-a-1", "Open", json!({ "owner": "ann" }));
    let first = accepted(memory.send(&account("a-1"), &open).unwrap());

    // The client sends its next command with the first receipt's stamp.
    let mut next = request("open-a-2", "Open", json!({ "owner": "ann" }));
    next.meta.after = first.token;
    let second = accepted(memory.send(&account("a-2"), &next).unwrap());
    assert!(second.hlc > first.hlc);

    // A stamp more than a minute ahead of the object's wall clock is refused.
    memory.set_skew(&account("a-3"), -90_000);
    let mut late = request("open-a-3", "Open", json!({ "owner": "eve" }));
    late.meta.after = second.token;
    let error = memory.send(&account("a-3"), &late).unwrap_err();
    assert!(matches!(error, HostError::ClockDrift { .. }), "{error:?}");
    // ANCHOR_END: stamp-order

    // The policy's deposit, delivered to a-1, is stamped after the event that caused it.
    memory.settle().unwrap();
    let events = memory.events(&StreamId::new("Account", "a-1")).unwrap();
    assert!(events[1].meta.hlc > events[0].meta.hlc);
}

// ---------------------------------------------------------------------------------------------
// Archive
// ---------------------------------------------------------------------------------------------

#[test]
fn archived_history_reads_back_whole() {
    let memory = bank();
    // ANCHOR: archive
    memory.set_limits(Limits { archive_keep: 5, segment_rows: 10, ..Limits::default() }).unwrap();
    let open = request("open", "Open", json!({ "owner": "ann" }));
    accepted(memory.send(&account("a-1"), &open).unwrap());
    for n in 1..=30 {
        let deposit = request(&format!("d-{n}"), "Deposit", json!({ "amount": n }));
        accepted(memory.send(&account("a-1"), &deposit).unwrap());
    }
    memory.settle().unwrap();

    // 32 events (the welcome bonus is one): 1–10 and 11–20 are sealed in the archive, the
    // rest stay in the object.
    let sealed: Vec<(u64, u64)> =
        memory.segments(&account("a-1")).unwrap().iter().map(|s| (s.first, s.last)).collect();
    assert_eq!(sealed, [(1, 10), (11, 20)]);
    // The history reads back whole, archived segments first.
    let seqs: Vec<u64> =
        memory.events(&StreamId::new("Account", "a-1")).unwrap().iter().map(|e| e.seq).collect();
    assert_eq!(seqs, (1..=32).collect::<Vec<_>>());
    // ANCHOR_END: archive

    // Keys hide the object's name and sort in log order.
    let keys = memory.archive_keys();
    let events: Vec<&String> = keys.iter().filter(|k| k.contains("/events-")).collect();
    assert_eq!(events.len(), 2);
    let parts: Vec<&str> = events[0].split('/').collect();
    assert_eq!(parts[0], "Bank");
    assert_eq!(parts[1].len(), 32);
    assert_eq!(parts[2], "events-00000000000000000001-00000000000000000010.jsonl");
    assert!(keys.iter().any(|k| k.contains("/inbox-")), "{keys:?}");
}

// ---------------------------------------------------------------------------------------------
// The IaC engine
// ---------------------------------------------------------------------------------------------

/// A note in a fake cloud: one text, under a name.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
struct Note {
    text: String,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
struct NoteAttrs {
    name: String,
}

impl Resource for Note {
    const TYPE: &'static str = "Docs.Note";
    type Attrs = NoteAttrs;
}

/// The cloud's notes by name, and how many more answers to lose.
#[derive(Clone, Default)]
struct Notes {
    cloud: Rc<RefCell<BTreeMap<String, String>>>,
    lose_answers: Rc<RefCell<u32>>,
}

impl Provider<Note> for Notes {
    async fn read(
        &self,
        cx: &Cx,
        _: &Note,
        _: Option<&NoteAttrs>,
    ) -> Result<Observed<NoteAttrs>, ProviderError> {
        let name = cx.physical_name(63);
        Ok(match self.cloud.borrow().contains_key(&name) {
            true => Observed::Found { attrs: NoteAttrs { name }, owner: Owner::Ours },
            false => Observed::Gone,
        })
    }

    async fn reconcile(
        &self,
        cx: &Cx,
        news: &Note,
        _prior: Option<Prior<'_, Note>>,
    ) -> Result<NoteAttrs, ProviderError> {
        // Observe and ensure by the physical name, so a repeated call finds what an earlier one
        // made; then sync the text.
        let name = cx.physical_name(63);
        self.cloud.borrow_mut().insert(name.clone(), news.text.clone());
        let mut lose = self.lose_answers.borrow_mut();
        if *lose > 0 {
            *lose -= 1;
            return Err(ProviderError::new("the answer was lost"));
        }
        Ok(NoteAttrs { name })
    }

    async fn delete(&self, cx: &Cx, _: &Note, _: Option<&NoteAttrs>) -> Result<(), ProviderError> {
        self.cloud.borrow_mut().remove(&cx.physical_name(63));
        Ok(())
    }
}

#[tokio::test]
async fn an_interrupted_create_resumes_with_the_same_instance_id() {
    // ANCHOR: write-ahead
    let notes = Notes { lose_answers: Rc::new(RefCell::new(1)), ..Notes::default() };
    let engine = Engine::new(MemoryStore::new(), Providers::new().with(notes.clone()));
    let stage = StageAddress::in_default("docs", "dev").unwrap();
    let deploy = || async {
        let session = engine.open(&stage).await.unwrap();
        let mut stack = session.stack().await;
        stack.add("note", Note { text: "hello".into() });
        let plan = session.plan(&stack).await.unwrap();
        let report = session.apply(&plan).await.unwrap();
        (report.succeeded(), session.rows().await.unwrap())
    };

    // The note is made, but the answer is lost: the row written ahead of the call stays.
    let (succeeded, rows) = deploy().await;
    assert!(!succeeded);
    assert_eq!(rows[0].status, Status::Creating);
    let instance_id = rows[0].instance_id.clone();

    // The next run resumes the same copy, finds the note by its name, and records it.
    let (succeeded, rows) = deploy().await;
    assert!(succeeded);
    assert_eq!((rows[0].status, rows[0].instance_id.as_str()), (Status::Created, &*instance_id));
    assert_eq!(notes.cloud.borrow().len(), 1);
    // ANCHOR_END: write-ahead
}
