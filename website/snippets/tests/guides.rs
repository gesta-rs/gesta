//! Code the Guides pages include: stories, the in-memory platform, faults and crashes, revisions
//! and upcasters, storage limits, and a client generic over `Domain`.

use bank_domain::{
    ALERTS, Account, AccountEvent, AccountEvent::*, AccountState, AccountSummary, Alert, Balance,
    Deposit, LEDGER, MIGRATIONS, Open, Rejection, Summary, WELCOME_BONUS, Withdraw, model,
};
use gesta_core::bindings::{Binding, BlobStore};
use gesta_core::{
    Address, Effects, Envelope, Json, Model, Policy, PolicyOf, SendMeta, StoredEvent, StreamId,
};
use gesta_host::{
    CodecError, CommandRequest, CommandResponse, Domain, DomainExt, HostError, REFOLDING_RETRY,
    STORAGE_FULL_RETRY, Sent, Token,
};
use gesta_memory::{Crash, EPOCH, Faults, JournalEntry, Limits, Memory, Origin, Story};
use serde_json::json;

const DAY: u64 = 24 * 60 * 60 * 1_000;

fn opened(owner: &str) -> AccountEvent {
    Opened { owner: owner.into(), holder: None }
}

// ---- testing with stories ------------------------------------------------------------------

// ANCHOR: bank
fn bank() -> Story {
    Story::new(model()).with_database(LEDGER, MIGRATIONS)
}
// ANCHOR_END: bank

// ANCHOR: given-when-then
#[test]
fn a_deposit_reaches_the_account_and_its_summary() {
    bank()
        .given::<Account>("a-1", [opened("ann"), Deposited { amount: 100, note: None }])
        .when::<Account, Deposit>("a-1", Deposit { amount: 5, note: None })
        .then_reply(Balance { balance: 105 })
        .then_events::<Account>("a-1", [Deposited { amount: 5, note: None }])
        .then_state::<Account>(
            "a-1",
            AccountState { owner: Some("ann".into()), balance: 105, ..Default::default() },
        )
        .then_view::<AccountSummary>(
            "a-1",
            Summary { owner: Some("ann".into()), balance: 105, transactions: 2 },
        );
}
// ANCHOR_END: given-when-then

// ANCHOR: given-command
#[test]
fn history_made_by_a_command_runs_the_policies() {
    bank()
        // The welcome bonus policy reacts: the account opens with 10.
        .given_command::<Account, Open>("a-1", Open { owner: "ann".into(), holder: None })
        .when::<Account, Withdraw>("a-1", Withdraw { amount: WELCOME_BONUS })
        .then_reply(Balance { balance: 0 })
        .then_events::<Account>("a-1", [Withdrew { amount: WELCOME_BONUS }]);
}

#[test]
fn history_given_as_events_does_not() {
    bank()
        // No policy sees these events: no bonus.
        .given::<Account>("a-1", [opened("ann")])
        .when::<Account, Withdraw>("a-1", Withdraw { amount: WELCOME_BONUS })
        .then_rejected(Rejection::InsufficientFunds { balance: 0, requested: WELCOME_BONUS })
        .then_events::<Account>("a-1", []);
}
// ANCHOR_END: given-command

// ANCHOR: consequences
#[test]
fn opening_an_account_commits_the_bonus_and_projects_it() {
    bank()
        .when::<Account, Open>("a-1", Open { owner: "ann".into(), holder: None })
        .then_reply(())
        // `Opened` from the command, `Deposited` from the welcome bonus policy.
        .then_events::<Account>(
            "a-1",
            [opened("ann"), Deposited { amount: WELCOME_BONUS, note: None }],
        )
        .then_rows(
            LEDGER,
            "SELECT id, owner, balance FROM accounts",
            [json!({ "id": "a-1", "owner": "ann", "balance": WELCOME_BONUS })],
        );
}
// ANCHOR_END: consequences

// ANCHOR: enqueued
#[test]
fn a_large_withdrawal_enqueues_an_alert() {
    bank()
        .given::<Account>("a-1", [opened("ann"), Deposited { amount: 5_000, note: None }])
        .when::<Account, Withdraw>("a-1", Withdraw { amount: 2_000 })
        .then_reply(Balance { balance: 3_000 })
        .then_events::<Account>("a-1", [Withdrew { amount: 2_000 }])
        .then_enqueued(ALERTS, [Alert { account: "a-1".into(), amount: 2_000 }]);
}
// ANCHOR_END: enqueued

// ANCHOR: chained
#[test]
fn whens_chain() {
    bank()
        .given::<Account>("a-1", [opened("ann")])
        .when::<Account, Deposit>("a-1", Deposit { amount: 50, note: None })
        .then_reply(Balance { balance: 50 })
        .then_events::<Account>("a-1", [Deposited { amount: 50, note: None }])
        .when::<Account, Withdraw>("a-1", Withdraw { amount: 0 })
        .then_rejected(Rejection::InvalidAmount)
        .when::<Account, Withdraw>("a-1", Withdraw { amount: 20 })
        .then_reply(Balance { balance: 30 })
        .then_events::<Account>("a-1", [Withdrew { amount: 20 }]);
}
// ANCHOR_END: chained

// ANCHOR: command-ids
#[test]
fn a_resend_returns_the_receipt_and_a_reused_id_is_refused() {
    bank()
        .given::<Account>("a-1", [opened("ann")])
        .when_as::<Account, Deposit>("dep-1", "a-1", Deposit { amount: 50, note: None })
        .then_reply(Balance { balance: 50 })
        .then_events::<Account>("a-1", [Deposited { amount: 50, note: None }])
        // The same command again: the original receipt, nothing new committed.
        .when_as::<Account, Deposit>("dep-1", "a-1", Deposit { amount: 50, note: None })
        .then_duplicate()
        .then_reply(Balance { balance: 50 })
        // The same id for a different command: refused.
        .when_as::<Account, Deposit>("dep-1", "a-1", Deposit { amount: 70, note: None })
        .then_command_id_reused();
}
// ANCHOR_END: command-ids

// ANCHOR: round-ups
/// Saves the change from each withdrawal (up to the next 10) in the account's savings account,
/// `{id}-savings`.
struct RoundUps;

impl Policy for RoundUps {
    const NAME: &'static str = "RoundUps";
}

impl PolicyOf<Account> for RoundUps {
    fn react(envelope: &Envelope<AccountEvent>, effects: &mut Effects) {
        if let Withdrew { amount } = envelope.event
            && amount % 10 != 0
        {
            let savings = format!("{}-savings", envelope.stream.id);
            effects.send::<Account, Deposit>(
                &savings,
                Deposit { amount: 10 - amount % 10, note: None },
            );
        }
    }
}
// ANCHOR_END: round-ups

fn with_round_ups() -> Model {
    Model::builder("Bank")
        .aggregate::<Account>(Account::handles_all)
        .policy::<RoundUps>(|p| p.of::<Account>().sends::<Account, Deposit>())
        .build()
        .unwrap()
}

// ANCHOR: rejected-by
#[test]
fn a_round_up_to_a_missing_savings_account_is_rejected() {
    Story::new(with_round_ups())
        .given::<Account>("a-1", [opened("ann"), Deposited { amount: 100, note: None }])
        .when::<Account, Withdraw>("a-1", Withdraw { amount: 7 })
        .then_reply(Balance { balance: 93 })
        .then_events::<Account>("a-1", [Withdrew { amount: 7 }])
        .then_rejected_by::<Account, Deposit>("a-1-savings", Rejection::NotOpen);
}
// ANCHOR_END: rejected-by

#[test]
fn a_round_up_reaches_an_open_savings_account() {
    Story::new(with_round_ups())
        .given::<Account>("a-1", [opened("ann"), Deposited { amount: 100, note: None }])
        .given::<Account>("a-1-savings", [opened("ann")])
        .when::<Account, Withdraw>("a-1", Withdraw { amount: 7 })
        .then_reply(Balance { balance: 93 })
        .then_events::<Account>("a-1", [Withdrew { amount: 7 }])
        .then_events::<Account>("a-1-savings", [Deposited { amount: 3, note: None }]);
}

// ANCHOR: unasserted
#[test]
#[should_panic(expected = "unasserted outcomes")]
fn an_unasserted_bonus_fails_the_story() {
    bank().when::<Account, Open>("a-1", Open { owner: "ann".into(), holder: None }).then_reply(());
}
// ANCHOR_END: unasserted

/// The message the Testing with stories page quotes.
#[test]
#[should_panic(expected = "story: unasserted outcomes:\n  - Account/a-1 committed \
                           [{\"owner\":\"ann\",\"type\":\"Opened\"}, \
                           {\"amount\":10,\"type\":\"Deposited\"}] \
                           (assert them with then_events)")]
fn the_unasserted_message_lists_the_events() {
    bank().when::<Account, Open>("a-1", Open { owner: "ann".into(), holder: None }).then_reply(());
}

// ANCHOR: dead-letter
#[test]
#[should_panic(expected = "dead-lettered a message to")]
fn a_dead_letter_always_fails_the_story() {
    // No `with_database`: the Accounts projection has no table to write to.
    Story::new(model())
        .when::<Account, Open>("a-1", Open { owner: "ann".into(), holder: None })
        .then_reply(())
        .then_events::<Account>(
            "a-1",
            [opened("ann"), Deposited { amount: WELCOME_BONUS, note: None }],
        );
}
// ANCHOR_END: dead-letter

// ANCHOR: clock
#[test]
fn stories_run_on_a_virtual_clock() {
    let then = bank()
        .at(EPOCH + 3 * DAY)
        .when::<Account, Open>("a-1", Open { owner: "ann".into(), holder: None })
        .then_reply(())
        .then_events::<Account>(
            "a-1",
            [opened("ann"), Deposited { amount: WELCOME_BONUS, note: None }],
        )
        .then_rows(
            LEDGER,
            "SELECT id, opened_at FROM accounts",
            [json!({ "id": "a-1", "opened_at": EPOCH + 3 * DAY })],
        );
    // Receipts are kept for 30 days. After that, the same command is decided again.
    then.memory().advance(31 * DAY);
    then.memory().settle().unwrap();
    then.when_as::<Account, Deposit>("dep-1", "a-1", Deposit { amount: 5, note: None })
        .then_reply(Balance { balance: 15 })
        .then_events::<Account>("a-1", [Deposited { amount: 5, note: None }]);
}
// ANCHOR_END: clock

// ANCHOR: memory
#[test]
fn the_platform_underneath_a_story() {
    let memory = Memory::new(model());
    memory.migrate(LEDGER.name(), MIGRATIONS).unwrap();

    let open = CommandRequest {
        command: "Open".into(),
        payload: json!({ "owner": "ann" }),
        meta: SendMeta {
            command_id: "open-1".into(),
            correlation_id: "open-1".into(),
            ..SendMeta::default()
        },
    };
    let account = Address::aggregate("Account", "a-1");
    let CommandResponse::Accepted { receipt } = memory.send(&account, &open).unwrap() else {
        panic!("the account should open");
    };
    assert_eq!((receipt.version, receipt.events), (1, 1));

    // `Opened` waits in the outbox for the view, the three policies, the projection and the
    // `Feed` handler, beside the account's listing in the backfill directory.
    assert_eq!(memory.pending().unwrap(), 7);
    let settled = memory.settle().unwrap();
    assert!(settled.delivered > 0);
    assert_eq!(memory.read(&account).unwrap().state, json!({ "owner": "ann", "balance": 10 }));
    let summary = memory.read(&Address::view("AccountSummary", "a-1")).unwrap();
    assert_eq!(summary.state["balance"], json!(10));

    // The journal: everything observable, in order.
    let bonus = memory.journal().into_iter().find_map(|entry| match entry {
        JournalEntry::Committed { events, origin, .. } if events[0].kind == "Deposited" => {
            Some(origin)
        }
        _ => None,
    });
    assert_eq!(bonus, Some(Origin::Delivery { from: "Bank.policy:WelcomeBonus/a-1".into() }));
}
// ANCHOR_END: memory

// ---- chaos ---------------------------------------------------------------------------------

// ANCHOR: faults
#[test]
fn the_bonus_is_paid_once_under_faults() {
    for seed in 1..=10 {
        bank()
            .with_faults(Faults { seed, fail_delivery: 0.3, lose_ack: 0.4, ..Faults::default() })
            // Faulty deliveries use attempts; leave plenty before a dead letter.
            .with_limits(Limits { max_attempts: 100, ..Limits::default() })
            .when::<Account, Open>("a-1", Open { owner: "ann".into(), holder: None })
            .then_reply(())
            .then_events::<Account>(
                "a-1",
                [opened("ann"), Deposited { amount: WELCOME_BONUS, note: None }],
            )
            .then_view::<AccountSummary>(
                "a-1",
                Summary { owner: Some("ann".into()), balance: WELCOME_BONUS, transactions: 1 },
            )
            .then_rows(
                LEDGER,
                "SELECT balance, transactions FROM accounts",
                [json!({ "balance": WELCOME_BONUS, "transactions": 1 })],
            );
    }
}
// ANCHOR_END: faults

// ANCHOR: queue-duplicates
#[test]
fn a_queue_may_receive_a_message_more_than_once() {
    let mut duplicated = 0;
    for seed in 1..=10 {
        let then = bank()
            .with_faults(Faults { seed, fail_delivery: 0.3, lose_ack: 0.4, ..Faults::default() })
            .with_limits(Limits { max_attempts: 100, ..Limits::default() })
            .given::<Account>("a-1", [opened("ann"), Deposited { amount: 5_000, note: None }])
            .when::<Account, Withdraw>("a-1", Withdraw { amount: 2_000 })
            .then_reply(Balance { balance: 3_000 })
            .then_events::<Account>("a-1", [Withdrew { amount: 2_000 }])
            // Asserted once: copies carry the same message id.
            .then_enqueued(ALERTS, [Alert { account: "a-1".into(), amount: 2_000 }]);
        let received = then.memory().queue("ALERTS");
        if received.len() > 1 {
            duplicated += 1;
        }
        assert!(received.iter().all(|m| m.id == received[0].id));
    }
    assert!(duplicated > 0, "no seed lost an acknowledgement");
}
// ANCHOR_END: queue-duplicates

// ---- upgrading state -----------------------------------------------------------------------

mod game {
    use gesta_core::{Command, Event, Json};
    use serde::{Deserialize, Serialize};

    // ANCHOR: upcaster
    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Event)]
    #[serde(tag = "type")]
    pub enum PlayerEvent {
        /// Revision 1 stored `points` as `score`.
        #[event(rev = 2, upcast = [scored_v1])]
        Scored { points: u64 },
    }

    fn scored_v1(mut payload: Json) -> Result<Json, String> {
        let score = payload.get("score").cloned().ok_or("no score")?;
        payload["points"] = score;
        Ok(payload)
    }
    // ANCHOR_END: upcaster

    #[derive(Debug, Clone, Serialize, Deserialize, Command)]
    #[command(reply = u64)]
    pub struct Score {
        pub points: u64,
    }
}

use game::{PlayerEvent, Score};

mod v1 {
    use super::game::{PlayerEvent, Score};
    use gesta_core::aggregate;

    // ANCHOR: player-v1
    pub struct Player;

    #[aggregate(state = u64, event = PlayerEvent)]
    impl Player {
        fn evolve(points: &mut u64, event: &PlayerEvent) {
            let PlayerEvent::Scored { points: scored } = event;
            *points += scored;
        }

        #[handles(reply = points)]
        fn score(_: &u64, command: &Score) -> Result<Vec<PlayerEvent>, ()> {
            Ok(vec![PlayerEvent::Scored { points: command.points }])
        }

        fn points(points: &u64, _: &[PlayerEvent]) -> u64 {
            *points
        }
    }
    // ANCHOR_END: player-v1
}

mod v2 {
    use super::game::{PlayerEvent, Score};
    use gesta_core::aggregate;
    use serde::{Deserialize, Serialize};

    // ANCHOR: player-v2
    #[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
    pub struct Record {
        pub points: u64,
        pub games: u32,
    }

    pub struct Player;

    #[aggregate(state = Record, event = PlayerEvent, state_rev = 2)]
    impl Player {
        fn evolve(record: &mut Record, event: &PlayerEvent) {
            let PlayerEvent::Scored { points } = event;
            record.points += points;
            record.games += 1;
        }

        #[handles(reply = points)]
        fn score(_: &Record, command: &Score) -> Result<Vec<PlayerEvent>, ()> {
            Ok(vec![PlayerEvent::Scored { points: command.points }])
        }

        fn points(record: &Record, _: &[PlayerEvent]) -> u64 {
            record.points
        }
    }
    // ANCHOR_END: player-v2
}

fn game_v1() -> Model {
    Model::builder("Game").aggregate::<v1::Player>(v1::Player::handles_all).build().unwrap()
}

fn game_v2() -> Model {
    Model::builder("Game").aggregate::<v2::Player>(v2::Player::handles_all).build().unwrap()
}

// ANCHOR: upgrade-story
#[test]
fn a_state_rev_bump_refolds_the_state_from_history() {
    Story::new(game_v1())
        .given_command::<v1::Player, Score>("p-1", Score { points: 3 })
        .given_command::<v1::Player, Score>("p-1", Score { points: 4 })
        .upgrade(game_v2())
        .when::<v2::Player, Score>("p-1", Score { points: 5 })
        .then_reply(12)
        .then_events::<v2::Player>("p-1", [PlayerEvent::Scored { points: 5 }])
        .then_state::<v2::Player>("p-1", v2::Record { points: 12, games: 3 });
}
// ANCHOR_END: upgrade-story

// ANCHOR: upcast-story
#[test]
fn events_stored_at_an_older_rev_are_upcast_when_read() {
    Story::new(game_v2())
        .given_stored::<v2::Player>("p-1", "Scored", 1, json!({ "type": "Scored", "score": 3 }))
        .when::<v2::Player, Score>("p-1", Score { points: 4 })
        .then_reply(7)
        .then_events::<v2::Player>("p-1", [PlayerEvent::Scored { points: 4 }]);
}
// ANCHOR_END: upcast-story

fn score(id: &str, points: u64) -> CommandRequest {
    CommandRequest {
        command: "Score".into(),
        payload: json!({ "points": points }),
        meta: SendMeta { command_id: id.into(), correlation_id: id.into(), ..SendMeta::default() },
    }
}

// ANCHOR: background-refold
#[test]
fn a_long_history_refolds_in_the_background() {
    let memory = Memory::new(game_v1());
    memory.set_limits(Limits { segment_rows: 10, ..Limits::default() }).unwrap();
    let player = Address::aggregate("Player", "p-1");
    for n in 1..=25 {
        memory.send(&player, &score(&format!("s-{n}"), 1)).unwrap();
    }

    // 25 events is more than a page (`segment_rows`): too many to refold within a request.
    memory.upgrade(game_v2());
    let refused = memory.send(&player, &score("s-26", 1)).unwrap_err();
    assert_eq!(refused, HostError::Refolding { through: 0, of: 25 });
    assert_eq!(refused.to_string(), "refolding state: 0 of 25 folded");
    assert_eq!(refused.defer(), Some(REFOLDING_RETRY));
    assert!(matches!(memory.read(&player), Err(HostError::Refolding { .. })));

    // The refold runs on the object's alarm, a few pages at a time.
    memory.settle().unwrap();
    assert_eq!(memory.read(&player).unwrap().state, json!({ "points": 25, "games": 25 }));
    memory.send(&player, &score("s-26", 1)).unwrap();
}
// ANCHOR_END: background-refold

// ---- storage at scale ----------------------------------------------------------------------

const ARCHIVE: Binding<BlobStore> = Binding::new("ARCHIVE");

fn game(archive: bool) -> Model {
    let builder = Model::builder("Game");
    let builder = if archive { builder.archive(ARCHIVE) } else { builder };
    builder.aggregate::<v1::Player>(v1::Player::handles_all).build().unwrap()
}

// ANCHOR: storage-full
#[test]
fn an_object_at_its_budget_refuses_writes() {
    let memory = Memory::new(game(false));
    let player = Address::aggregate("Player", "p-1");
    memory.send(&player, &score("s-0", 1)).unwrap();
    let budget = memory.storage(&player).unwrap() + 100_000;
    memory.set_limits(Limits { storage_budget: budget, ..Limits::default() }).unwrap();

    let full =
        (1..10_000).find_map(|n| memory.send(&player, &score(&format!("s-{n}"), 1)).err()).unwrap();
    assert!(matches!(full, HostError::StorageFull { .. }), "{full}");
    assert_eq!(full.defer(), Some(STORAGE_FULL_RETRY));
    // Reads carry on.
    assert!(memory.read(&player).is_ok());
}
// ANCHOR_END: storage-full

// ANCHOR: archive
#[test]
fn archiving_keeps_an_object_small_and_its_history_whole() {
    let memory = Memory::new(game(true));
    memory.set_limits(Limits { archive_keep: 5, segment_rows: 10, ..Limits::default() }).unwrap();
    let player = Address::aggregate("Player", "p-1");
    for n in 1..=57 {
        memory.send(&player, &score(&format!("s-{n}"), n)).unwrap();
    }
    memory.settle().unwrap();

    // Events 1–50 sealed in five segments of 10; 51–57 kept locally.
    let segments = memory.segments(&player).unwrap();
    let ranges: Vec<(u64, u64)> = segments.iter().map(|s| (s.first, s.last)).collect();
    assert_eq!(ranges, [(1, 10), (11, 20), (21, 30), (31, 40), (41, 50)]);
    // Reading the history reads the archive first: every event, once, in order.
    let history = memory.events(&StreamId::new("Player", "p-1")).unwrap();
    assert_eq!(history.len(), 57);
    assert!(history.iter().zip(1..).all(|(event, seq)| event.seq == seq));
}
// ANCHOR_END: archive

// ANCHOR: commit-cap
#[test]
fn a_commit_over_the_cap_is_refused_whole() {
    let memory = Memory::new(game(false));
    memory.set_limits(Limits { max_commit_bytes: 200_000, ..Limits::default() }).unwrap();
    let stream = StreamId::new("Player", "p-1");
    let events: Vec<Json> = vec![json!({ "type": "Scored", "points": 1 }); 5_000];
    let meta = SendMeta { command_id: "import".into(), ..SendMeta::default() };
    let refused = memory.record(&stream, &events, &meta).unwrap_err();
    assert!(matches!(&refused, HostError::TooLarge { what, .. } if what.ends_with("commit")));
    assert!(memory.events(&stream).unwrap().is_empty(), "nothing written");
}
// ANCHOR_END: commit-cap

// ANCHOR: crash-everywhere
/// Archive a player's history; return what a client can see, and what the archive holds.
fn archive_run(memory: &Memory) -> (Json, Vec<StoredEvent>, Vec<String>) {
    memory.set_limits(Limits { archive_keep: 5, segment_rows: 10, ..Limits::default() }).unwrap();
    let player = Address::aggregate("Player", "p-1");
    for n in 1..=30 {
        memory.send(&player, &score(&format!("s-{n}"), n)).unwrap();
    }
    memory.settle().unwrap();
    let events = memory.events(&StreamId::new("Player", "p-1")).unwrap();
    (memory.read(&player).unwrap().state, events, memory.archive_keys())
}

#[test]
fn a_crash_at_any_archive_step_converges() {
    let reference = Memory::new(game(true));
    let expected = archive_run(&reference);
    // Two segments archived, in 8 background steps of the player and 2 of its directory leaf
    // (each alarm plans archiving once): 20 crashed runs.
    assert_eq!((expected.2.len(), reference.steps()), (2, 10));
    for step in 0..reference.steps() {
        for crash in [Crash::Before, Crash::After] {
            let memory = Memory::new(game(true));
            memory.crash_at(step, crash);
            // Nothing lost, nothing written twice, no stray segment left in the archive.
            assert_eq!(archive_run(&memory), expected, "a crash {crash:?} step {step}");
        }
    }
}
// ANCHOR_END: crash-everywhere

#[test]
fn the_soft_mark_is_seventy_percent_of_the_budget() {
    let limits = Limits::default();
    assert_eq!(limits.storage_budget + limits.max_commit_bytes, 9_500_000_000);
    assert_eq!(limits.soft_mark(), 6_300_000_000);
}

// ---- clients -------------------------------------------------------------------------------

// ANCHOR: domain-deposit
/// Deposit into account `id`, then read its summary once the deposit has reached it. `None` if
/// the account refused.
async fn deposit_and_read<D: Domain>(
    bank: &D,
    id: &str,
    amount: u64,
    command_id: &str,
) -> Result<Option<Summary>, D::Error> {
    let deposit = Deposit { amount, note: None };
    let Sent::Accepted { receipt, .. } =
        bank.send::<Account, Deposit>(id, &deposit, command_id).await?
    else {
        return Ok(None);
    };
    let token = Token::decode(&receipt.token).map_err(|e| CodecError::Decode(e.to_string()))?;
    let summary = bank.view_after::<AccountSummary>(id, &token).await?;
    Ok(Some(summary.state))
}
// ANCHOR_END: domain-deposit

#[tokio::test]
async fn a_function_over_domain_runs_in_memory() {
    // ANCHOR: domain-in-memory
    let bank = Memory::new(model());
    bank.migrate(LEDGER.name(), MIGRATIONS).unwrap();
    let open = Open { owner: "ann".into(), holder: None };
    DomainExt::send::<Account, Open>(&bank, "a-1", &open, "open-a-1").await.unwrap();
    bank.settle().unwrap();

    let summary = deposit_and_read(&bank, "a-1", 50, "dep-a-1").await.unwrap();
    assert_eq!(summary.map(|s| s.balance), Some(WELCOME_BONUS + 50));
    let refused = deposit_and_read(&bank, "b-1", 50, "dep-b-1").await.unwrap();
    assert_eq!(refused, None);
    // ANCHOR_END: domain-in-memory
}

// ---- writing a handler ------------------------------------------------------------------------

mod handler {
    use std::{cell::RefCell, collections::BTreeMap, rc::Rc};

    use bank_domain::{
        Account, AccountEvent, BringForward, Deposit, LEDGER, MIGRATIONS, Open, feed,
    };
    use gesta_core::{Address, Command, Handler, Json, Model, Recalled, SendMeta};
    use gesta_host::{
        CommandRequest, CommandResponse, DomainExt,
        compaction::{Discard, Recall},
        handlers::{Entry, HandlerOf, RecallHandlerOf, RewriteEntry, SinkError},
    };
    use gesta_memory::{FakeEndpoint, Faults, Memory};
    use serde_json::json;

    // ANCHOR: searchable
    /// Accounts in a search index: a handler projection the model declares.
    pub struct Searchable;

    impl Handler for Searchable {
        const NAME: &'static str = "Searchable";
    }

    fn model() -> Model {
        bank_domain::builder()
            .handler::<Searchable>(|h| h.of::<Account>().rewrites::<Account>().batch(50))
            .build()
            .unwrap_or_else(|errors| panic!("{errors:?}"))
    }
    // ANCHOR_END: searchable

    // ANCHOR: index-handler
    /// A search index that keeps one document per account, versioned by the `seq` of the last
    /// event it applied: an entry at or below the document's version was applied already, so a
    /// batch sent again changes nothing.
    #[derive(Clone, Default)]
    pub struct Index(Rc<RefCell<BTreeMap<String, (u64, Json)>>>);

    impl HandlerOf<Account> for Index {
        type For = Searchable;

        async fn write(&self, batch: &[Entry<AccountEvent>]) -> Result<(), SinkError> {
            let mut documents = self.0.borrow_mut();
            for entry in batch {
                let account = entry.envelope.stream.id.to_string();
                let (version, document) = documents.entry(account).or_insert((0, json!({})));
                if entry.envelope.seq <= *version {
                    continue;
                }
                match &entry.envelope.event {
                    AccountEvent::Opened { owner, .. } => document["owner"] = json!(owner),
                    AccountEvent::Deposited { amount, .. } => {
                        let balance = document["balance"].as_u64().unwrap_or(0);
                        document["balance"] = json!(balance + amount);
                    }
                    _ => {}
                }
                *version = entry.envelope.seq;
            }
            Ok(())
        }

        async fn rewrite(&self, batch: &[RewriteEntry<AccountEvent>]) -> Result<(), SinkError> {
            // The bank rewrites only by deleting: a deleted account leaves the index.
            for entry in batch.iter().filter(|entry| entry.new.is_none()) {
                self.0.borrow_mut().remove(entry.old.stream.id.as_str());
            }
            Ok(())
        }
    }
    // ANCHOR_END: index-handler

    // ANCHOR: index-recall
    impl RecallHandlerOf<Account> for Index {
        async fn recall(&self, recall: &Recall<'_>) -> Result<(), SinkError> {
            if recall.what == Recalled::Delete {
                self.0.borrow_mut().remove(recall.stream.id.as_str());
            }
            Ok(())
        }
    }
    // ANCHOR_END: index-recall

    fn send(memory: &Memory, id: &str, command: &str, payload: Json) {
        let meta = SendMeta { command_id: format!("{command}-{id}"), ..SendMeta::default() };
        let request = CommandRequest { command: command.into(), payload, meta };
        let response = memory.send(&Address::aggregate("Account", id), &request).unwrap();
        assert!(matches!(response, CommandResponse::Accepted { .. }), "{response:?}");
    }

    // ANCHOR: index-story
    #[test]
    fn the_index_holds_each_account_once_whatever_deliveries_fail_or_lose_their_answer() {
        let index = Index::default();
        // The bank's own `Feed` needs a writer too, and its compaction a keeper: every declared
        // pair must have one.
        let handlers = feed(FakeEndpoint::new(), "https://feed.invalid/", None)
            .with_recall::<Account, _>(index.clone())
            .keeper::<BringForward, _>(Discard);
        let memory = Memory::new(model()).with_handlers(handlers).unwrap();
        memory.migrate(LEDGER.name(), MIGRATIONS).unwrap();
        memory.set_faults(Faults {
            fail_delivery: 0.3,
            lose_ack: 0.3,
            seed: 7,
            ..Faults::default()
        });

        send(&memory, "ann.1", Open::NAME, json!({ "owner": "ann" }));
        send(&memory, "ann.1", Deposit::NAME, json!({ "amount": 40 }));
        memory.settle().unwrap();

        let documents = index.0.borrow();
        let (version, document) = &documents["ann.1"];
        // Opened, the deposit, and the welcome bonus: each applied once.
        assert_eq!(*version, 3);
        assert_eq!(document, &json!({ "owner": "ann", "balance": 50 }));
    }
    // ANCHOR_END: index-story

    // ANCHOR: index-recall-story
    #[test]
    fn a_compacted_account_that_is_deleted_leaves_the_index() {
        let index = Index::default();
        let handlers = feed(FakeEndpoint::new(), "https://feed.invalid/", None)
            .with_recall::<Account, _>(index.clone())
            .keeper::<BringForward, _>(Discard);
        let memory = Memory::new(model()).with_handlers(handlers).unwrap();
        memory.migrate(LEDGER.name(), MIGRATIONS).unwrap();
        send(&memory, "ann.1", Open::NAME, json!({ "owner": "ann" }));
        memory.settle().unwrap();

        // The events the index was sent are gone from the account.
        let compact = DomainExt::compact::<BringForward>(&memory, "ann.1");
        pollster::block_on(compact).unwrap();
        memory.settle().unwrap();
        assert!(index.0.borrow().contains_key("ann.1"));

        let delete = memory.delete::<Account>("ann.1", "delete-1").no_wait();
        pollster::block_on(async { delete.await }).unwrap();
        memory.settle().unwrap();
        assert!(index.0.borrow().is_empty());
    }
    // ANCHOR_END: index-recall-story
}
