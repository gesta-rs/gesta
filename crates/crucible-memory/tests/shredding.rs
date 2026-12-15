//! Forgetting under every schedule and crash: stories that compare sealed values by what they
//! hold, the explorer racing a command against both kinds of forget, and crashes around every
//! key object call.

mod club;

use std::cell::Cell;

use club::*;
use crucible_core::{Address, Json, Sealed, StreamId, directory::Shape};
use crucible_host::{CommandResponse, HostError, Limits, RevealError, Revealed, SqlValue, reveal};
use crucible_memory::{Bounds, Crash, Explorer, Memory, Story, World};
use serde_json::json;

fn plain(text: &str) -> Sealed<String> {
    Sealed::own(text.to_string())
}

// ---------------------------------------------------------------------------------------------
// Stories
// ---------------------------------------------------------------------------------------------

#[test]
fn a_story_compares_sealed_values_by_what_they_hold() {
    Story::new(model())
        .when::<Member, Join>("m-1", join("Ada"))
        .then_reply(plain("Ada"))
        .then_events::<Member>(
            "m-1",
            [MemberEvent::Joined { name: plain("Ada"), nickname: "zed-visible".into() }],
        )
        .then_state::<Member>(
            "m-1",
            MemberState { name: Some(plain("Ada")), notes: 0, erased: false },
        )
        .then_view::<Roster>("m-1", RosterEntry { name: Some(plain("Ada")), notes: vec![] })
        .when::<Member, Note>("m-1", note_for("owner-1", "alpha"))
        .then_reply(())
        .then_events::<Member>(
            "m-1",
            [MemberEvent::Noted { text: Sealed::to("owner-1", "alpha".to_string()) }],
        )
        .then_view::<Roster>(
            "m-1",
            RosterEntry {
                name: Some(plain("Ada")),
                notes: vec![Sealed::to("owner-1", "alpha".to_string())],
            },
        );
}

#[test]
#[should_panic(expected = "then_events")]
fn a_story_expecting_other_plaintext_fails() {
    Story::new(model())
        .when::<Member, Join>("m-1", join("Ada"))
        .then_reply(plain("Ada"))
        .then_events::<Member>(
            "m-1",
            [MemberEvent::Joined { name: plain("Bob"), nickname: "zed-visible".into() }],
        );
}

#[test]
#[should_panic(expected = "then_events")]
fn a_story_expecting_another_subject_fails() {
    Story::new(model())
        .given_command::<Member, Join>("m-1", join("Ada"))
        .when::<Member, Note>("m-1", note_for("owner-1", "alpha"))
        .then_reply(())
        .then_events::<Member>(
            "m-1",
            [MemberEvent::Noted { text: Sealed::to("owner-2", "alpha".to_string()) }],
        );
}

#[test]
fn a_story_forgets_a_subject_and_its_values_read_as_forgotten() {
    Story::new(model())
        .given_command::<Member, Join>("m-1", join("Ada"))
        .given_command::<Member, Note>("m-1", note_for("owner-1", "alpha"))
        .forget("owner-1")
        .when::<Member, Note>("m-1", note_for("owner-2", "beta"))
        .then_reply(())
        .then_events::<Member>(
            "m-1",
            [MemberEvent::Noted { text: Sealed::to("owner-2", "beta".to_string()) }],
        )
        .then_view::<Roster>(
            "m-1",
            RosterEntry {
                name: Some(plain("Ada")),
                notes: vec![
                    Sealed::forgotten("owner-1"),
                    Sealed::to("owner-2", "beta".to_string()),
                ],
            },
        )
        .then_forgotten("owner-1");
}

#[test]
fn a_story_sees_forget_self_in_the_commit_that_records_it() {
    Story::new(model())
        .given_command::<Member, Join>("m-1", join("Ada"))
        .when::<Member, Erase>("m-1", Erase { reason: Some(plain("moved away")), refuse: false })
        .then_reply(())
        .then_events::<Member>(
            "m-1",
            [MemberEvent::Erased { reason: Some(Sealed::forgotten_own()) }],
        )
        .then_state::<Member>(
            "m-1",
            MemberState { name: Some(Sealed::forgotten_own()), notes: 0, erased: true },
        );
}

#[test]
fn a_story_sees_a_policy_forget_a_named_subject() {
    Story::new(model())
        .given_command::<Member, Join>("m-1", join("Ada"))
        .when::<Member, Leave>("m-2", Leave { owner: "owner-1".into() })
        .then_reply(())
        .then_events::<Member>("m-2", [MemberEvent::Left { owner: "owner-1".into() }])
        .then_forgotten("owner-1");
}

#[test]
#[should_panic(expected = "then_forgotten")]
fn a_story_expecting_a_forget_that_never_happened_fails() {
    Story::new(model())
        .when::<Member, Join>("m-1", join("Ada"))
        .then_reply(plain("Ada"))
        .then_events::<Member>(
            "m-1",
            [MemberEvent::Joined { name: plain("Ada"), nickname: "zed-visible".into() }],
        )
        .then_forgotten("owner-1");
}

// ---------------------------------------------------------------------------------------------
// The explorer
// ---------------------------------------------------------------------------------------------

/// Every sealed value member `id`'s events hold.
fn sealed_values(memory: &Memory, id: &str) -> Vec<Json> {
    let events = memory.events(&StreamId::new("Member", id)).map_err(|e| e.to_string());
    events.unwrap_or_default().iter().flat_map(|event| reveal::sentinels(&event.payload)).collect()
}

/// Once `subject` is forgotten, no value sealed under it in member `id`'s events opens.
fn nothing_opens_once_forgotten(
    subject: &'static str,
    id: &'static str,
) -> impl Fn(&Memory) -> Result<(), String> {
    move |memory| {
        if !memory.forgotten(subject).map_err(|e| e.to_string())? {
            return Ok(());
        }
        let to = format!("s:{subject}");
        let values: Vec<Json> = sealed_values(memory, id)
            .into_iter()
            .filter(|value| value["$crucible:sealed"]["to"] == to.as_str())
            .collect();
        let answers = memory.reveal(&values).map_err(|e| e.to_string())?;
        match answers.iter().find(|answer| !matches!(answer, Ok(Revealed::Forgotten))) {
            Some(answer) => {
                Err(format!("{subject} is forgotten, and a reveal answered {answer:?}"))
            }
            None => Ok(()),
        }
    }
}

/// What every schedule of a race must agree on: the subject is forgotten, nothing sealed under
/// it opens, and the member's own subject is untouched. Whether the racing command committed is
/// the one thing that may differ.
fn race_outcome(memory: &Memory) -> Result<Json, String> {
    let answers = memory.reveal(&sealed_values(memory, "m-1")).map_err(|e| e.to_string())?;
    let opened: Vec<String> = answers
        .iter()
        .filter_map(|answer| match answer {
            Ok(Revealed::Value(value)) => Some(value.to_string()),
            _ => None,
        })
        .collect();
    let forgotten = memory.forgotten("owner-1").map_err(|e| e.to_string())?;
    Ok(json!({ "owner-1 forgotten": forgotten, "values that open": opened }))
}

/// The `Roster` view merges, so each schedule's first backfill run walks the `Member`
/// directory: 273 nodes by default. These searches are not about the walk, so the directory is
/// its root alone.
fn one_directory_node(key_cache: u64) -> Limits {
    Limits { directory: Shape { depth: 0, leaf: 256 }, key_cache, ..Limits::default() }
}

fn note_request(command_id: &str, owner: &str, text: &str) -> crucible_host::CommandRequest {
    request(command_id, &note_for(owner, text))
}

/// Settled before the schedule starts: a member whose own subject the races leave alone.
fn joined(world: &World<'_>) {
    accepted(send(world.memory(), "m-1", "c-1", &join("Ada")));
    world.memory().settle().unwrap();
}

/// What the searches below may deviate by: crashes multiply the schedules many times over, so
/// they come from `EXPLORE_CRASHES`.
fn bounds(deviations: usize) -> Bounds {
    Bounds { deviations, faults: 1, crashes: 0, ..Bounds::default() }.with_env()
}

#[test]
fn a_command_racing_a_policys_forget_is_refused_or_seals_a_value_that_never_opens() {
    let (refused, sealed) = (Cell::new(0), Cell::new(0));
    let explorer = Explorer::new(model())
        .limits(one_directory_node(0))
        .bounds(bounds(2))
        .invariant(nothing_opens_once_forgotten("owner-1", "m-1"))
        .fingerprint(race_outcome);
    let explored = explorer
        .explore(|world: &World<'_>| {
            joined(world);
            // A policy forgets owner-1: its delivery to the key object is a step of its own.
            accepted(
                world.send(&member("m-2"), &request("c-2", &Leave { owner: "owner-1".into() })),
            );
            let note = note_request("c-3", "owner-1", "alpha");
            let keys = world.fetch_keys(&member("m-1"), &note.payload);
            // Nothing ran between the fetch and this read.
            let forgotten_at_fetch = world.memory().forgotten("owner-1").unwrap();
            match keys {
                Err(HostError::Forgotten { subject }) => {
                    assert!(forgotten_at_fetch, "refused before the forget was applied");
                    assert_eq!(subject, "s:owner-1");
                    refused.set(refused.get() + 1);
                }
                Ok(keys) => {
                    assert!(!forgotten_at_fetch, "a fetch after the forget was given a key");
                    accepted(world.send_with_keys(&member("m-1"), &note, &keys));
                    sealed.set(sealed.get() + 1);
                }
                Err(other) => panic!("the fetch failed: {other}"),
            }
        })
        .unwrap();
    eprintln!("{explored}: {} refused, {} sealed", refused.get(), sealed.get());
    assert!(refused.get() > 0 && sealed.get() > 0, "both sides of the race are reached");
}

#[test]
fn a_client_forget_between_a_fetch_and_its_commit_leaves_a_value_that_never_opens() {
    let explorer = Explorer::new(model())
        .limits(one_directory_node(Limits::default().key_cache))
        .bounds(bounds(1))
        .invariant(nothing_opens_once_forgotten("owner-1", "m-1"))
        .fingerprint(race_outcome);
    let explored = explorer
        .explore(|world: &World<'_>| {
            joined(world);
            let note = note_request("c-2", "owner-1", "alpha");
            let keys = world.fetch_keys(&member("m-1"), &note.payload).unwrap();
            world.forget("owner-1").unwrap();
            accepted(world.send_with_keys(&member("m-1"), &note, &keys));
            let alpha = sealed_values(world.memory(), "m-1").pop().unwrap();
            assert_eq!(world.reveal(&[alpha]).unwrap(), [Ok(Revealed::Forgotten)]);
            // Within the cache's window a later command still seals; its value never opens.
            accepted(world.send(&member("m-1"), &note_request("c-3", "owner-1", "beta")));
        })
        .unwrap();
    eprintln!("{explored}");
}

// ---------------------------------------------------------------------------------------------
// Crashes
// ---------------------------------------------------------------------------------------------

/// A client call retried, as a client honouring a 503 does, while a key object's isolate dies.
fn retried<T>(call: impl Fn() -> Result<T, HostError>) -> Result<T, HostError> {
    for _ in 0..3 {
        match call() {
            Err(HostError::VaultUnavailable(_)) => {}
            result => return result,
        }
    }
    call()
}

/// Make a key, seal under it, forget it, and try again: what the key object and the member
/// hold afterwards.
fn key_script(memory: &Memory) -> Json {
    memory.set_limits(one_directory_node(0)).unwrap();
    accepted(retried(|| send(memory, "m-1", "c-1", &join("Ada"))));
    accepted(retried(|| send(memory, "m-1", "c-2", &note_for("owner-1", "alpha"))));
    retried(|| memory.forget("owner-1")).unwrap();
    let refused = retried(|| send(memory, "m-1", "c-3", &note_for("owner-1", "beta")));
    assert!(matches!(refused, Err(HostError::Forgotten { .. })), "{refused:?}");
    memory.settle().unwrap();
    let keys = key_rows(memory, "owner-1");
    let held: Vec<Json> = keys
        .iter()
        .map(|row| {
            json!({
                "subject": format!("{:?}", row[0]),
                "has key": row[1] != SqlValue::Null,
                "forgotten": row[3] != SqlValue::Null,
            })
        })
        .collect();
    let answers = memory.reveal(&sealed_values(memory, "m-1")).unwrap();
    json!({ "keys": held, "answers": format!("{answers:?}") })
}

#[test]
fn crashing_around_every_key_object_call_converges() {
    let baseline = Memory::new(model());
    let expected = key_script(&baseline);
    let steps = baseline.steps();
    eprintln!("{steps} steps");
    assert!(steps >= 3, "the fetch, the forget and the refused fetch are steps: {steps}");
    for step in 0..steps {
        for crash in [Crash::Before, Crash::After] {
            let memory = Memory::new(model());
            memory.crash_at(step, crash);
            assert_eq!(key_script(&memory), expected, "crash {crash:?} at step {step}");
        }
    }
}

#[test]
fn a_forget_self_whose_commit_fails_forgets_nothing() {
    let memory = Memory::new(model());
    memory.set_limits(Limits { max_value_bytes: 4_096, ..Limits::default() }).unwrap();
    accepted(send(&memory, "m-1", "c-1", &join("Ada")));
    let reason = Some(plain(&"x".repeat(8_000)));
    let failed = send(&memory, "m-1", "c-2", &Erase { reason, refuse: false });
    assert!(matches!(failed, Err(HostError::TooLarge { .. })), "{failed:?}");
    let keys = rows(&memory, "m-1", "SELECT root, wrapped, forgotten_at FROM crucible_keys");
    assert_eq!(keys.len(), 1);
    assert!(keys[0][1] != SqlValue::Null && keys[0][2] == SqlValue::Null, "{keys:?}");
    let name = sealed_values(&memory, "m-1").remove(0);
    assert_eq!(memory.reveal(&[name]).unwrap(), [Ok(Revealed::Value(json!("Ada")))]);
    // The erase then goes through, and takes the key with it.
    accepted(send(&memory, "m-1", "c-3", &Erase { reason: None, refuse: false }));
    let _: Result<Revealed<Json>, RevealError> = Ok(Revealed::Forgotten);
    let _: Option<Address> = None;
    let _ = CommandResponse::Rejected { rejection: Json::Null };
}
