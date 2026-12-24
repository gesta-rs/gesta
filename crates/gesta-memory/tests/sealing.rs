//! Sealed values at ingress: what an aggregate stores, its own subject's key, the keyed
//! fingerprint of a resend, and the backstop that refuses plaintext anywhere else.

mod club;

use club::*;
use gesta_core::{Address, Json, Sealed, SendMeta, StreamId, sealed::SEALED};
use gesta_host::{CommandResponse, HostError, RevealError, Revealed, SqlValue};
use gesta_memory::{Faults, Memory};
use serde_json::json;

// ---------------------------------------------------------------------------------------------
// Sealing
// ---------------------------------------------------------------------------------------------

#[test]
fn a_sealed_command_stores_only_boxes_under_the_aggregates_own_subject() {
    let memory = Memory::new(model());
    accepted(send(&memory, "m-1", "c-1", &join("Ada Lovelace")));

    assert_eq!(memory.find("Ada Lovelace").unwrap(), Vec::<String>::new());
    // The scan sees what is stored in plain text, so the line above is not vacuous.
    assert!(!memory.find("zed-visible").unwrap().is_empty());

    let events = memory.events(&StreamId::new("Member", "m-1")).unwrap();
    let name = &events[0].payload["name"]["$gesta:sealed"];
    assert_eq!(name["to"], "o:Club.agg:Member/m-1");
    assert!(name["box"].as_str().unwrap().starts_with("v1."), "{name}");
    let state = memory.read(&member("m-1")).unwrap().state;
    assert_eq!(state["name"], events[0].payload["name"]);

    let keys = rows(&memory, "m-1", "SELECT subject, root, wrapped, forgotten_at FROM gesta_keys");
    assert_eq!(keys.len(), 1);
    assert_eq!(text(&keys[0][0]), "o:Club.agg:Member/m-1");
    assert_eq!(text(&keys[0][1]).len(), 16);
    assert!(text(&keys[0][2]).starts_with("v1."));
    assert_eq!(keys[0][3], SqlValue::Null);
}

#[test]
fn decide_sees_only_a_box_under_either_kind_of_subject() {
    let memory = Memory::new(model());
    accepted(send(&memory, "m-1", "c-1", &Peek { text: Sealed::own("alpha".into()) }));
    accepted(send(&memory, "m-1", "c-2", &Peek { text: Sealed::to("owner-1", "beta".into()) }));
    let events = memory.events(&StreamId::new("Member", "m-1")).unwrap();
    let saw: Vec<&Json> = events.iter().map(|event| &event.payload["saw_plain"]).collect();
    assert_eq!(saw, [&json!(false), &json!(false)]);
}

#[test]
fn every_later_command_seals_under_the_key_its_aggregate_made_first() {
    let memory = Memory::new(model());
    accepted(send(&memory, "m-1", "c-1", &join("Ada")));
    let before = rows(&memory, "m-1", "SELECT subject, root, wrapped FROM gesta_keys");
    accepted(send(&memory, "m-1", "c-2", &Note { text: Sealed::own("first".into()) }));
    accepted(send(&memory, "m-1", "c-3", &Note { text: Sealed::own("second".into()) }));
    assert_eq!(rows(&memory, "m-1", "SELECT subject, root, wrapped FROM gesta_keys"), before);
    assert_eq!(memory.find("first").unwrap(), Vec::<String>::new());
    // Each aggregate has a key of its own.
    accepted(send(&memory, "m-2", "c-4", &join("Bob")));
    let other = rows(&memory, "m-2", "SELECT subject, wrapped FROM gesta_keys");
    assert_eq!(text(&other[0][0]), "o:Club.agg:Member/m-2");
    assert_ne!(other[0][1], before[0][2]);
}

#[test]
fn an_invalid_token_is_refused_before_fetching_named_keys_even_in_the_explorer() {
    let issuer = Memory::new(model());
    let mut forged = request("c-1", &note_for("owner-1", "secret"));
    let mut token = accepted(send(&issuer, "source", "join", &join("Ada"))).token;
    let tag = token.rfind('.').unwrap() + 1;
    let replacement = if token.as_bytes()[tag] == b'A' { "B" } else { "A" };
    token.replace_range(tag..tag + 1, replacement);
    forged.meta.after = token;
    gesta_memory::Explorer::new(model())
        .explore(|world| {
            let memory = world.memory();
            let target = member("m-1");
            assert_eq!(memory.send(&target, &forged), Err(HostError::InvalidToken));
            assert_eq!(world.send(&target, &forged), Err(HostError::InvalidToken));
            let keys = gesta_host::SealKeys::default();
            assert_eq!(
                memory.send_with_keys(&target, &forged, &keys),
                Err(HostError::InvalidToken)
            );
            assert_eq!(world.send_with_keys(&target, &forged, &keys), Err(HostError::InvalidToken));
            assert!(memory.find("s:owner-1").unwrap().is_empty());
            assert!(memory.journal().is_empty());
        })
        .unwrap();
}

#[test]
fn a_rejected_command_creates_no_key() {
    let memory = Memory::new(model());
    let refused = send(&memory, "m-1", "c-1", &Note { text: Sealed::own("orphan".into()) });
    assert!(matches!(refused, Ok(CommandResponse::Rejected { .. })), "{refused:?}");
    let tables = memory.tables().unwrap();
    assert!(!tables["Club.agg:Member/m-1"].contains("gesta_keys"), "{tables:?}");
}

#[test]
fn history_recorded_with_plain_values_is_sealed_as_commands_are() {
    let memory = Memory::new(model());
    let joined = MemberEvent::Joined { name: Sealed::own("Grace".into()), nickname: "g".into() };
    let meta = SendMeta { command_id: "import-1".into(), ..SendMeta::default() };
    let stream = StreamId::new("Member", "m-1");
    memory.record(&stream, &[serde_json::to_value(&joined).unwrap()], &meta).unwrap();
    assert_eq!(memory.find("Grace").unwrap(), Vec::<String>::new());
    let events = memory.events(&StreamId::new("Member", "m-1")).unwrap();
    assert_eq!(events[0].payload["name"]["$gesta:sealed"]["to"], "o:Club.agg:Member/m-1");
}

// ---------------------------------------------------------------------------------------------
// Resends and fingerprints
// ---------------------------------------------------------------------------------------------

#[test]
fn a_resend_returns_its_receipt_and_other_plaintext_under_the_same_id_is_refused() {
    let memory = Memory::new(model());
    let first = accepted(send(&memory, "m-1", "c-1", &join("Ada")));
    let again = accepted(send(&memory, "m-1", "c-1", &join("Ada")));
    assert!(again.duplicate);
    assert_eq!((again.version, &again.reply), (first.version, &first.reply));
    let other = send(&memory, "m-1", "c-1", &join("Bob")).unwrap();
    assert!(matches!(other, CommandResponse::CommandIdReused { .. }), "{other:?}");
}

#[test]
fn a_receipts_fingerprint_is_keyed_so_it_cannot_confirm_a_guessed_value() {
    let memory = Memory::new(model());
    let command = join("Ada");
    accepted(send(&memory, "m-1", "c-1", &command));
    let stored = rows(&memory, "m-1", "SELECT fingerprint FROM gesta_receipts");
    let stored = text(&stored[0][0]).to_owned();
    let payload = serde_json::to_value(&command).unwrap();
    let context = gesta_core::Context::default();
    let unkeyed = gesta_core::fingerprint("Member", "Join", &payload, &context);
    assert_ne!(stored, unkeyed, "the fingerprint is the plaintext's unkeyed hash");
}

// ---------------------------------------------------------------------------------------------
// Refusals and the backstop
// ---------------------------------------------------------------------------------------------

#[test]
fn a_model_without_a_vault_refuses_plain_values_and_writes_nothing() {
    let memory = Memory::new(builder().build().unwrap());
    let refused = send(&memory, "m-1", "c-1", &join("Ada")).unwrap_err();
    assert_eq!(refused, HostError::NoVault);
    assert_eq!(refused.status(), 400);
    assert_eq!(memory.read(&member("m-1")).unwrap().version, 0);
}

#[test]
fn a_client_cannot_send_what_only_the_object_writes() {
    let memory = Memory::new(model());
    let forged = [
        json!({"$gesta:sealed": {"to": "o:Club.agg:Member/m-2", "plain": "Ada"}}),
        json!({"$gesta:sealed": {"to": "s:x", "forgotten": true}}),
        json!({"$gesta:sealed": {"to": "s:bad subject", "plain": "Ada"}}),
    ];
    for name in forged {
        let mut request = request("c-1", &join("x"));
        request.payload["name"] = name.clone();
        let refused = memory.send(&member("m-1"), &request).unwrap_err();
        assert_eq!(refused.status(), 400, "{name}: {refused}");
    }
    assert_eq!(memory.find("Ada").unwrap(), Vec::<String>::new());
}

#[test]
fn a_decide_that_builds_a_plain_value_is_refused_and_writes_nothing() {
    let memory = Memory::new(model());
    accepted(send(&memory, "m-1", "c-1", &join("Ada")));
    let refused = send(&memory, "m-1", "c-2", &Leak).unwrap_err();
    assert!(
        matches!(&refused, HostError::Unsealed { what } if what.contains("event")),
        "{refused}"
    );
    assert_eq!(refused.status(), 500);
    assert_eq!(memory.read(&member("m-1")).unwrap().version, 1);
    assert_eq!(memory.find("built by decide").unwrap(), Vec::<String>::new());
}

#[test]
fn json_holds_a_sealed_value_as_its_wire_form() {
    let value: Json = serde_json::to_value(Sealed::own("x".to_string())).unwrap();
    assert_eq!(value, json!({"$gesta:sealed": {"to": "own", "plain": "x"}}));
}

// ---------------------------------------------------------------------------------------------
// Named subjects and their key objects
// ---------------------------------------------------------------------------------------------

#[test]
fn a_named_subject_keeps_its_key_in_a_key_object_every_aggregate_shares() {
    let memory = Memory::new(model());
    accepted(send(&memory, "m-1", "c-1", &join("Ada")));
    accepted(send(&memory, "m-2", "c-2", &join("Bob")));
    accepted(send(&memory, "m-1", "c-3", &note_for("owner-1", "alpha")));
    accepted(send(&memory, "m-2", "c-4", &note_for("owner-1", "beta")));
    assert_eq!(memory.find("alpha").unwrap(), Vec::<String>::new());
    assert_eq!(memory.find("beta").unwrap(), Vec::<String>::new());

    let keys = key_rows(&memory, "owner-1");
    assert_eq!(keys.len(), 1);
    assert_eq!(text(&keys[0][0]), "s:owner-1");
    assert!(text(&keys[0][2]).starts_with("v1."));
    // The aggregates hold only their own subjects' keys.
    let own = rows(&memory, "m-1", "SELECT subject FROM gesta_keys");
    assert_eq!(own, vec![vec![SqlValue::Text("o:Club.agg:Member/m-1".into())]]);

    let events = memory.events(&StreamId::new("Member", "m-2")).unwrap();
    assert_eq!(events[1].payload["text"]["$gesta:sealed"]["to"], "s:owner-1");
}

#[test]
fn a_forgotten_subject_refuses_sealing_with_410_once_no_cache_holds_its_key() {
    let memory = Memory::new(model());
    accepted(send(&memory, "m-1", "c-1", &join("Ada")));
    accepted(send(&memory, "m-1", "c-2", &note_for("owner-1", "before")));
    memory.forget("owner-1").unwrap();
    memory.forget("owner-1").unwrap();

    let tombstone = key_rows(&memory, "owner-1");
    assert_eq!(tombstone.len(), 1);
    assert_eq!(text(&tombstone[0][0]), "s:owner-1");
    assert_eq!((&tombstone[0][1], &tombstone[0][2]), (&SqlValue::Null, &SqlValue::Null));
    assert!(matches!(tombstone[0][3], SqlValue::Integer(_)), "{tombstone:?}");

    // A key fetched before the forget still seals for the cache's window: its box never opens.
    accepted(send(&memory, "m-1", "c-3", &note_for("owner-1", "cached")));
    memory.advance(gesta_host::Limits::default().key_cache);
    let refused = send(&memory, "m-1", "c-4", &note_for("owner-1", "after")).unwrap_err();
    assert_eq!(refused, HostError::Forgotten { subject: "s:owner-1".into() });
    assert_eq!(refused.status(), 410);
    // Other subjects carry on.
    accepted(send(&memory, "m-1", "c-5", &note_for("owner-2", "other")));
}

#[test]
fn without_a_cache_a_command_after_a_forget_is_refused_at_once() {
    let memory = Memory::new(model());
    let limits = gesta_host::Limits { key_cache: 0, ..gesta_host::Limits::default() };
    memory.set_limits(limits).unwrap();
    accepted(send(&memory, "m-1", "c-1", &join("Ada")));
    accepted(send(&memory, "m-1", "c-2", &note_for("owner-1", "before")));
    memory.forget("owner-1").unwrap();
    let refused = send(&memory, "m-1", "c-3", &note_for("owner-1", "after")).unwrap_err();
    assert_eq!(refused.status(), 410);
    // A resend of a command accepted before the forget is refused too: its fingerprint needs the key.
    let resent = send(&memory, "m-1", "c-2", &note_for("owner-1", "before")).unwrap_err();
    assert_eq!(resent.status(), 410);
}

#[test]
fn too_many_subjects_are_refused_before_any_key_object_is_made() {
    let memory = Memory::new(model());
    accepted(send(&memory, "m-1", "c-1", &join("Ada")));
    let mut request = request("c-2", &note_for("p0", "x"));
    let extra: Vec<Json> =
        (1..17).map(|n| serde_json::to_value(Sealed::to(format!("p{n}"), n)).unwrap()).collect();
    request.payload["extra"] = Json::Array(extra);
    let refused = memory.send(&member("m-1"), &request).unwrap_err();
    assert_eq!(refused, HostError::TooManySubjects { subjects: 17, limit: 16 });
    assert_eq!(memory.find("s:p0").unwrap(), Vec::<String>::new());
}

// ---------------------------------------------------------------------------------------------
// Forget from domain code
// ---------------------------------------------------------------------------------------------

#[test]
fn forget_self_tombstones_the_aggregates_own_key_in_the_commit_that_records_it() {
    let memory = Memory::new(model());
    accepted(send(&memory, "m-1", "c-1", &join("Ada")));
    let keys = "SELECT subject, root, wrapped, forgotten_at FROM gesta_keys";
    let live = rows(&memory, "m-1", keys);
    // A decision that asks to forget and then rejects forgets nothing.
    let refused = send(&memory, "m-1", "c-2", &Erase { reason: None, refuse: true }).unwrap();
    assert!(matches!(refused, CommandResponse::Rejected { .. }), "{refused:?}");
    assert_eq!(rows(&memory, "m-1", keys), live);
    assert_eq!(live[0][3], SqlValue::Null);

    accepted(send(&memory, "m-1", "c-3", &Erase::default()));
    let own = "o:Club.agg:Member/m-1";
    tombstoned(&rows(&memory, "m-1", keys), own);

    // The aggregate carries on: only sealing under its own subject is refused.
    let again = send(&memory, "m-1", "c-4", &Note { text: Sealed::own("again".into()) });
    assert_eq!(again.unwrap_err(), HostError::Forgotten { subject: own.into() });
    accepted(send(&memory, "m-1", "c-5", &note_for("owner-1", "still sealed")));
    // What it stored stays where it is, a box that no longer opens.
    let events = memory.events(&StreamId::new("Member", "m-1")).unwrap();
    assert!(events[0].payload["name"]["$gesta:sealed"]["box"].as_str().unwrap().starts_with("v1."));
}

#[test]
fn a_key_made_and_forgotten_in_one_commit_leaves_only_its_tombstone() {
    let memory = Memory::new(model());
    let erase = Erase { reason: Some(Sealed::own("asked in writing".into())), refuse: false };
    accepted(send(&memory, "m-1", "c-1", &erase));
    let keys = "SELECT subject, root, wrapped, forgotten_at FROM gesta_keys";
    let first = rows(&memory, "m-1", keys);
    tombstoned(&first, "o:Club.agg:Member/m-1");
    assert_eq!(memory.find("asked in writing").unwrap(), Vec::<String>::new());
    let events = memory.events(&StreamId::new("Member", "m-1")).unwrap();
    assert!(events[0].payload["reason"]["$gesta:sealed"]["box"].is_string(), "{events:?}");
    // Forgotten for good: a second erase is refused by the domain, the tombstone unchanged.
    let again = send(&memory, "m-1", "c-2", &Erase::default()).unwrap();
    assert!(matches!(again, CommandResponse::Rejected { .. }), "{again:?}");
    assert_eq!(rows(&memory, "m-1", keys), first);
}

#[test]
fn a_policy_forgets_a_named_subject_through_the_outbox_however_often_it_is_delivered() {
    let memory = Memory::new(model());
    no_cache(&memory);
    memory.set_faults(Faults { fail_delivery: 0.3, lose_ack: 0.3, seed: 7, ..Faults::default() });
    accepted(send(&memory, "m-1", "c-1", &join("Ada")));
    accepted(send(&memory, "m-1", "c-2", &note_for("owner-1", "alpha")));
    accepted(send(&memory, "m-1", "c-3", &Leave { owner: "owner-1".into() }));
    memory.settle().unwrap();

    let keys = "SELECT subject, root, wrapped, forgotten_at FROM gesta_keys";
    tombstoned(&memory.object_query(&Address::key("owner-1"), keys).unwrap(), "s:owner-1");
    let refused = send(&memory, "m-1", "c-4", &note_for("owner-1", "beta")).unwrap_err();
    assert_eq!(refused.status(), 410);
    assert!(memory.dead_letters(&member("m-1")).unwrap().is_empty());
}

#[test]
fn a_saga_forgets_a_named_subject_and_finishes() {
    let memory = Memory::new(model());
    no_cache(&memory);
    accepted(send(&memory, "m-1", "c-1", &join("Ada")));
    accepted(send(&memory, "m-1", "c-2", &note_for("owner-2", "alpha")));
    accepted(send(&memory, "m-1", "c-3", &Ban { owner: "owner-2".into() }));
    memory.settle().unwrap();

    let keys = "SELECT subject, root, wrapped, forgotten_at FROM gesta_keys";
    tombstoned(&memory.object_query(&Address::key("owner-2"), keys).unwrap(), "s:owner-2");
    assert_eq!(
        send(&memory, "m-1", "c-4", &note_for("owner-2", "beta")).unwrap_err().status(),
        410
    );
    assert!(
        memory
            .read(&Address::new(gesta_core::ObjectKind::Saga, "Exile", "owner-2"))
            .unwrap()
            .finished
    );
}

#[test]
fn a_model_without_a_vault_refuses_a_forget_where_it_is_staged() {
    let memory = Memory::new(builder().build().unwrap());
    // Domain code cannot forget its own subject without a vault: nothing is written.
    let erase = memory.send(&member("m-1"), &request("c-1", &Erase::default()));
    assert_eq!(erase.unwrap_err(), HostError::NoVault);
    assert_eq!(memory.read(&member("m-1")).unwrap().version, 0);
    accepted(send(&memory, "m-1", "c-2", &Leave { owner: "owner-1".into() }));
    memory.settle().unwrap();
    let dead = memory.dead_letters(&member("m-1")).unwrap();
    assert_eq!(dead.len(), 1, "{dead:?}");
    assert!(dead[0].target.contains("Shredder"), "{dead:?}");
    assert!(dead[0].error.contains("vault"), "{dead:?}");
    assert_eq!(memory.forget("owner-1").unwrap_err(), HostError::NoVault);
}

#[test]
fn a_policy_that_forgets_a_malformed_subject_dead_letters_its_delivery() {
    let memory = Memory::new(model());
    accepted(send(&memory, "m-1", "c-1", &Leave { owner: "not a subject".into() }));
    memory.settle().unwrap();
    let dead = memory.dead_letters(&member("m-1")).unwrap();
    assert_eq!(dead.len(), 1, "{dead:?}");
    assert!(dead[0].target.contains("Shredder"), "{dead:?}");
    assert!(dead[0].error.contains("cannot forget \"not a subject\""), "{dead:?}");
}

// ---------------------------------------------------------------------------------------------
// Reveal
// ---------------------------------------------------------------------------------------------

#[test]
fn a_reveal_opens_values_sealed_under_both_kinds_of_subject() {
    let memory = Memory::new(model());
    accepted(send(&memory, "m-1", "c-1", &join("Ada")));
    accepted(send(&memory, "m-1", "c-2", &note_for("owner-1", "alpha")));
    accepted(send(&memory, "m-2", "c-3", &join("Bob")));
    accepted(send(&memory, "m-2", "c-4", &note_for("owner-2", "beta")));
    let values = [
        boxed(&memory, "m-1", 1, "name"),
        boxed(&memory, "m-1", 2, "text"),
        boxed(&memory, "m-2", 1, "name"),
        boxed(&memory, "m-2", 2, "text"),
        boxed(&memory, "m-1", 1, "name"),
    ];
    let revealed = memory.reveal(&values).unwrap();
    assert_eq!(
        revealed,
        vec![value("Ada"), value("alpha"), value("Bob"), value("beta"), value("Ada")]
    );

    // Typed, through the Domain client.
    use gesta_host::DomainExt;
    let name: Sealed<String> = serde_json::from_value(values[2].clone()).unwrap();
    let typed = pollster::block_on(memory.reveal_one(&name)).unwrap();
    assert_eq!(typed, Ok(Revealed::Value("Bob".to_string())));
}

#[test]
fn a_reveal_after_a_forget_answers_forgotten_at_once_while_the_key_is_still_cached() {
    let memory = Memory::new(model());
    accepted(send(&memory, "m-1", "c-1", &join("Ada")));
    accepted(send(&memory, "m-1", "c-2", &note_for("owner-1", "alpha")));
    memory.forget("owner-1").unwrap();
    // The key is still in the cache for sealing: a reveal never reads it.
    accepted(send(&memory, "m-1", "c-3", &note_for("owner-1", "sealed after")));
    accepted(send(&memory, "m-1", "c-4", &Erase::default()));
    let values = [
        boxed(&memory, "m-1", 1, "name"),
        boxed(&memory, "m-1", 2, "text"),
        boxed(&memory, "m-1", 3, "text"),
    ];
    let forgotten = Ok(Revealed::Forgotten);
    assert_eq!(
        memory.reveal(&values).unwrap(),
        vec![forgotten.clone(), forgotten.clone(), forgotten]
    );
    assert_eq!(memory.find("sealed after").unwrap(), Vec::<String>::new());
}

#[test]
fn a_box_that_was_altered_or_moved_to_another_subject_is_tampered() {
    let memory = Memory::new(model());
    accepted(send(&memory, "m-1", "c-1", &join("Ada")));
    accepted(send(&memory, "m-1", "c-2", &note_for("owner-1", "alpha")));
    accepted(send(&memory, "m-1", "c-3", &note_for("owner-2", "beta")));
    let alpha = boxed(&memory, "m-1", 2, "text");
    let with = |to: &str, form: Json| {
        let mut inner = serde_json::Map::new();
        inner.insert("to".into(), json!(to));
        let (key, value) = form.as_object().unwrap().iter().next().unwrap();
        inner.insert(key.clone(), value.clone());
        json!({ "$gesta:sealed": inner })
    };
    let the_box = alpha["$gesta:sealed"]["box"].as_str().unwrap().to_string();
    let mut altered = the_box.clone().into_bytes();
    let last = altered.len() - 1;
    altered[last] = if altered[last] == b'A' { b'B' } else { b'A' };
    let altered = String::from_utf8(altered).unwrap();
    let values = [
        with("s:owner-1", json!({ "box": altered })),
        // Another subject's key exists, and the box does not open under it.
        with("s:owner-2", json!({ "box": the_box })),
        // A subject never sealed under: its key object holds nothing.
        with("s:never", json!({ "box": the_box })),
        with("o:Club.agg:Member/m-2", json!({ "box": the_box })),
        with("o:Club.view:Nowhere/x", json!({ "box": the_box })),
        with("own", json!({ "box": the_box })),
        with("s:owner-1", json!({ "plain": "alpha" })),
        json!({ "not": "sealed" }),
        with("s:owner-1", json!({ "forgotten": true })),
    ];
    let tampered = Err(RevealError::Tampered);
    let expected = vec![
        tampered.clone(),
        tampered.clone(),
        tampered.clone(),
        tampered.clone(),
        tampered.clone(),
        tampered.clone(),
        tampered.clone(),
        tampered,
        Ok(Revealed::Forgotten),
    ];
    assert_eq!(memory.reveal(&values).unwrap(), expected);
    // Asking a holder creates nothing: no key for `never`, no storage for it at all.
    let tables = "SELECT name FROM sqlite_master";
    assert_eq!(
        memory.object_query(&Address::key("never"), tables).unwrap(),
        Vec::<Vec<SqlValue>>::new()
    );
    assert_eq!(rows(&memory, "m-2", tables), Vec::<Vec<SqlValue>>::new());
}

#[test]
fn a_client_cannot_send_a_box_so_boxes_move_only_where_the_model_moves_them() {
    let memory = Memory::new(model());
    accepted(send(&memory, "m-1", "c-1", &join("Ada")));
    accepted(send(&memory, "m-1", "c-2", &note_for("owner-1", "alpha")));
    accepted(send(&memory, "m-2", "c-3", &join("Bob")));
    let note = boxed(&memory, "m-1", 2, "text");
    let ciphertext = note[SEALED]["box"].clone();
    // What m-2's client read of m-1, sent back as its own: under the note's subject, under m-1's
    // own subject, and relabelled `own`.
    for copied in [
        note.clone(),
        boxed(&memory, "m-1", 1, "name"),
        json!({ SEALED: { "to": "own", "box": ciphertext } }),
    ] {
        let mut request = request("c-4", &note_for("owner-2", "unused"));
        request.payload = json!({ "text": copied });
        let refused = memory.send(&member("m-2"), &request).unwrap_err();
        assert_eq!(refused.status(), 400, "{refused}");
        assert!(!refused.to_string().contains("v1."), "{refused}");
    }
    assert_eq!(memory.events(&StreamId::new("Member", "m-2")).unwrap().len(), 1);
}

// ---------------------------------------------------------------------------------------------
// Handlers
// ---------------------------------------------------------------------------------------------

struct Roster;

impl gesta_core::Handler for Roster {
    const NAME: &'static str = "Roster";
}

/// Each entry it was sent, as JSON.
#[derive(Clone, Default)]
struct Sent(std::rc::Rc<std::cell::RefCell<Vec<Json>>>);

impl gesta_host::handlers::HandlerOf<Member> for Sent {
    type For = Roster;

    async fn write(
        &self,
        batch: &[gesta_host::handlers::Entry<MemberEvent>],
    ) -> Result<(), gesta_host::handlers::SinkError> {
        for entry in batch {
            self.0.borrow_mut().push(serde_json::to_value(&entry.envelope.event).unwrap());
        }
        Ok(())
    }

    async fn rewrite(
        &self,
        _: &[gesta_host::handlers::RewriteEntry<MemberEvent>],
    ) -> Result<(), gesta_host::handlers::SinkError> {
        Ok(())
    }
}

#[test]
fn a_handler_is_sent_boxes_that_open_until_the_subject_is_forgotten() {
    let sent = Sent::default();
    let model = builder()
        .vault(gesta_core::Vault::root(ROOT))
        .handler::<Roster>(|h| h.of::<Member>())
        .build()
        .unwrap();
    let handlers = gesta_host::handlers::Handlers::new().with::<Member, _>(sent.clone());
    let memory = Memory::new(model).with_handlers(handlers).unwrap();
    accepted(send(&memory, "m-1", "c-1", &join("Ada Lovelace")));
    memory.settle().unwrap();

    let entries = sent.0.borrow().clone();
    assert_eq!(entries.len(), 1);
    let name = &entries[0]["name"][SEALED];
    assert!(name["box"].as_str().unwrap().starts_with("v1."), "{}", entries[0]);
    assert!(!entries[0].to_string().contains("Ada Lovelace"));
    let boxed: Sealed<String> = serde_json::from_value(entries[0]["name"].clone()).unwrap();
    let opened = pollster::block_on(gesta_host::DomainExt::reveal_one(&memory, &boxed)).unwrap();
    assert_eq!(opened, Ok(Revealed::Value("Ada Lovelace".to_string())));

    accepted(send(&memory, "m-1", "c-2", &Erase { reason: None, refuse: false }));
    memory.settle().unwrap();
    let opened = pollster::block_on(gesta_host::DomainExt::reveal_one(&memory, &boxed)).unwrap();
    assert_eq!(opened, Ok(Revealed::Forgotten));
}
