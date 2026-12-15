//! The Club model shared by the sealing suites: members whose names are sealed under each
//! member's own subject, notes sealed under named subjects, and every way to forget.
#![allow(dead_code)]

use crucible_core::bindings::StoreSecret;
use crucible_core::{
    Address, Aggregate, Binding, Command, Cx, Effects, Envelope, Event, Handles, Json, Keys, Model,
    Policy, PolicyOf, Sealed, SendMeta, Steps, StreamId, Vault, View, ViewOf, saga,
};
use crucible_host::{
    CommandRequest, CommandResponse, HostError, Limits, RevealError, Revealed, SqlValue,
};
use crucible_memory::Memory;
use serde::{Deserialize, Serialize};
use serde_json::json;

// ---------------------------------------------------------------------------------------------
// A club whose members' names are sealed under each member's own subject.
// ---------------------------------------------------------------------------------------------

pub const ROOT: Binding<StoreSecret> = Binding::new("VAULT_ROOT");

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type")]
pub enum MemberEvent {
    Joined { name: Sealed<String>, nickname: String },
    Noted { text: Sealed<String> },
    Leaked { text: Sealed<String> },
    Erased { reason: Option<Sealed<String>> },
    Left { owner: String },
    Banned { owner: String },
    Peeked { saw_plain: bool },
}

impl Event for MemberEvent {
    fn kind(&self) -> &'static str {
        match self {
            Self::Joined { .. } => "Joined",
            Self::Noted { .. } => "Noted",
            Self::Leaked { .. } => "Leaked",
            Self::Erased { .. } => "Erased",
            Self::Left { .. } => "Left",
            Self::Banned { .. } => "Banned",
            Self::Peeked { .. } => "Peeked",
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct MemberState {
    pub name: Option<Sealed<String>>,
    pub notes: u32,
    pub erased: bool,
}

pub struct Member;

impl Aggregate for Member {
    const NAME: &'static str = "Member";
    type State = MemberState;
    type Event = MemberEvent;

    fn initial() -> MemberState {
        MemberState::default()
    }

    fn evolve(state: &mut MemberState, event: &MemberEvent) {
        match event {
            MemberEvent::Joined { name, .. } => state.name = Some(name.clone()),
            MemberEvent::Noted { .. } | MemberEvent::Leaked { .. } => state.notes += 1,
            MemberEvent::Erased { .. } => state.erased = true,
            MemberEvent::Left { .. } | MemberEvent::Banned { .. } | MemberEvent::Peeked { .. } => {}
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Join {
    pub name: Sealed<String>,
    pub nickname: String,
}

impl Command for Join {
    const NAME: &'static str = "Join";
    type Reply = Sealed<String>;
    type Rejection = String;
}

impl Handles<Join> for Member {
    fn decide(s: &MemberState, c: &Join, _: &Cx<'_>) -> Result<Vec<MemberEvent>, String> {
        if s.name.is_some() {
            return Err("already a member".into());
        }
        Ok(vec![MemberEvent::Joined { name: c.name.clone(), nickname: c.nickname.clone() }])
    }

    fn reply(after: &MemberState, _: &[MemberEvent]) -> Sealed<String> {
        after.name.clone().unwrap_or_else(|| Sealed::forgotten("none"))
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Note {
    pub text: Sealed<String>,
}

impl Command for Note {
    const NAME: &'static str = "Note";
    type Reply = ();
    type Rejection = String;
}

impl Handles<Note> for Member {
    fn decide(s: &MemberState, c: &Note, _: &Cx<'_>) -> Result<Vec<MemberEvent>, String> {
        if s.name.is_none() {
            return Err("not a member".into());
        }
        Ok(vec![MemberEvent::Noted { text: c.text.clone() }])
    }

    fn reply(_: &MemberState, _: &[MemberEvent]) {}
}

/// Domain code that builds a plain value itself: the backstop's case.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Leak;

impl Command for Leak {
    const NAME: &'static str = "Leak";
    type Reply = ();
    type Rejection = String;
}

impl Handles<Leak> for Member {
    fn decide(_: &MemberState, _: &Leak, _: &Cx<'_>) -> Result<Vec<MemberEvent>, String> {
        Ok(vec![MemberEvent::Leaked { text: Sealed::own("built by decide".into()) }])
    }

    fn reply(_: &MemberState, _: &[MemberEvent]) {}
}

/// Forget the member's own subject, in the commit that records it (and seals its reason).
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct Erase {
    pub reason: Option<Sealed<String>>,
    /// Ask to forget, then reject: a rejected decision forgets nothing.
    pub refuse: bool,
}

impl Command for Erase {
    const NAME: &'static str = "Erase";
    type Reply = ();
    type Rejection = String;
}

impl Handles<Erase> for Member {
    fn decide(s: &MemberState, c: &Erase, cx: &Cx<'_>) -> Result<Vec<MemberEvent>, String> {
        if s.erased {
            return Err("already erased".into());
        }
        cx.forget_self();
        if c.refuse {
            return Err("refused after asking to forget".into());
        }
        Ok(vec![MemberEvent::Erased { reason: c.reason.clone() }])
    }

    fn reply(_: &MemberState, _: &[MemberEvent]) {}
}

/// A policy forgets `owner` ([`Shredder`]).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Leave {
    pub owner: String,
}

impl Command for Leave {
    const NAME: &'static str = "Leave";
    type Reply = ();
    type Rejection = String;
}

impl Handles<Leave> for Member {
    fn decide(_: &MemberState, c: &Leave, _: &Cx<'_>) -> Result<Vec<MemberEvent>, String> {
        Ok(vec![MemberEvent::Left { owner: c.owner.clone() }])
    }

    fn reply(_: &MemberState, _: &[MemberEvent]) {}
}

/// A saga forgets `owner` ([`Exile`]).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Ban {
    pub owner: String,
}

impl Command for Ban {
    const NAME: &'static str = "Ban";
    type Reply = ();
    type Rejection = String;
}

impl Handles<Ban> for Member {
    fn decide(_: &MemberState, c: &Ban, _: &Cx<'_>) -> Result<Vec<MemberEvent>, String> {
        Ok(vec![MemberEvent::Banned { owner: c.owner.clone() }])
    }

    fn reply(_: &MemberState, _: &[MemberEvent]) {}
}

/// What `decide` sees of a sealed value, recorded in plain text: a witness that it is a box.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Peek {
    pub text: Sealed<String>,
}

impl Command for Peek {
    const NAME: &'static str = "Peek";
    type Reply = ();
    type Rejection = String;
}

impl Handles<Peek> for Member {
    fn decide(_: &MemberState, c: &Peek, _: &Cx<'_>) -> Result<Vec<MemberEvent>, String> {
        Ok(vec![MemberEvent::Peeked { saw_plain: c.text.is_plain() }])
    }

    fn reply(_: &MemberState, _: &[MemberEvent]) {}
}

pub struct Shredder;

impl Policy for Shredder {
    const NAME: &'static str = "Shredder";
}

impl PolicyOf<Member> for Shredder {
    fn react(e: &Envelope<MemberEvent>, effects: &mut Effects) {
        if let MemberEvent::Left { owner } = &e.event {
            effects.forget(owner);
        }
    }
}

pub struct Exile;

#[saga(state = ())]
impl Exile {
    #[keys(Member)]
    fn key(e: &Envelope<MemberEvent>) -> Keys {
        match &e.event {
            MemberEvent::Banned { owner } => Keys::one(owner),
            _ => Keys::none(),
        }
    }

    #[start(Member)]
    fn banned(e: &Envelope<MemberEvent>, steps: &mut Steps) -> Option<()> {
        let MemberEvent::Banned { owner } = &e.event else { return None };
        steps.forget(owner);
        steps.finish();
        Some(())
    }
}

/// Each member's name and notes, as the boxes their events carry.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct RosterEntry {
    pub name: Option<Sealed<String>>,
    pub notes: Vec<Sealed<String>>,
}

pub struct Roster;

impl View for Roster {
    const NAME: &'static str = "Roster";
    type State = RosterEntry;

    fn initial(_: &str) -> RosterEntry {
        RosterEntry::default()
    }
}

impl ViewOf<Member> for Roster {
    fn evolve(entry: &mut RosterEntry, e: &Envelope<MemberEvent>) {
        match &e.event {
            MemberEvent::Joined { name, .. } => entry.name = Some(name.clone()),
            MemberEvent::Noted { text } => entry.notes.push(text.clone()),
            _ => {}
        }
    }
}

pub fn builder() -> crucible_core::ModelBuilder {
    Model::builder("Club")
        .aggregate::<Member>(|a| {
            a.handles::<Join>()
                .handles::<Note>()
                .handles::<Leak>()
                .handles::<Erase>()
                .handles::<Leave>()
                .handles::<Ban>()
                .handles::<Peek>()
        })
        .view::<Roster>(|v| v.of::<Member>())
        .policy::<Shredder>(|p| p.of::<Member>())
        .saga::<Exile>(Exile::wire)
}

pub fn model() -> Model {
    builder().vault(Vault::root(ROOT)).build().unwrap()
}

pub fn member(id: &str) -> Address {
    Address::aggregate("Member", id)
}

pub fn request<C: Command>(command_id: &str, command: &C) -> CommandRequest {
    CommandRequest {
        command: C::NAME.into(),
        payload: serde_json::to_value(command).unwrap(),
        meta: SendMeta {
            command_id: command_id.into(),
            correlation_id: command_id.into(),
            ..SendMeta::default()
        },
    }
}

pub fn send<C: Command>(
    memory: &Memory,
    id: &str,
    command_id: &str,
    command: &C,
) -> Result<CommandResponse, HostError> {
    memory.send(&member(id), &request(command_id, command))
}

pub fn join(name: &str) -> Join {
    Join { name: Sealed::own(name.into()), nickname: "zed-visible".into() }
}

pub fn accepted(response: Result<CommandResponse, HostError>) -> crucible_host::Receipt {
    match response {
        Ok(CommandResponse::Accepted { receipt }) => receipt,
        other => panic!("not accepted: {other:?}"),
    }
}

pub fn rows(memory: &Memory, id: &str, sql: &str) -> Vec<Vec<SqlValue>> {
    memory.object_query(&member(id), sql).unwrap()
}

pub fn text(value: &SqlValue) -> &str {
    match value {
        SqlValue::Text(text) => text,
        other => panic!("not text: {other:?}"),
    }
}

pub fn note_for(owner: &str, text: &str) -> Note {
    Note { text: Sealed::to(owner, text.to_string()) }
}

pub fn key_rows(memory: &Memory, subject: &str) -> Vec<Vec<SqlValue>> {
    memory
        .object_query(
            &Address::key(subject),
            "SELECT subject, root, wrapped, forgotten_at FROM crucible_keys",
        )
        .unwrap()
}

pub fn no_cache(memory: &Memory) {
    memory.set_limits(Limits { key_cache: 0, ..Limits::default() }).unwrap();
}

pub fn tombstoned(rows: &[Vec<SqlValue>], subject: &str) {
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_eq!(text(&rows[0][0]), subject);
    assert_eq!((&rows[0][1], &rows[0][2]), (&SqlValue::Null, &SqlValue::Null), "{rows:?}");
    assert!(matches!(rows[0][3], SqlValue::Integer(_)), "{rows:?}");
}

/// The sealed value at `field` of event `seq` (from 1) of member `id`.
pub fn boxed(memory: &Memory, id: &str, seq: usize, field: &str) -> Json {
    let events = memory.events(&StreamId::new("Member", id)).unwrap();
    events[seq - 1].payload[field].clone()
}

pub fn value(text: &str) -> Result<Revealed<Json>, RevealError> {
    Ok(Revealed::Value(json!(text)))
}
