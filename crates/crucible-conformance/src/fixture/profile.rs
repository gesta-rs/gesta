//! Profiles: personal data sealed under both kinds of subject, and every way to forget it.
//!
//! A profile's name is sealed under the profile's own subject, its notes under named subjects
//! (an owner's id). `Erase` forgets the profile's own subject in the commit that records it;
//! `Leave` makes the `Shredder` policy forget a named subject through the outbox. The
//! `Profiles` view keeps the boxes, so a revealed read shows what they hold.

use crucible_core::{
    Aggregate, Command, Cx, Effects, Envelope, Event, Handles, Policy, PolicyOf, Sealed, View,
    ViewOf,
    bindings::{Binding, StoreSecret},
};
use serde::{Deserialize, Serialize};

/// The vault's root: a Worker secret or a Secrets Store secret when deployed, a var in the
/// conformance Worker, derived from this name in memory.
pub const VAULT_ROOT: Binding<StoreSecret> = Binding::new("VAULT_ROOT");

pub struct Profile;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type")]
pub enum ProfileEvent {
    Named { name: Sealed<String> },
    Noted { note: Sealed<String> },
    Erased,
    Left { owner: String },
}

impl Event for ProfileEvent {
    fn kind(&self) -> &'static str {
        match self {
            ProfileEvent::Named { .. } => "Named",
            ProfileEvent::Noted { .. } => "Noted",
            ProfileEvent::Erased => "Erased",
            ProfileEvent::Left { .. } => "Left",
        }
    }
}

/// What a profile holds, and what the `Profiles` view shows of it.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct Card {
    pub name: Option<Sealed<String>>,
    pub notes: Vec<Sealed<String>>,
    pub erased: bool,
}

impl Card {
    fn apply(&mut self, event: &ProfileEvent) {
        match event {
            ProfileEvent::Named { name } => self.name = Some(name.clone()),
            ProfileEvent::Noted { note } => self.notes.push(note.clone()),
            ProfileEvent::Erased => self.erased = true,
            ProfileEvent::Left { .. } => {}
        }
    }
}

impl Aggregate for Profile {
    const NAME: &'static str = "Profile";
    type State = Card;
    type Event = ProfileEvent;

    fn initial() -> Card {
        Card::default()
    }

    fn evolve(card: &mut Card, event: &ProfileEvent) {
        card.apply(event);
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type")]
pub enum ProfileRejection {
    Erased,
}

fn open(card: &Card) -> Result<(), ProfileRejection> {
    if card.erased { Err(ProfileRejection::Erased) } else { Ok(()) }
}

/// Set the profile's name, sealed under the profile's own subject (`Sealed::own`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Name {
    pub name: Sealed<String>,
}

impl Command for Name {
    const NAME: &'static str = "Name";
    type Reply = ();
    type Rejection = ProfileRejection;
}

impl Handles<Name> for Profile {
    fn decide(card: &Card, c: &Name, _: &Cx<'_>) -> Result<Vec<ProfileEvent>, ProfileRejection> {
        open(card)?;
        Ok(vec![ProfileEvent::Named { name: c.name.clone() }])
    }

    fn reply(_: &Card, _: &[ProfileEvent]) {}
}

/// Add a note, sealed under a named subject (`Sealed::to(owner, …)`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Note {
    pub note: Sealed<String>,
}

impl Command for Note {
    const NAME: &'static str = "Note";
    type Reply = ();
    type Rejection = ProfileRejection;
}

impl Handles<Note> for Profile {
    fn decide(card: &Card, c: &Note, _: &Cx<'_>) -> Result<Vec<ProfileEvent>, ProfileRejection> {
        open(card)?;
        Ok(vec![ProfileEvent::Noted { note: c.note.clone() }])
    }

    fn reply(_: &Card, _: &[ProfileEvent]) {}
}

/// Forget the profile's own subject in the commit that records `Erased`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Erase;

impl Command for Erase {
    const NAME: &'static str = "Erase";
    type Reply = ();
    type Rejection = ProfileRejection;
}

impl Handles<Erase> for Profile {
    fn decide(card: &Card, _: &Erase, cx: &Cx<'_>) -> Result<Vec<ProfileEvent>, ProfileRejection> {
        open(card)?;
        cx.forget_self();
        Ok(vec![ProfileEvent::Erased])
    }

    fn reply(_: &Card, _: &[ProfileEvent]) {}
}

/// Record that `owner` left: the `Shredder` policy forgets them.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Leave {
    pub owner: String,
}

impl Command for Leave {
    const NAME: &'static str = "Leave";
    type Reply = ();
    type Rejection = ProfileRejection;
}

impl Handles<Leave> for Profile {
    fn decide(_: &Card, c: &Leave, _: &Cx<'_>) -> Result<Vec<ProfileEvent>, ProfileRejection> {
        Ok(vec![ProfileEvent::Left { owner: c.owner.clone() }])
    }

    fn reply(_: &Card, _: &[ProfileEvent]) {}
}

// ANCHOR: shredder
/// Forgets the owner a `Left` names, through the outbox.
pub struct Shredder;

impl Policy for Shredder {
    const NAME: &'static str = "Shredder";
}

impl PolicyOf<Profile> for Shredder {
    fn react(e: &Envelope<ProfileEvent>, effects: &mut Effects) {
        if let ProfileEvent::Left { owner } = &e.event {
            effects.forget(owner);
        }
    }
}
// ANCHOR_END: shredder

/// Each profile's card, keyed by the profile: boxes, as its events carry them.
pub struct Profiles;

impl View for Profiles {
    const NAME: &'static str = "Profiles";
    type State = Card;

    fn initial(_: &str) -> Card {
        Card::default()
    }
}

impl ViewOf<Profile> for Profiles {
    fn evolve(card: &mut Card, e: &Envelope<ProfileEvent>) {
        card.apply(&e.event);
    }
}
