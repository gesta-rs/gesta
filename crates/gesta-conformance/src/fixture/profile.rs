//! Profiles: personal data sealed under both kinds of subject, and every way to forget it.
//!
//! A profile's name is sealed under the profile's own subject, its notes under named subjects
//! (an owner's id). `Erase` forgets the profile's own subject in the commit that records it;
//! `Leave` makes the `Shredder` policy forget a named subject through the outbox. The
//! `Profiles` view keeps the boxes, so a revealed read shows what they hold.
//!
//! A profile is deletable, and `DropNotes` drops its notes from history. `Close` deletes it
//! through the `Closer` policy, or through the `Closure` saga, which drops its notes first. Asked
//! to, either sends it a `Jam` instead, a rewrite that fails.

use gesta_core::{
    Aggregate, Command, Cx, Effects, Envelope, Event, Handles, Keys, Policy, PolicyOf, Rewrite,
    RewriteDone, RewriteFailure, Rewritten, Sealed, Steps, Stored, View, ViewOf,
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
    Named {
        name: Sealed<String>,
    },
    Noted {
        note: Sealed<String>,
    },
    Erased,
    Left {
        owner: String,
    },
    /// `how` names who deletes the profile: `policy` ([`Closer`]) or `saga` ([`Closure`]). With
    /// `stuck-policy` or `stuck-saga`, that one sends a [`Jam`] instead.
    Closing {
        how: String,
    },
}

impl Event for ProfileEvent {
    fn kind(&self) -> &'static str {
        match self {
            ProfileEvent::Named { .. } => "Named",
            ProfileEvent::Noted { .. } => "Noted",
            ProfileEvent::Erased => "Erased",
            ProfileEvent::Left { .. } => "Left",
            ProfileEvent::Closing { .. } => "Closing",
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
            ProfileEvent::Left { .. } | ProfileEvent::Closing { .. } => {}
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

/// Ask for the profile to be deleted, by the policy or the saga `how` names.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Close {
    pub how: String,
}

impl Command for Close {
    const NAME: &'static str = "Close";
    type Reply = ();
    type Rejection = ProfileRejection;
}

impl Handles<Close> for Profile {
    fn decide(_: &Card, c: &Close, _: &Cx<'_>) -> Result<Vec<ProfileEvent>, ProfileRejection> {
        Ok(vec![ProfileEvent::Closing { how: c.how.clone() }])
    }

    fn reply(_: &Card, _: &[ProfileEvent]) {}
}

/// Drops every note from a profile's history; the rest is kept.
pub struct DropNotes;

impl Rewrite for DropNotes {
    const NAME: &'static str = "DropNotes";
    type Of = Profile;
    type Input = ();

    fn rewrite(event: &Stored<'_, Profile>, _: &()) -> Rewritten<ProfileEvent> {
        match event.kind() {
            "Noted" => Rewritten::Drop,
            _ => Rewritten::Keep,
        }
    }
}

/// A bug on purpose: a rewrite that panics. It ends failed, and whoever sent it must learn of it.
pub struct Jam;

impl Rewrite for Jam {
    const NAME: &'static str = "Jam";
    type Of = Profile;
    type Input = ();

    #[allow(clippy::panic)]
    fn rewrite(_: &Stored<'_, Profile>, _: &()) -> Rewritten<ProfileEvent> {
        panic!("Jam: a deliberate bug in a rewrite")
    }
}

/// Deletes a profile that asks to be closed by the policy, or sends it a rewrite that fails.
pub struct Closer;

impl Policy for Closer {
    const NAME: &'static str = "Closer";
}

impl PolicyOf<Profile> for Closer {
    fn react(e: &Envelope<ProfileEvent>, effects: &mut Effects) {
        match &e.event {
            ProfileEvent::Closing { how } if how == "policy" => {
                effects.delete::<Profile>(&e.stream.id);
            }
            ProfileEvent::Closing { how } if how == "stuck-policy" => {
                effects.rewrite::<Jam>(&e.stream.id, &());
            }
            _ => {}
        }
    }
}

/// Closes a profile that asks to be closed by the saga: drops its notes, then deletes it, and
/// keeps what it heard of each.
pub struct Closure;

/// What the [`Closure`] heard, in order.
#[derive(Debug, Default, Clone, PartialEq, Serialize, Deserialize)]
pub struct Closed {
    pub heard: Vec<String>,
}

#[gesta_core::saga(state = Closed)]
impl Closure {
    #[keys(Profile)]
    fn keys(e: &Envelope<ProfileEvent>) -> Keys {
        match &e.event {
            ProfileEvent::Closing { how } if how == "saga" || how == "stuck-saga" => {
                Keys::one(&e.stream.id)
            }
            _ => Keys::none(),
        }
    }

    #[start(Profile)]
    fn start(e: &Envelope<ProfileEvent>, steps: &mut Steps) -> Option<Closed> {
        match &e.event {
            ProfileEvent::Closing { how } if how == "stuck-saga" => {
                steps.rewrite::<Jam>(&e.stream.id, &());
            }
            _ => steps.rewrite::<DropNotes>(&e.stream.id, &()),
        }
        Some(Closed::default())
    }

    #[on(Profile)]
    fn on(_: &mut Closed, _: &Envelope<ProfileEvent>, _: &mut Steps) {}

    #[reply(rewrite = DropNotes)]
    fn dropped(closed: &mut Closed, id: &str, _: &(), done: &RewriteDone, steps: &mut Steps) {
        closed.heard.push(format!("dropped {}", done.changed));
        steps.delete::<Profile>(id);
    }

    #[rejected(rewrite = DropNotes)]
    fn not_dropped(
        closed: &mut Closed,
        _: &str,
        _: &(),
        failed: &RewriteFailure,
        steps: &mut Steps,
    ) {
        closed.heard.push(format!("dropping failed: {}", failed.error));
        steps.finish();
    }

    #[rejected(rewrite = Jam)]
    fn jammed(closed: &mut Closed, _: &str, _: &(), failed: &RewriteFailure, steps: &mut Steps) {
        closed.heard.push(format!("jammed: {}", failed.error));
        steps.finish();
    }

    #[reply(delete = Profile)]
    fn deleted(closed: &mut Closed, _: &str, done: &RewriteDone, steps: &mut Steps) {
        closed.heard.push(format!("deleted {}", done.changed));
        steps.finish();
    }

    #[rejected(delete = Profile)]
    fn not_deleted(closed: &mut Closed, _: &str, failed: &RewriteFailure, steps: &mut Steps) {
        closed.heard.push(format!("deleting failed: {}", failed.error));
        steps.finish();
    }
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
