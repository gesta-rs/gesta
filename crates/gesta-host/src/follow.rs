//! What follows a view key: the relays that hold its watchers' sockets
//! ([`gesta_core::ViewBuilder::relays`]), and for a partition the root of its key
//! ([`gesta_core::ViewBuilder::split`]).
//!
//! An object tells each of its followers its [`Standing`] after every change, by a direct call.
//! [`Followers`] says whom to tell and when. It lives in the object's memory, and holds these:
//!
//! - One send is in flight per follower. The next carries the latest standing, so one send
//!   covers every change since the last.
//! - A send that failed is due again after a backoff. The platform arms the object's alarm for
//!   it ([`Followers::retry_at`]), the only row a send writes.
//! - An instance that starts knows nothing of what its followers hold, so all are due. An object
//!   that stopped between a commit and its sends repairs them when its caller retries.

use std::collections::BTreeMap;

use gesta_core::{Json, Millis};
use serde::{Deserialize, Serialize};

use crate::Limits;
use crate::watch::{Cursor, Point};

/// Where a view key or a partition stands: what its followers are sent.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Standing {
    pub point: Point,
    pub state: Json,
    /// The key is merging a backfill's history: `state` is a prefix.
    #[serde(default)]
    pub merging: bool,
    /// When the key read it, by its clock: it orders standings of different revisions, whose
    /// points do not compare.
    pub at: Millis,
}

impl Standing {
    /// The cursor of a watcher that has received it.
    pub fn cursor(&self) -> Cursor {
        let Point { rev, version, rewrites } = self.point;
        Cursor::State { rev, version, rewrites }
    }

    /// Whether it is newer than `held`, another standing of the same key. Within a revision the
    /// point only grows. Across revisions the later reading is newer, and the higher revision of
    /// two read in one millisecond; at the same point, the later one, and one no longer merging.
    pub fn supersedes(&self, held: &Standing) -> bool {
        let (new, old) = (self.point, held.point);
        if new.rev != old.rev {
            return (self.at, new.rev) > (held.at, old.rev);
        }
        if new == old {
            return (self.at, !self.merging) > (held.at, !held.merging);
        }
        new.version >= old.version && new.rewrites >= old.rewrites
    }

    /// Keep it in `held`, what a relay holds of its key, unless that is newer: pushes and a
    /// join's answer may overtake each other.
    pub fn hold_in(self, held: &mut Option<Standing>) {
        if held.as_ref().is_none_or(|held| self.supersedes(held)) {
            *held = Some(self);
        }
    }
}

/// An object that follows a view key.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Follower {
    /// The root of a partition's key.
    Root,
    /// A relay of the key, by number.
    Relay(u32),
}

/// A question to a view key or a partition: where it stands, for a relay that joins it or a root
/// that must catch up.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Follow {
    /// The relay that joins. The key sends it every change from now on.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub relay: Option<u32>,
    /// Wait for this token first, as a read after it does.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub after: Option<String>,
    /// How long to wait for it; the platform's read wait if none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wait: Option<Millis>,
    /// The point the asker holds: a standing no newer is left out of the answer.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub held: Option<Point>,
}

/// The answer to a [`Follow`].
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct Followed {
    /// Where the object stands; none if the asker holds it already.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub standing: Option<Standing>,
    /// Whether it applied what the token says it was sent, if one was given.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub caught_up: Option<bool>,
}

/// What a relay answers a push of the key's standing.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Pushed {
    /// The sockets it holds, and those it is opening. With none it has forgotten the standing,
    /// and the key forgets it.
    pub sockets: u64,
}

/// A partition's standing, for the root of its key.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Report {
    pub part: u32,
    /// How many partitions the key has, as the partition recorded it at its first write.
    pub parts: u32,
    pub standing: Standing,
}

/// A view key's relays and partitions, as `GET /_gesta/hot/{view}/{key}` answers them.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct HotStatus {
    /// The relays the key sends its changes to.
    pub relays: Vec<u32>,
    /// A split view's partitions that have reported, by number.
    pub parts: Vec<PartStatus>,
}

/// A partition's last report, as its root holds it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PartStatus {
    pub part: u32,
    pub rev: u32,
    /// The events the partition had applied.
    pub version: u64,
    pub rewrites: u64,
    pub merging: bool,
    /// When the partition read what it reported, by its clock.
    pub at: Millis,
}

/// A send begun by [`Followers::start`], to be closed by [`Followers::ended`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Sending {
    pub to: Follower,
    /// The change it carries.
    change: u64,
    /// The relay's joins when it began.
    joins: u64,
}

/// How a send ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Sent {
    /// The follower has it. A relay says how many sockets it holds.
    Told { sockets: Option<u64> },
    /// The call failed. If it is not `retryable`, the follower refused it for good
    /// ([`crate::HostError::SplitChanged`]): it is told the object's next change, or by its next
    /// instance, which a new build starts.
    Failed { retryable: bool },
}

/// What a send's end asks of the platform.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Ended {
    /// Nothing.
    Done,
    /// The relay holds no sockets: remove its row ([`crate::Object::unfollow`]), in the same
    /// turn, before anything else runs at the object.
    Left(u32),
    /// Send again at this time: arm the alarm for it.
    Retry(Millis),
    /// The follower refused it for good: worth a line in the log.
    Refused,
}

#[derive(Debug, Clone, Default)]
struct Track {
    /// What the follower holds, if this instance knows.
    holds: Option<(Point, bool)>,
    /// The last change the follower was told of. 0: none.
    told: u64,
    /// When the send in flight began.
    sending: Option<Millis>,
    /// How often the relay joined.
    joins: u64,
    attempts: u32,
    retry_at: Option<Millis>,
}

/// The followers of one object, as its instance knows them.
#[derive(Debug, Clone)]
pub struct Followers {
    each: BTreeMap<Follower, Track>,
    /// Counts the object's changes, from 1 at the instance's start.
    change: u64,
    /// A send in flight this long is taken for lost: its caller was cancelled.
    lost_after: Millis,
}

impl Followers {
    /// What an instance knows as it starts: its followers ([`crate::Object::followers`]), and
    /// not what any of them holds. `wait` is how long a platform waits for one send.
    pub fn new(followers: impl IntoIterator<Item = Follower>, wait: Millis) -> Self {
        let each = followers.into_iter().map(|follower| (follower, Track::default())).collect();
        Self { each, change: 1, lost_after: wait.saturating_mul(2) }
    }

    /// Whether nothing follows the object.
    pub fn is_empty(&self) -> bool {
        self.each.is_empty()
    }

    /// A transaction wrote: the followers may have to hear of it.
    pub fn changed(&mut self) {
        self.change = self.change.saturating_add(1);
    }

    /// The object's latest change, to wait for ([`Followers::waiting`]).
    pub fn change(&self) -> u64 {
        self.change
    }

    /// Whether this instance changed the object. One that did not need not tell anyone for a
    /// read: if the instance before it stopped short of its sends, its caller tries again.
    pub fn moved(&self) -> bool {
        self.change > 1
    }

    /// Relay `relay` joined, and is being answered `standing`, the object's latest. That tells a
    /// relay the object did not know, which has no socket yet. One it knew may have sockets, and
    /// the answer may be lost with the instance that asked: what it is due, it is still sent.
    pub fn joined(&mut self, relay: u32, standing: &Standing) {
        let change = self.change;
        let track = self.each.entry(Follower::Relay(relay)).or_insert_with(|| Track {
            holds: Some((standing.point, standing.merging)),
            told: change,
            ..Track::default()
        });
        track.joins = track.joins.saturating_add(1);
        (track.attempts, track.retry_at) = (0, None);
    }

    /// Whether some follower is to be sent the object's standing now.
    pub fn due(&self, now: Millis) -> bool {
        self.due_for(self.change, now)
    }

    /// Whether some follower has yet to be sent `change`, and can be now. A call sends until none
    /// has: what changed after it is for the calls that changed it.
    pub fn due_for(&self, change: u64, now: Millis) -> bool {
        self.each.values().any(|track| track.told < change && self.is_due(track, now))
    }

    fn is_due(&self, track: &Track, now: Millis) -> bool {
        track.told < self.change
            && !self.in_flight(track, now)
            && track.retry_at.is_none_or(|at| at <= now)
    }

    fn in_flight(&self, track: &Track, now: Millis) -> bool {
        track.sending.is_some_and(|since| now < since.saturating_add(self.lost_after))
    }

    /// The sends to begin now, each of `standing`, the object's latest. A follower that holds it
    /// already is told by that.
    pub fn start(&mut self, standing: &Standing, now: Millis) -> Vec<Sending> {
        let change = self.change;
        let due: Vec<Follower> = self
            .each
            .iter()
            .filter(|(_, track)| self.is_due(track, now))
            .map(|(follower, _)| *follower)
            .collect();
        let mut sends = Vec::new();
        for to in due {
            let Some(track) = self.each.get_mut(&to) else { continue };
            if track.holds == Some((standing.point, standing.merging)) {
                (track.told, track.attempts, track.retry_at) = (change, 0, None);
                continue;
            }
            track.sending = Some(now);
            sends.push(Sending { to, change, joins: track.joins });
        }
        sends
    }

    /// `sending`, of `standing`, ended as `sent` says.
    pub fn ended(
        &mut self,
        sending: Sending,
        standing: &Standing,
        sent: Sent,
        limits: &Limits,
        now: Millis,
    ) -> Ended {
        let Some(track) = self.each.get_mut(&sending.to) else { return Ended::Done };
        track.sending = None;
        match sent {
            // It joined since: it may have sockets by now, each opened with a later standing.
            Sent::Told { sockets: Some(0) } if track.joins != sending.joins => {
                track.holds = None;
                track.told = track.told.max(sending.change);
                (track.attempts, track.retry_at) = (0, None);
                Ended::Done
            }
            Sent::Told { sockets: Some(0) } => {
                self.each.remove(&sending.to);
                match sending.to {
                    Follower::Relay(relay) => Ended::Left(relay),
                    Follower::Root => Ended::Done,
                }
            }
            Sent::Told { .. } => {
                track.holds = Some((standing.point, standing.merging));
                track.told = track.told.max(sending.change);
                (track.attempts, track.retry_at) = (0, None);
                Ended::Done
            }
            Sent::Failed { retryable: false } => {
                track.holds = None;
                track.told = track.told.max(sending.change);
                (track.attempts, track.retry_at) = (0, None);
                Ended::Refused
            }
            Sent::Failed { retryable: true } => {
                track.holds = None;
                track.attempts = track.attempts.saturating_add(1);
                let at = now.saturating_add(limits.backoff(track.attempts));
                track.retry_at = Some(at);
                Ended::Retry(at)
            }
        }
    }

    /// Whether a send in flight must end before every follower has heard of `change`, or failed
    /// to.
    pub fn waiting(&self, change: u64, now: Millis) -> bool {
        self.each.values().any(|track| track.told < change && self.in_flight(track, now))
    }

    /// When the next failed send is due again.
    pub fn retry_at(&self) -> Option<Millis> {
        let late = self.each.values().filter(|track| track.told < self.change);
        late.filter_map(|track| track.retry_at).min()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const WAIT: Millis = 2_000;

    fn standing(version: u64) -> Standing {
        let point = Point { rev: 1, version, rewrites: 0 };
        Standing { point, state: Json::from(version), merging: false, at: version }
    }

    fn told(sockets: u64) -> Sent {
        Sent::Told { sockets: Some(sockets) }
    }

    #[test]
    fn the_newer_standing_is_told_by_its_point_and_by_its_time_across_revisions() {
        let held = standing(5);
        assert!(standing(6).supersedes(&held));
        assert!(!standing(4).supersedes(&held));
        assert!(!held.supersedes(&held));
        // At one point, a merge that ended is news.
        let mut later = Standing { at: 9, ..held.clone() };
        assert!(later.supersedes(&held));
        // A rewrite's swap keeps the version.
        later.point.rewrites = 1;
        assert!(later.supersedes(&held));
        assert!(!held.supersedes(&later));
        // Another revision, forwards or back, by the time it was read.
        let rolled = Standing { point: Point { rev: 2, version: 1, rewrites: 0 }, ..later.clone() };
        assert!(rolled.supersedes(&held));
        let same = Standing { at: held.at, ..rolled.clone() };
        assert!(same.supersedes(&held) && !held.supersedes(&same));
        assert!(!Standing { at: 1, ..rolled }.supersedes(&held));
    }

    #[test]
    fn one_send_is_in_flight_and_the_next_covers_every_change_since() {
        let limits = Limits::default();
        let mut followers = Followers::new([Follower::Relay(0)], WAIT);
        assert!(followers.due(0), "an instance that starts tells everyone");
        let first = followers.start(&standing(1), 0);
        assert_eq!(first.len(), 1);
        followers.changed();
        followers.changed();
        assert!(!followers.due(1), "one is in flight");
        let goal = followers.change();
        assert!(followers.waiting(goal, 1));
        assert_eq!(followers.ended(first[0], &standing(1), told(2), &limits, 2), Ended::Done);
        assert!(!followers.waiting(goal, 2), "nothing is in flight: it is due");
        let next = followers.start(&standing(3), 2);
        assert_eq!(next.len(), 1);
        followers.ended(next[0], &standing(3), told(2), &limits, 3);
        assert!(!followers.due(3));
        // A transaction that did not move the key sends nothing.
        followers.changed();
        assert!(followers.due(4));
        assert!(followers.start(&standing(3), 4).is_empty());
        assert!(!followers.due(4));
    }

    /// A merge's last step may apply nothing: its end is a change all the same.
    #[test]
    fn the_end_of_a_merge_is_told_though_the_point_has_not_moved() {
        let mut followers = Followers::new([Follower::Root], WAIT);
        let merging = Standing { merging: true, ..standing(3) };
        let first = followers.start(&merging, 0);
        let taken = Sent::Told { sockets: None };
        followers.ended(first[0], &merging, taken, &Limits::default(), 1);
        followers.changed();
        assert!(followers.start(&merging, 2).is_empty(), "nothing changed");
        followers.changed();
        assert_eq!(followers.start(&standing(3), 3).len(), 1);
    }

    #[test]
    fn a_failed_send_waits_out_its_backoff_then_goes_again() {
        let limits = Limits::default();
        let mut followers = Followers::new([Follower::Root], WAIT);
        let failed = Sent::Failed { retryable: true };
        let mut now = 0;
        for attempt in 1..=3 {
            let sends = followers.start(&standing(1), now);
            assert_eq!(sends.len(), 1, "attempt {attempt}");
            let goal = followers.change();
            let Ended::Retry(at) = followers.ended(sends[0], &standing(1), failed, &limits, now)
            else {
                panic!("a failed send is retried")
            };
            assert_eq!(at, now + limits.backoff(attempt));
            assert_eq!(followers.retry_at(), Some(at));
            followers.changed();
            assert!(!followers.due(at - 1), "a follower that is down holds up no other change");
            assert!(!followers.waiting(goal, now));
            assert!(followers.due(at));
            now = at;
        }
        let sends = followers.start(&standing(1), now);
        let refused = Sent::Failed { retryable: false };
        let ended = followers.ended(sends[0], &standing(1), refused, &limits, now);
        assert_eq!(ended, Ended::Refused);
        assert_eq!((followers.retry_at(), followers.due(now)), (None, false));
        followers.changed();
        let sends = followers.start(&standing(1), now);
        followers.ended(sends[0], &standing(1), Sent::Told { sockets: None }, &limits, now);
        assert_eq!((followers.retry_at(), followers.due(now)), (None, false));
        assert!(!followers.is_empty(), "a partition always has its root");
    }

    #[test]
    fn a_relay_without_sockets_leaves_unless_it_joined_meanwhile() {
        let limits = Limits::default();
        let mut followers = Followers::new([Follower::Relay(3)], WAIT);
        let sends = followers.start(&standing(1), 0);
        followers.joined(3, &standing(1));
        assert_eq!(followers.ended(sends[0], &standing(1), told(0), &limits, 1), Ended::Done);
        assert!(!followers.is_empty());
        followers.changed();
        let sends = followers.start(&standing(2), 2);
        assert_eq!(followers.ended(sends[0], &standing(2), told(0), &limits, 3), Ended::Left(3));
        assert!(followers.is_empty());
    }

    #[test]
    fn a_send_whose_caller_was_cancelled_is_begun_again() {
        let mut followers = Followers::new([Follower::Root], WAIT);
        assert_eq!(followers.start(&standing(1), 0).len(), 1);
        assert!(!followers.due(2 * WAIT - 1));
        assert!(followers.due(2 * WAIT));
        assert_eq!(followers.start(&standing(1), 2 * WAIT).len(), 1);
    }

    /// A relay, as far as the key is concerned: the standing it holds, its sockets and what each
    /// was sent last, and the joins it waits on.
    #[derive(Default)]
    struct Relay {
        held: Option<Standing>,
        sockets: Vec<Option<u64>>,
        joining: usize,
    }

    impl Relay {
        fn show(&mut self) {
            let version = self.held.as_ref().map(|held| held.point.version);
            for socket in &mut self.sockets {
                *socket = version.max(*socket);
            }
        }
    }

    /// The key and its relays under a random schedule of changes, sends and joins, each cut into
    /// its halves, with lost calls, lost answers and restarts of either. Once quiet, every
    /// socket holds the key's last version, and no relay with a socket is left out.
    #[test]
    fn any_schedule_ends_with_every_watcher_at_the_keys_last_state() {
        enum Flight {
            /// To the relay: the standing it carries, from an instance of the key.
            Push(Sending, Standing, u64),
            /// Back at the key's instance: one that is gone hears nothing.
            Answer(Sending, Standing, Sent, u64),
            /// A join on its way to the key, from an instance of the relay.
            Join(u32, u64),
            /// Its answer on the way back.
            Joined(u32, u64, Standing),
        }
        let limits = Limits::default();
        for seed in 0..2_000u64 {
            let mut state = seed;
            let mut roll = |n: u64| {
                state = state
                    .wrapping_mul(6_364_136_223_846_793_005)
                    .wrapping_add(1_442_695_040_888_963_407);
                (state >> 33) % n
            };
            let mut rows: std::collections::BTreeSet<u32> = Default::default();
            let mut followers = Followers::new([], WAIT);
            let (mut version, mut now, mut key) = (0u64, 0, 0u64);
            // Which instance of each relay asked: an answer to one that is gone is lost.
            let mut lives = [0u64; 2];
            let mut relays = [Relay::default(), Relay::default()];
            let mut flights: Vec<Flight> = Vec::new();
            for step in 0..400 {
                let quiet = step >= 60;
                now += roll(700);
                match roll(if quiet { 5 } else { 9 }) {
                    0..=2 if !flights.is_empty() => {
                        let index = usize::try_from(roll(flights.len() as u64)).unwrap();
                        let lost = !quiet && roll(5) == 0;
                        match flights.swap_remove(index) {
                            Flight::Push(sending, sent, from) if lost => {
                                flights.push(Flight::Answer(
                                    sending,
                                    sent,
                                    Sent::Failed { retryable: true },
                                    from,
                                ))
                            }
                            Flight::Push(sending, sent, from) => {
                                let Follower::Relay(n) = sending.to else { unreachable!() };
                                let relay = &mut relays[n as usize];
                                sent.clone().hold_in(&mut relay.held);
                                relay.show();
                                let sockets = (relay.sockets.len() + relay.joining) as u64;
                                if sockets == 0 {
                                    relay.held = None;
                                }
                                let answer = match !quiet && roll(5) == 0 {
                                    true => Sent::Failed { retryable: true },
                                    false => told(sockets),
                                };
                                flights.push(Flight::Answer(sending, sent, answer, from));
                            }
                            Flight::Answer(_, _, _, from) if from != key => {}
                            Flight::Answer(sending, sent, answer, _) => {
                                match followers.ended(sending, &sent, answer, &limits, now) {
                                    Ended::Left(n) => {
                                        rows.remove(&n);
                                    }
                                    Ended::Done | Ended::Retry(_) | Ended::Refused => {}
                                }
                            }
                            Flight::Join(n, life) if lost => {
                                // The watcher sees its open fail.
                                if lives[n as usize] == life {
                                    relays[n as usize].joining -= 1;
                                }
                            }
                            Flight::Join(n, life) => {
                                rows.insert(n);
                                followers.joined(n, &standing(version));
                                flights.push(Flight::Joined(n, life, standing(version)));
                            }
                            Flight::Joined(n, life, sent) => {
                                let relay = &mut relays[n as usize];
                                if lives[n as usize] == life {
                                    relay.joining -= 1;
                                    sent.hold_in(&mut relay.held);
                                    relay.sockets.push(None);
                                    relay.show();
                                }
                            }
                        }
                    }
                    0..=4 => {
                        if followers.due(now) {
                            let sent = standing(version);
                            for sending in followers.start(&sent, now) {
                                flights.push(Flight::Push(sending, sent.clone(), key));
                            }
                        }
                    }
                    5 => {
                        version += 1;
                        followers.changed();
                    }
                    6 => {
                        // A watcher opens: at a relay that holds the state, at once.
                        let n = u32::try_from(roll(2)).unwrap();
                        let relay = &mut relays[n as usize];
                        if relay.held.is_some() {
                            relay.sockets.push(None);
                            relay.show();
                        } else {
                            relay.joining += 1;
                            flights.push(Flight::Join(n, lives[n as usize]));
                        }
                    }
                    7 => {
                        relays[usize::try_from(roll(2)).unwrap()].sockets.pop();
                    }
                    _ if roll(3) == 0 => {
                        // The key's instance dies, and its sends' answers with it.
                        followers = Followers::new(rows.iter().map(|n| Follower::Relay(*n)), WAIT);
                        key += 1;
                    }
                    _ => {
                        // A relay hibernates: its sockets stay, its memory does not.
                        let n = usize::try_from(roll(2)).unwrap();
                        if relays[n].joining == 0 {
                            relays[n].held = None;
                        } else {
                            lives[n] += 1;
                            relays[n] = Relay {
                                sockets: std::mem::take(&mut relays[n].sockets),
                                ..Relay::default()
                            };
                        }
                    }
                }
                if quiet && flights.is_empty() {
                    match followers.retry_at() {
                        Some(at) => now = now.max(at),
                        None if !followers.due(now) => break,
                        None => {}
                    }
                }
            }
            assert!(flights.is_empty(), "seed {seed} did not settle");
            for (n, relay) in relays.iter().enumerate() {
                for socket in &relay.sockets {
                    assert_eq!(*socket, Some(version), "seed {seed}, relay {n}, rows {rows:?}");
                }
            }
        }
    }
}
