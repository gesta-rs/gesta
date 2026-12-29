//! A view key's followers in memory ([`gesta_host::follow`]): the pushes a key sends its relays,
//! the reports a partition sends its root, a relay's joins, and what a root asks its partitions.
//!
//! A key tells its followers before the call that changed it is answered, as on Cloudflare: one
//! that stops between a commit and its pushes answers nothing, and tells everyone once its caller
//! tries again. For the explorer, telling is a step of its own ([`FOLLOW`]).

use gesta_core::{Address, Millis, ObjectKind};
use gesta_host::driver::{
    earliest,
    watch::{self, Tell},
};
use gesta_host::follow::{Ended, Followed, Follower, Followers, Report, Sending, Sent, Standing};
use gesta_host::{Applied, HostError, Token};
use gesta_host::{
    driver::Job,
    observe::{Fact, Outcome},
};

use super::{Inner, MemoryError, Slot};

/// The step that tells an object's followers, as the explorer names it.
pub(super) const FOLLOW: &str = "follow";

/// How long one send may take. In memory each ends before the next begins.
const WAIT: Millis = 2_000;

/// What an instance holds in its memory for followers and relays: a restart loses it.
#[derive(Default)]
pub(super) struct Following {
    /// The object's followers, once this instance has read them.
    followers: Option<Followers>,
    /// The writes the database had seen when the object's standing could not be read (it must
    /// refold first): nothing is told until another.
    stuck: Option<u64>,
    /// At a relay: the key's standing.
    pub(super) held: Option<Standing>,
    /// At a relay: the watches it is opening.
    opening: u64,
}

impl Slot {
    /// The object's followers, read once an instance.
    fn followers(&mut self) -> Result<&mut Followers, HostError> {
        if self.following.followers.is_none() {
            let kind = self.object.address().kind;
            let list = match kind {
                ObjectKind::View | ObjectKind::Part => {
                    self.read(|db, object| object.followers(db))?
                }
                _ => Vec::new(),
            };
            self.following.followers = Some(Followers::new(list, WAIT));
        }
        self.following
            .followers
            .as_mut()
            .ok_or_else(|| HostError::Corrupt("followers were just read".into()))
    }

    /// Whether relays carry this key's changes to its watchers.
    pub(super) fn relayed(&mut self) -> bool {
        self.object.address().kind == ObjectKind::View
            && self.followers().is_ok_and(|followers| !followers.is_empty())
    }

    /// A transaction committed, having written if `wrote`: its followers may have to hear of it,
    /// and the alarm still stands for a send that failed.
    pub(super) fn moved(&mut self, wrote: bool) {
        let Some(followers) = &mut self.following.followers else { return };
        if wrote {
            followers.changed();
        }
        self.alarm = earliest(self.alarm, followers.retry_at());
    }

    /// Whether a follower is to be told something now.
    pub(super) fn follow_due(&mut self, now: Millis) -> bool {
        let writes = self.db.total_changes();
        self.following.stuck != Some(writes)
            && self.followers().is_ok_and(|followers| followers.due(now))
    }

    /// Whether this instance changed the object, and its followers have yet to hear of it: what a
    /// read or a join tells before it answers.
    pub(super) fn follow_moved(&self) -> bool {
        self.following.followers.as_ref().is_some_and(Followers::moved)
    }

    /// When a failed send is due again.
    pub(super) fn follow_at(&self) -> Option<Millis> {
        self.following.followers.as_ref().and_then(Followers::retry_at)
    }

    /// At a relay: the key stands at `standing`, unless a later one is held.
    fn hold(&mut self, standing: Standing) {
        standing.hold_in(&mut self.following.held);
    }

    /// At a relay: a push of the key's standing. The sockets it holds and is opening; with none
    /// it forgets the standing, so that the next watcher joins again.
    fn pushed(&mut self, standing: &Standing) -> u64 {
        self.hold(standing.clone());
        self.push_watches();
        let open = self.open_sockets();
        watch::relay_sockets(&mut self.following.held, open, self.following.opening)
    }
}

impl Inner {
    /// Tell object `name`'s followers where it stands, until each has heard of its last change
    /// or failed to: the standing read and the sends begun (a step), then each send, a step of
    /// the follower's, and its end, a step of the object's. `false` if a crash struck the object.
    pub(super) fn tell(&mut self, name: &str) -> Result<bool, HostError> {
        let now = self.now;
        let slot = self.slot(name)?;
        if slot.following.stuck == Some(slot.db.total_changes()) {
            return Ok(true);
        }
        let followers = slot.followers()?;
        match watch::tell(followers, followers.change(), now) {
            Tell::ReadStanding => {}
            // Synchronous sends cannot still be running. An interrupted call is lost.
            Tell::Wait => return Ok(false),
            Tell::Finish(retry) => {
                slot.alarm = earliest(slot.alarm, retry);
                return Ok(true);
            }
        }
        let clock = self.clock(name);
        let begun = self.step(name, |inner| {
            let slot = inner.slot(name)?;
            let standing = match slot.tx(|db, object| object.standing(db, clock).map(Applied::new))
            {
                Ok(standing) => standing,
                Err(HostError::Refolding { .. }) => {
                    slot.following.stuck = Some(slot.db.total_changes());
                    return Ok(None);
                }
                Err(error) => return Err(error),
            };
            let sends = slot.followers()?.start(&standing, now);
            Ok(Some((standing, sends)))
        })?;
        let Some(begun) = begun else { return Ok(false) };
        let Some((standing, sends)) = begun else { return Ok(true) };
        for sending in sends {
            let start = self.now;
            let sent = self.send_standing(name, sending.to, &standing);
            self.record(|_| {
                let outcome = sent.as_ref().map_or_else(Outcome::error, Outcome::follower);
                Fact::Progress {
                    job: Job::Followers,
                    outcome,
                    elapsed: std::time::Duration::from_millis(self.now.saturating_sub(start)),
                    items: (outcome == Outcome::Succeeded).then_some(1),
                }
            });
            let sent = sent?;
            let ended = self.step(name, |inner| inner.end_send(name, sending, &standing, sent))?;
            if ended.is_none() {
                return Ok(false);
            }
        }
        // The fired alarm may have covered several retries. Even if every due send
        // succeeded, another follower can still be waiting out a longer backoff.
        let slot = self.slot(name)?;
        slot.alarm = earliest(slot.alarm, slot.follow_at());
        Ok(true)
    }

    fn end_send(
        &mut self,
        name: &str,
        sending: Sending,
        standing: &Standing,
        sent: Sent,
    ) -> Result<(), HostError> {
        let (now, limits) = (self.now, self.limits);
        let slot = self.slot(name)?;
        match slot.followers()?.ended(sending, standing, sent, &limits, now) {
            Ended::Done | Ended::Refused => {}
            Ended::Left(relay) => slot.read(|db, object| object.unfollow(db, relay).map(|_| ()))?,
            Ended::Retry(at) => slot.alarm = earliest(slot.alarm, Some(at)),
        }
        Ok(())
    }

    /// One call to follower `to` of object `name`, under the faults of a delivery.
    fn send_standing(
        &mut self,
        name: &str,
        to: Follower,
        standing: &Standing,
    ) -> Result<Sent, HostError> {
        let target = watch::target(self.slot(name)?.object.address(), to);
        let target = self.model.object_name(&target);
        let failed = Sent::Failed { retryable: true };
        let overloaded = self.faults.overloaded;
        if (self.aimed(&target) && self.roll(overloaded)) || self.fails(&target) {
            return Ok(failed);
        }
        let answer = match to {
            Follower::Relay(_) => {
                self.step(&target, |inner| Ok(Some(inner.slot(&target)?.pushed(standing))))
            }
            Follower::Root => {
                let Some((part, parts)) = self.slot(name)?.object.part_of() else {
                    return Ok(Sent::Failed { retryable: false });
                };
                let report = Report { part, parts, standing: standing.clone() };
                let taken = self.step(&target, |inner| {
                    inner.slot(&target)?.tx(|db, object| object.reported(db, &report))
                });
                // The root tells its own followers before it answers.
                match taken {
                    Ok(Some(())) if self.stepwise || self.tell(&target)? => Ok(Some(None)),
                    Ok(_) => Ok(None),
                    Err(error) => Err(error),
                }
            }
        };
        Ok(match answer {
            Ok(Some(sockets)) if !self.loses_ack(&target) => Sent::Told { sockets },
            Ok(_) => failed,
            Err(error) => Sent::Failed { retryable: error.retryable() },
        })
    }

    /// Relay `relay` (object `name`) joins view key `key`, once the key has caught up with
    /// `after`: where the key stands. The key's transaction is a step, and so is its answer's
    /// arrival.
    pub(super) fn join(
        &mut self,
        name: &str,
        relay: u32,
        key: &str,
        after: Option<&Token>,
    ) -> Result<Option<bool>, MemoryError> {
        self.slot(name)?.following.opening += 1;
        let joined = self.joined(name, relay, key, after);
        let opening = &mut self.slot(name)?.following.opening;
        // A relay that stopped meanwhile is opening nothing: the watcher's request died with it.
        let died = *opening == 0;
        *opening = opening.saturating_sub(1);
        let followed = joined?;
        if let Some(standing) = followed.standing.filter(|_| !died) {
            self.slot(name)?.hold(standing);
            return Ok(followed.caught_up);
        }
        let error = "crash during a join".to_string();
        Err(HostError::Unreachable { object: name.to_string(), error }.into())
    }

    fn joined(
        &mut self,
        name: &str,
        relay: u32,
        key: &str,
        after: Option<&Token>,
    ) -> Result<Followed, MemoryError> {
        let caught_up = match after {
            Some(token) => Some(self.catch_up(key, token)?),
            None => {
                self.ask_parts(key, None)?;
                None
            }
        };
        let now = self.clock(key);
        let standing = self.step(key, |inner| {
            let slot = inner.slot(key)?;
            slot.followers()?;
            // An inline refold is a change. The relay row itself is bookkeeping.
            slot.tx(|db, object| object.standing(db, now).map(Applied::new))?;
            let standing = slot.read(|db, object| {
                object.follow(db, Some(relay), None, now).map(|applied| applied.value)
            })?;
            if let Some(standing) = &standing {
                slot.followers()?.joined(relay, standing);
            }
            slot.record_point();
            Ok(standing)
        })?;
        if let Some(standing) = standing
            && (self.stepwise || !self.slot(key)?.follow_moved() || self.tell(key)?)
            && let Some(standing) = self.step(name, |_| Ok(standing))?
        {
            return Ok(Followed { standing, caught_up });
        }
        Ok(Followed { standing: None, caught_up })
    }

    /// Whether object `name` caught up with `token`, running due alarms until it has or nothing
    /// is due. A root asks the partitions the token names, and takes their standings.
    pub(super) fn catch_up(&mut self, name: &str, token: &Token) -> Result<bool, MemoryError> {
        if self.slot(name)?.object.root_of().is_none() {
            return self.wait_for(name, token);
        }
        if token.overflowed() {
            self.ask_parts(name, None)?;
            return Ok(false);
        }
        let mut caught_up = true;
        for (part, _) in self.parts_to_ask(name, Some(token))? {
            let part = self.model.object_name(&part);
            caught_up &= self.wait_for(&part, token)?;
        }
        self.ask_parts(name, Some(token))?;
        Ok(caught_up)
    }

    fn parts_to_ask(
        &mut self,
        name: &str,
        token: Option<&Token>,
    ) -> Result<Vec<(Address, Option<gesta_host::watch::Point>)>, HostError> {
        self.slot(name)?.tx(|db, object| object.parts_to_ask(db, token).map(Applied::new))
    }

    /// Before root `name` answers: ask the partitions `token` names, and those that last reported
    /// another revision, where they stand, and take their answers as reports. Nothing at any
    /// other object.
    pub(super) fn ask_parts(&mut self, name: &str, token: Option<&Token>) -> Result<(), HostError> {
        for (address, held) in self.parts_to_ask(name, token)? {
            let part = self.model.object_name(&address);
            let now = self.clock(&part);
            let unreachable = || HostError::Unreachable {
                object: part.clone(),
                error: "crash while it was asked".into(),
            };
            let asked = self.step(&part, |inner| {
                let slot = inner.slot(&part)?;
                let numbers = slot.object.part_of();
                let standing = slot.tx(|db, object| object.follow(db, None, held, now))?;
                Ok(numbers.zip(standing))
            })?;
            let Some(((part, parts), standing)) = asked.ok_or_else(unreachable)? else { continue };
            let report = Report { part, parts, standing };
            self.slot(name)?.tx(|db, object| object.reported(db, &report))?;
        }
        Ok(())
    }

    /// Whether `name` has applied what `token` says it was sent, running nothing.
    pub(super) fn has_caught_up(&mut self, name: &str, token: &Token) -> Result<bool, HostError> {
        let mut names = vec![name.to_string()];
        if self.slot(name)?.object.root_of().is_some() {
            let parts = self.parts_to_ask(name, Some(token))?;
            names = parts.iter().map(|(part, _)| self.model.object_name(part)).collect();
        }
        for name in names {
            let caught_up =
                self.slot(&name)?.tx(|db, object| object.caught_up(db, token).map(Applied::new))?;
            if !caught_up {
                return Ok(false);
            }
        }
        Ok(true)
    }
}
