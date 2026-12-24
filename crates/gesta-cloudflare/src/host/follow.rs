//! A view key's followers, the object's side ([`gesta_host::follow`]): the pushes a key sends its
//! relays, the reports a partition sends its root, a relay's joins, and what a root asks its
//! partitions. Each is a direct call to another object of the class.
//!
//! What a follower was told lives in the instance. A delivery and an alarm tell every follower
//! before they end, so an instance that stops short of it leaves its caller unanswered: the
//! caller tries again, and the next instance tells everyone.

use std::{cell::Cell, pin::pin, rc::Rc, time::Duration};

use futures_util::future::{join_all, select};
use gesta_core::{Address, Millis, ObjectKind};
use gesta_host::{
    Applied, HostError, Token,
    follow::{
        Ended, Follow, Followed, Follower, Followers, Pushed, Report, Sending, Sent, Standing,
    },
};
use serde::{Serialize, de::DeserializeOwned};
use worker::{Delay, Method, console_error};

use super::{Failure, Host, now, roll};
use crate::protocol::{self, CallError, call};

/// Counts a watch being opened at a relay until its socket is accepted, or its request ends.
pub(super) struct Opening<'a>(&'a Cell<u64>);

impl<'a> Opening<'a> {
    pub(super) fn new(count: &'a Cell<u64>) -> Self {
        count.set(count.get().saturating_add(1));
        Self(count)
    }
}

impl Drop for Opening<'_> {
    fn drop(&mut self) {
        self.0.set(self.0.get().saturating_sub(1));
    }
}

fn millis(duration: Duration) -> Millis {
    u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
}

impl Host {
    /// Run `f` on the object's followers, read from its tables once an instance.
    fn with_followers<T>(&self, f: impl FnOnce(&mut Followers) -> T) -> Result<T, Failure> {
        if self.followers.borrow().is_none() {
            let (list, _) = self.transact(|db, object| object.followers(db).map(Applied::new))?;
            // The longest send is a report.
            let followers = Followers::new(list, millis(self.report_timeout()));
            *self.followers.borrow_mut() = Some(followers);
        }
        let mut followers = self.followers.borrow_mut();
        let followers = followers
            .as_mut()
            .ok_or_else(|| Failure::Internal("followers were just read".into()))?;
        Ok(f(followers))
    }

    /// How long a report may take: the root answers it once it has told its own relays.
    fn report_timeout(&self) -> Duration {
        self.config.push_timeout * 2
    }

    /// A transaction wrote: the object's followers may have to hear of it.
    pub(super) fn moved(&self) {
        // Not read yet, or read by an instance that knows of no change: all are due anyway.
        if let Some(followers) = self.followers.borrow_mut().as_mut() {
            followers.changed();
        }
    }

    /// When a failed send is due again: no alarm is set later than it ([`Host::transact`]).
    pub(super) fn follow_floor(&self) -> Option<Millis> {
        self.followers.borrow().as_ref().and_then(Followers::retry_at)
    }

    /// Tell the object's followers where it stands: until each has heard of its changes so far,
    /// or failed to, with the alarm armed to try again. Whatever fails here is logged, never the
    /// caller's failure.
    pub(super) async fn tell(&self) {
        if let Err(failure) = self.tell_all().await {
            console_error!("{}: cannot tell its followers: {}", self.label(), failure.describe());
        }
    }

    /// After a call that seldom writes: tell the followers if it did (a read that refolded the
    /// object, say). A call that wrote nothing never waits for the pushes of one that did.
    pub(super) async fn tell_if(&self, wrote: bool) {
        if wrote {
            self.tell().await;
        }
    }

    /// The alarm's step: tell the followers, and keep the alarm for a push still to be tried
    /// again. The alarm that fired may have been its own, set earlier for another job.
    pub(super) async fn tell_step(&self) {
        self.tell().await;
        if let Some(at) = self.follow_floor() {
            self.arm(at);
        }
    }

    async fn tell_all(&self) -> Result<(), Failure> {
        let kind = self.object()?.address().kind;
        if !matches!(kind, ObjectKind::View | ObjectKind::Part) {
            return Ok(());
        }
        let goal = self.with_followers(|followers| followers.change())?;
        loop {
            let ended = self.told.next();
            let at = now();
            if self.with_followers(|followers| followers.due_for(goal, at))? {
                let standing =
                    match self.tx(move |db, object| object.standing(db, at).map(Applied::new)) {
                        Ok(standing) => Rc::new(standing),
                        // The refold runs in the alarm, which tells the followers after it.
                        Err(Failure::Host(HostError::Refolding { .. })) => return Ok(()),
                        Err(failure) => return Err(failure),
                    };
                let sends = self.with_followers(|followers| followers.start(&standing, at))?;
                join_all(sends.into_iter().map(|sending| self.send(sending, &standing))).await;
                continue;
            }
            if !self.with_followers(|followers| followers.waiting(goal, at))? {
                return Ok(());
            }
            // Another call's sends carry this one's changes, or must end before they can go.
            select(pin!(ended), pin!(Delay::from(self.config.push_timeout))).await;
        }
    }

    /// One send, from its call to its end.
    async fn send(&self, sending: Sending, standing: &Standing) {
        let sent = self.send_standing(sending.to, standing).await;
        let (at, limits) = (now(), self.config.limits);
        let ended =
            self.with_followers(|followers| followers.ended(sending, standing, sent, &limits, at));
        match ended {
            Ok(Ended::Done) => {}
            Ok(Ended::Left(relay)) => {
                if let Err(failure) = self.transact(move |db, object| object.unfollow(db, relay)) {
                    // Its row stays: the next push finds it without sockets again.
                    console_error!(
                        "{}: cannot remove relay {relay}: {}",
                        self.label(),
                        failure.describe()
                    );
                }
            }
            Ok(Ended::Retry(when)) => self.arm(when),
            Ok(Ended::Refused) => {
                console_error!("{}: {:?} refused its state", self.label(), sending.to);
            }
            Err(failure) => {
                console_error!("{}: a push was lost: {}", self.label(), failure.describe());
            }
        }
        self.told.applied();
    }

    /// Call follower `to` with `standing`, under the faults of a lane's delivery: like one, it is
    /// tried again until it succeeds.
    async fn send_standing(&self, to: Follower, standing: &Standing) -> Sent {
        let failed = |failure: Failure| {
            console_error!("{}: a push failed: {}", self.label(), failure.describe());
            Sent::Failed { retryable: true }
        };
        let object = match self.object() {
            Ok(object) => object,
            Err(failure) => return failed(failure),
        };
        let address = object.address();
        let target = match to {
            Follower::Relay(relay) => Address::relay(address.name.as_str(), relay, &address.key),
            Follower::Root => address.viewed(),
        };
        let faults = &self.config.faults;
        let aimed = object.model().object_name(&target);
        let struck = |probability: f64| faults.aimed_at(&aimed) && roll(probability);
        if struck(faults.fail_delivery) || struck(faults.overloaded) {
            return Sent::Failed { retryable: true };
        }
        let sent = match to {
            Follower::Relay(_) => {
                let wait = self.config.push_timeout;
                self.call_peer::<_, Pushed>(&target, protocol::PUSH, standing, wait)
                    .await
                    .map(|pushed| Some(pushed.sockets))
            }
            Follower::Root => {
                let Some((part, parts)) = object.part_of() else {
                    return Sent::Failed { retryable: false };
                };
                let report = Report { part, parts, standing: standing.clone() };
                let wait = self.report_timeout();
                self.call_peer::<_, ()>(&target, protocol::REPORT, &report, wait)
                    .await
                    .map(|()| None)
            }
        };
        match sent {
            Ok(_) if struck(faults.lose_ack) => Sent::Failed { retryable: true },
            Ok(sockets) => Sent::Told { sockets },
            Err(error) => {
                if !error.retryable() {
                    console_error!("{}: {to:?} answered {error}", self.label());
                }
                Sent::Failed { retryable: error.retryable() }
            }
        }
    }

    /// Call another object of the class.
    async fn call_peer<B: Serialize, R: DeserializeOwned>(
        &self,
        target: &Address,
        path: &str,
        body: &B,
        wait: Duration,
    ) -> Result<R, CallError> {
        let transport = |failure: Failure| CallError::Transport(failure.describe());
        let name = self.model().map_err(transport)?.object_name(target);
        let namespace = self.namespace().map_err(transport)?;
        let stub = namespace.get_by_name(&name).map_err(|e| CallError::Transport(e.to_string()))?;
        call(&stub, Method::Post, path, Some(body), wait).await
    }

    /// Answer a relay that joins this key, or the root of a partition's key: wait for the token
    /// if one was given, then say where the object stands.
    pub(super) async fn follow(&self, ask: Follow) -> Result<Followed, Failure> {
        let after = ask.after.as_deref().map(Token::decode).transpose();
        let after = after.map_err(|e| Failure::BadRequest(e.to_string()))?;
        let caught_up = match after {
            Some(token) => {
                let wait = ask.wait.map_or(self.config.read_wait, Duration::from_millis);
                Some(self.caught_up_within(Rc::new(token), wait).await?)
            }
            None => {
                self.ask_stale_parts().await?;
                None
            }
        };
        let at = now();
        // Read before the relay's row is there: a relay it lists is one the key knew.
        self.with_followers(|_| ())?;
        // A refold here is a change of the object; the relay's row is not. No other call runs
        // between the two, nor before the relay is counted as joined.
        let (_, wrote) =
            self.tx_wrote(move |db, object| object.standing(db, at).map(Applied::new))?;
        let (relay, held) = (ask.relay, ask.held);
        let (standing, _) = self.transact(move |db, object| object.follow(db, relay, held, at))?;
        if let (Some(relay), Some(standing)) = (relay, &standing) {
            self.with_followers(|followers| followers.joined(relay, standing))?;
        }
        self.tell_if(wrote).await;
        Ok(Followed { standing, caught_up })
    }

    /// At a relay: the key stands at `standing`, unless a later one is held.
    fn hold(&self, standing: Standing) {
        standing.hold_in(&mut self.held.borrow_mut());
    }

    /// At a relay: a push of the key's standing. Its watchers are sent it. With no socket, open
    /// or opening, the relay forgets it, so that its next watcher joins the key again.
    pub(super) fn pushed(&self, standing: Standing) -> Result<Pushed, Failure> {
        if self.object()?.address().kind != ObjectKind::Relay {
            let message = "a push to a relay";
            return Err(HostError::WrongMessage { object: self.label(), message }.into());
        }
        self.hold(standing);
        self.push();
        let open = u64::try_from(self.open_sockets()?.len()).unwrap_or(u64::MAX);
        let sockets = open.saturating_add(self.opening.get());
        if sockets == 0 {
            *self.held.borrow_mut() = None;
        }
        Ok(Pushed { sockets })
    }

    /// At a relay: join the key, once it has caught up with `after`. Whether it did, if asked.
    pub(super) async fn join(&self, after: Option<&Token>) -> Result<Option<bool>, Failure> {
        let object = self.object()?;
        let Some((relay, key)) = object.address().serves() else {
            return Err(Failure::Internal("only a relay joins a key".into()));
        };
        let mut wait = self.config.call_timeout;
        if after.is_some() {
            wait += self.config.read_wait;
        }
        let after = after.map(Token::encode);
        let ask = Follow { relay: Some(relay), after, ..Follow::default() };
        let followed: Followed =
            self.call_peer(&key, protocol::FOLLOW, &ask, wait).await.map_err(Failure::Call)?;
        if let Some(standing) = followed.standing {
            self.hold(standing);
        }
        Ok(followed.caught_up)
    }

    /// Before a root answers without a token: ask the partitions whose last report is of another
    /// revision.
    pub(super) async fn ask_stale_parts(&self) -> Result<(), Failure> {
        self.ask_parts(None, Duration::ZERO).await.map(|_| ())
    }

    /// At a root: ask the partitions `token` names, each to wait up to `wait` for it, and those
    /// whose last report is of another revision, and take their answers as reports. Whether each
    /// caught up. True at once at any other object.
    pub(super) async fn ask_parts(
        &self,
        token: Option<Rc<Token>>,
        wait: Duration,
    ) -> Result<bool, Failure> {
        let Some(parts) = self.object()?.root_of() else { return Ok(true) };
        let named = token.clone();
        let asked =
            self.tx(move |db, object| object.parts_to_ask(db, named.as_deref()).map(Applied::new))?;
        let after = token.map(|token| token.encode());
        let timeout = self.config.call_timeout + wait;
        let asks = asked.iter().map(|(part, held)| {
            let ask = Follow {
                relay: None,
                after: after.clone(),
                wait: after.is_some().then(|| millis(wait)),
                held: *held,
            };
            async move {
                self.call_peer::<_, Followed>(part, protocol::FOLLOW, &ask, timeout).await
            }
        });
        let (mut caught_up, mut wrote, mut failed) = (true, false, None);
        for ((address, _), answer) in asked.iter().zip(join_all(asks).await) {
            let followed = match answer {
                Ok(followed) => followed,
                Err(error) => {
                    failed = Some(error);
                    continue;
                }
            };
            caught_up &= followed.caught_up.unwrap_or(true);
            let (Some(standing), Some((part, _))) = (followed.standing, address.serves()) else {
                continue;
            };
            let report = Report { part, parts, standing };
            wrote |= self.tx_wrote(move |db, object| object.reported(db, &report))?.1;
        }
        self.tell_if(wrote).await;
        match failed {
            Some(error) => Err(Failure::Call(error)),
            None => Ok(caught_up),
        }
    }

    /// Open a state watch at this relay: join the key if the relay does not hold its state, or
    /// if the watch waits for a token.
    pub(super) async fn join_for_watch(
        &self,
        after: Option<&Token>,
    ) -> Result<Option<bool>, Failure> {
        let holds = self.held.borrow().is_some();
        match after.is_some() || !holds {
            true => self.join(after).await,
            false => Ok(None),
        }
    }

    /// Whether this object is a relay.
    pub(super) fn is_relay(&self) -> Result<bool, Failure> {
        Ok(self.object()?.address().kind == ObjectKind::Relay)
    }
}
