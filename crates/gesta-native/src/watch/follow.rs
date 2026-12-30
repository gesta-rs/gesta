//! Local follower calls use separate turns, but no transport or await. Only failed sends
//! need retained tracking. After a cold start the durable rows identify everyone to tell.

use gesta_core::{Address, ObjectKind};
use gesta_host::driver::Job;
use gesta_host::driver::watch::{self, Tell};
use gesta_host::follow::{Ended, Follower, Followers, HotStatus, Report, Sent, Standing};
use gesta_host::observe::{Fact, Outcome};
use gesta_host::{HostError, Object, Token};

#[cfg(feature = "test-hooks")]
use crate::scheduler::roll;
use crate::{Native, failure, now};

impl Native {
    /// A view key's joined relays and most recent partition reports.
    pub async fn hot_status(&self, target: &Address) -> Result<HotStatus, HostError> {
        let key = self.address(target, Some(ObjectKind::View))?;
        self.read_tx(&key, |db, object| object.hot_status(db))
    }

    /// Refresh stale reports as well as the partitions reached by the token. The caller
    /// subscribes to commits and repeats this check when it has a wait budget.
    pub(crate) fn ask_parts(&self, key: &str, token: Option<&Token>) -> Result<bool, HostError> {
        let Some(parts) = self.object(key)?.root_of() else { return Ok(true) };
        let asked = self.read_tx(key, |db, object| object.parts_to_ask(db, token))?;
        let mut ready = true;
        for (address, held) in asked {
            let name = self.model.object_name(&address);
            let (part, _) = address.serves().ok_or_else(|| failure("not a partition"))?;
            let standing = self.read_tx(&name, |db, object| {
                if let Some(token) = token {
                    ready &= object.caught_up(db, token)?;
                }
                Ok(object.follow(db, None, held, now())?.value)
            })?;
            if let Some(standing) = standing {
                let report = Report { part, parts, standing };
                self.tx(key, |db, object| object.reported(db, &report))?;
            }
        }
        Ok(ready)
    }

    pub(super) fn join_relay(&self, key: &str, relay: u32) -> Result<Standing, HostError> {
        let standing = self
            .tx(key, |db, object| object.follow(db, Some(relay), None, now()))?
            .ok_or_else(|| failure("a relay join without a standing"))?;
        if let Some(followers) = self.watches.retries.borrow_mut().get_mut(key) {
            followers.joined(relay, &standing);
        }
        Ok(standing)
    }

    fn push_relay(&self, name: &str, standing: &Standing) -> u64 {
        {
            let mut groups = self.watches.groups.borrow_mut();
            let Some(group) = groups.get_mut(name) else { return 0 };
            standing.clone().hold_in(&mut group.held);
        }
        self.push_watches(name);
        let mut groups = self.watches.groups.borrow_mut();
        let Some(group) = groups.get_mut(name) else { return 0 };
        let open = group.open();
        // Joins and registration happen in one synchronous turn, never in flight here.
        watch::relay_sockets(&mut group.held, open, 0)
    }

    fn send_standing(&self, object: &Object, to: Follower, standing: &Standing) -> Sent {
        #[cfg(feature = "test-hooks")]
        if roll("GESTA_FAULT_OVERLOADED") || roll("GESTA_FAULT_DELIVER") {
            return Sent::Failed { retryable: true };
        }
        let target = self.model.object_name(&watch::target(object.address(), to));
        let sent = match to {
            Follower::Relay(_) => Sent::Told { sockets: Some(self.push_relay(&target, standing)) },
            Follower::Root => {
                let Some((part, parts)) = object.part_of() else {
                    return Sent::Failed { retryable: false };
                };
                let report = Report { part, parts, standing: standing.clone() };
                // The root commits its own follower wake before acknowledging the report.
                match self.tx(&target, |db, root| root.reported(db, &report)) {
                    Ok(()) => Sent::Told { sockets: None },
                    Err(error) => {
                        eprintln!("gesta.follower.report_failed");
                        Sent::Failed { retryable: error.retryable() }
                    }
                }
            }
        };
        #[cfg(feature = "test-hooks")]
        if matches!(sent, Sent::Told { .. }) && roll("GESTA_FAULT_ACK") {
            return Sent::Failed { retryable: true };
        }
        sent
    }

    pub(crate) async fn follow_step(&self, name: &str) -> Result<(), HostError> {
        let object = self.object(name)?;
        if !matches!(object.address().kind, ObjectKind::Part | ObjectKind::View) {
            return Ok(());
        }
        let previous = self.watches.retries.borrow_mut().remove(name);
        let mut followers = match previous {
            Some(mut followers) => {
                followers.changed();
                followers
            }
            None => {
                let list = self.observe(name, |db, object| object.followers(db))?;
                Followers::new(list, 0)
            }
        };
        let at = now();
        if let Tell::ReadStanding = watch::tell(&followers, followers.change(), at) {
            let standing = match self.read_tx(name, |db, object| object.standing(db, at)) {
                Ok(standing) => standing,
                // A staged refold or the next partition report owns the wake.
                Err(HostError::Refolding { .. }) => return Ok(()),
                Err(error) => return Err(error),
            };
            for sending in followers.start(&standing, at) {
                let start = self.telemetry.start();
                #[cfg(feature = "telemetry")]
                let span = self.telemetry.activity(Job::Followers.span());
                #[cfg(feature = "telemetry")]
                let sent =
                    span.during(async { self.send_standing(&object, sending.to, &standing) }).await;
                #[cfg(not(feature = "telemetry"))]
                let sent = self.send_standing(&object, sending.to, &standing);
                if let Some(start) = start {
                    let outcome = Outcome::follower(&sent);
                    #[cfg(feature = "telemetry")]
                    span.outcome(outcome);
                    self.telemetry.emit(Fact::Progress {
                        job: Job::Followers,
                        outcome,
                        elapsed: start.elapsed(),
                        items: (outcome == Outcome::Succeeded).then_some(1),
                    });
                }
                if let Ended::Left(relay) =
                    followers.ended(sending, &standing, sent, &self.limits, now())
                {
                    self.observe(name, |db, object| object.unfollow(db, relay).map(|_| ()))?;
                }
            }
        }
        if let Some(retry) = followers.retry_at() {
            self.watches.retries.borrow_mut().insert(name.to_owned(), followers);
            self.arm(name, retry);
        }
        Ok(())
    }
}
