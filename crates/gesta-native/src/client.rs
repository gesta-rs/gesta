//! The local client enters the same object turns as a delivery. Only verified claims
//! enter a turn, and only committed receipts are signed.

use std::time::Duration;

use futures_util::future::try_join_all;
use gesta_core::{Address, Json, ObjectKind, SendMeta, StoredEvent, StreamId, check_command_id};
use gesta_host::{
    Applied, CaughtUp, CommandRequest, CommandResponse, Compacted, DecideRequest, Domain,
    HostError, Object, ProjectionRead, ReadAfter, RewriteRequest, RewriteResponse, SealKeys,
    Snapshot, SqlConn, Token,
    observe::{Declared, Operation, Outcome},
    reveal::Answer,
};
use tokio::{sync::Notify, time::Instant};

use crate::{Native, now};

mod admin;

impl Native {
    pub(crate) fn address(
        &self,
        target: &Address,
        kind: Option<ObjectKind>,
    ) -> Result<String, HostError> {
        let name = self.model.object_name(target);
        if target.key.is_empty()
            || kind.is_some_and(|kind| kind != target.kind)
            || !self.model.contains(target)
            || self.model.parse_object_name(&name).as_ref() != Some(target)
        {
            return Err(HostError::UnknownObject(name));
        }
        self.model.check_object_name(target)?;
        Ok(name)
    }

    fn source(&self, stream: &StreamId) -> Result<String, HostError> {
        self.address(
            &Address::aggregate(&stream.aggregate, &stream.id),
            Some(ObjectKind::Aggregate),
        )
    }

    pub(crate) fn verify_token(&self, token: &Token) -> Result<Token, HostError> {
        self.tokens.verify(self.model.name(), token)
    }

    fn submit(
        &self,
        name: &str,
        payload: &Json,
        work: impl Fn(&dyn SqlConn, &Object, &SealKeys) -> Result<Applied<CommandResponse>, HostError>,
    ) -> Result<CommandResponse, HostError> {
        let plan = self.object(name)?.plan(payload)?;
        let subjects: Vec<_> = plan.named().map(str::to_owned).collect();
        let keys = self.seal_keys(&subjects)?;
        let apply = |db: &dyn SqlConn, object: &Object| work(db, object, &keys);
        let answer = if plan.own() { self.registered(name, apply)? } else { self.tx(name, apply)? };
        self.tokens.sign_response(self.model.name(), answer)
    }

    /// Import already-decided events. Only trusted callers may supply raw marks and stamps.
    pub async fn record(
        &self,
        stream: &StreamId,
        events: Vec<Json>,
        meta: SendMeta,
    ) -> Result<CommandResponse, HostError> {
        self.telemetry
            .serve(
                Operation::Record,
                || Declared::aggregate(&self.model, &stream.aggregate),
                async {
                    check_command_id(&meta.command_id)?;
                    let meta = if meta.after.is_empty() {
                        meta
                    } else {
                        self.tokens.admit(self.model.name(), &meta)?
                    };
                    let name = self.source(stream)?;
                    let payload = Json::Array(events);
                    let Json::Array(events) = &payload else {
                        return Err(HostError::Corrupt("expected an event batch".into()));
                    };
                    self.submit(&name, &payload, |db, object, keys| {
                        object.record_with_keys(db, events, &[], &meta, keys, now())
                    })
                },
                Outcome::command,
            )
            .await
    }

    /// Read stream history, including sealed archive segments.
    pub async fn events(
        &self,
        stream: &StreamId,
        after: u64,
        limit: usize,
    ) -> Result<Vec<StoredEvent>, HostError> {
        let entries = self.history(&self.source(stream)?, after, limit).await?;
        Ok(entries.into_iter().map(|entry| entry.event).collect())
    }

    pub(crate) async fn caught_up(
        &self,
        name: &str,
        verified: &Token,
        expired: impl FnOnce(),
    ) -> Result<bool, HostError> {
        let split = self.object(name)?.root_of().is_some();
        if verified.overflowed() {
            if split {
                self.ask_parts(name, None)?;
            }
            return Ok(false);
        }
        wait(&self.changed, self.read_wait, expired, || {
            let ready = if split {
                self.ask_parts(name, Some(verified))?
            } else {
                self.read_tx(name, |db, object| object.caught_up(db, verified))?
            };
            Ok((ready, ready))
        })
        .await
    }

    pub(crate) async fn projected_if(
        &self,
        projection: &str,
        token: &Token,
        allow: impl FnOnce(&ProjectionRead) -> bool,
    ) -> Result<CaughtUp, HostError> {
        self.telemetry
            .serve(
                Operation::Projected,
                || Declared::projection(&self.model, projection),
                async {
                    let read = self.verify_token(token)?.projection_read(projection)?;
                    if !allow(&read) {
                        return Err(refused(
                            403,
                            format!("cannot read projection {projection} after this token"),
                        ));
                    }
                    self.check_projection(projection)?;
                    let ProjectionRead::Ask(streams) = read else {
                        return Ok((CaughtUp::default(), true));
                    };
                    // A token bounds the fan-out. Wait concurrently, not one full timeout per stream.
                    let expired = std::cell::Cell::new(false);
                    let on_expiry = || {
                        if self.telemetry.enabled() && !expired.replace(true) {
                            self.telemetry
                                .emit(gesta_host::observe::Fact::WaitExpired(Operation::Projected));
                        }
                    };
                    let asks = streams.into_iter().map(|(source, seq)| async move {
                        let name = self.source(&source)?;
                        let answer = wait(&self.changed, self.read_wait, on_expiry, || {
                            let answer = self.read_tx(&name, |db, object| {
                                object.projected(db, projection, seq)
                            })?;
                            Ok((answer.caught_up, answer))
                        })
                        .await?;
                        Ok::<_, HostError>((source, answer))
                    });
                    Ok((CaughtUp::of(try_join_all(asks).await?), false))
                },
                |(answer, overflow)| Outcome::wait(*overflow, answer.caught_up),
            )
            .await
            .map(|(answer, _)| answer)
    }
}

impl Domain for Native {
    type Error = HostError;

    async fn command(
        &self,
        target: &Address,
        request: &CommandRequest,
    ) -> Result<CommandResponse, HostError> {
        self.telemetry
            .serve(
                Operation::Command,
                || Declared::target(&self.model, target),
                async {
                    check_command_id(&request.meta.command_id)?;
                    let request = self.tokens.command(self.model.name(), request)?;
                    let name = self.address(target, Some(ObjectKind::Aggregate))?;
                    self.submit(&name, &request.payload, |db, object, keys| {
                        object.handle_with_keys(db, &request, keys, now())
                    })
                },
                Outcome::command,
            )
            .await
    }

    async fn decision(&self, request: &DecideRequest) -> Result<CommandResponse, HostError> {
        self.telemetry
            .serve(
                Operation::Decision,
                || Declared::decision(&self.model, &request.decision),
                self.decide(request),
                Outcome::command,
            )
            .await
    }

    async fn merge_tokens(&self, left: &Token, right: &Token) -> Result<Token, HostError> {
        self.tokens.merge(self.model.name(), left, right)
    }

    async fn read(&self, target: &Address) -> Result<Snapshot, HostError> {
        self.telemetry
            .serve(
                Operation::Read,
                || Declared::target(&self.model, target),
                async {
                    let name = self.address(target, None)?;
                    if target.kind == ObjectKind::View {
                        self.ask_parts(&name, None)?;
                    }
                    self.read_tx(&name, |db, object| object.read(db))
                },
                |_| Outcome::Succeeded,
            )
            .await
    }

    async fn read_after(&self, target: &Address, token: &Token) -> Result<ReadAfter, HostError> {
        self.telemetry
            .serve(
                Operation::ReadAfter,
                || Declared::target(&self.model, target),
                async {
                    let verified = self.verify_token(token)?;
                    let name = self.address(target, Some(ObjectKind::View))?;
                    let caught_up = self
                        .caught_up(&name, &verified, || {
                            self.telemetry
                                .emit(gesta_host::observe::Fact::WaitExpired(Operation::ReadAfter));
                        })
                        .await?;
                    let snapshot = self.read_tx(&name, |db, object| object.read(db))?;
                    Ok((ReadAfter { snapshot, caught_up }, verified.overflowed()))
                },
                |(answer, overflow)| Outcome::wait(*overflow, answer.caught_up),
            )
            .await
            .map(|(answer, _)| answer)
    }

    async fn projected(&self, projection: &str, token: &Token) -> Result<CaughtUp, HostError> {
        self.projected_if(projection, token, |_| true).await
    }

    async fn reveal(&self, sealed: &[Json]) -> Result<Vec<Answer>, HostError> {
        self.reveal_boxes(sealed)
    }

    async fn forget(&self, subject: &str) -> Result<(), HostError> {
        self.forget_subject(subject)
    }

    async fn rewrite_history(
        &self,
        target: &Address,
        request: &RewriteRequest,
    ) -> Result<RewriteResponse, HostError> {
        check_command_id(&request.id)?;
        let name = self.address(target, Some(ObjectKind::Aggregate))?;
        if !self.model.can_rewrite(&target.name, &request.rewrite) {
            return Err(HostError::UnknownObject(format!(
                "rewrite {} of {}",
                request.rewrite, target.name
            )));
        }
        let subjects = self.read_tx(&name, |db, object| object.rewrite_subjects(db, request))?;
        let keys = self.rewrite_keys(&subjects)?;
        let answer = if self.stage.allocated(&name)? {
            wait(
                &self.changed,
                self.read_wait,
                || {},
                || {
                    let answer = self.registered(&name, |db, object| {
                        object.rewrite(db, request, &keys, now())
                    })?;
                    Ok((!matches!(answer, RewriteResponse::Accepted { .. }), answer))
                },
            )
            .await?
        } else {
            // Rewriting an absent instance returns a zero-change receipt without creating it.
            self.read_tx(&name, |db, object| Ok(object.rewrite(db, request, &keys, now())?.value))?
        };
        self.tokens.sign_rewrite(self.model.name(), answer)
    }

    async fn compact_history(&self, target: &Address) -> Result<Compacted, HostError> {
        let name = self.compactable(target)?;
        if !self.stage.allocated(&name)? {
            return Ok(Compacted::default());
        }
        self.tx(&name, |db, object| object.compact(db, now()))
    }
}

fn refused(status: u16, error: String) -> HostError {
    HostError::Answered { object: "client".into(), status, error, retryable: false, defer: None }
}

/// A synchronous check runs after subscribing and never spans the await. Dropping the
/// future removes the subscription. On timeout return a fresh observation, not the one
/// from before the last sleep.
async fn wait<T>(
    changed: &Notify,
    millis: u64,
    expired: impl FnOnce(),
    mut check: impl FnMut() -> Result<(bool, T), HostError>,
) -> Result<T, HostError> {
    let started = Instant::now();
    let budget = Duration::from_millis(millis);
    loop {
        let notified = changed.notified();
        let (done, answer) = check()?;
        let remaining = budget.saturating_sub(started.elapsed());
        if done {
            return Ok(answer);
        }
        if remaining.is_zero() {
            expired();
            return Ok(answer);
        }
        drop(answer);
        if tokio::time::timeout(remaining, notified).await.is_err() {
            expired();
            return check().map(|(_, answer)| answer);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{cell::Cell, pin::pin, task::Poll};

    use futures_util::poll;
    use tokio::sync::Notify;

    use super::wait;

    #[tokio::test]
    async fn a_commit_during_the_check_is_not_lost() {
        let changed = Notify::new();
        let mut point = 0;
        let mut read = pin!(wait(
            &changed,
            60_000,
            || panic!("unexpected expiry"),
            || {
                let seen = point;
                if seen == 0 {
                    point = 1;
                    changed.notify_waiters();
                }
                Ok((seen == 1, seen))
            }
        ));
        assert_eq!(poll!(&mut read), Poll::Ready(Ok(1)));
    }

    #[tokio::test]
    async fn unrelated_commits_do_not_release_a_read() {
        let changed = Notify::new();
        let point = Cell::new(0);
        let mut read = pin!(wait(
            &changed,
            60_000,
            || panic!("unexpected expiry"),
            || Ok((point.get() >= 2, point.get()))
        ));
        assert!(poll!(&mut read).is_pending());
        point.set(1);
        changed.notify_waiters();
        assert!(poll!(&mut read).is_pending());
        point.set(2);
        changed.notify_waiters();
        assert_eq!(poll!(&mut read), Poll::Ready(Ok(2)));
    }
}
