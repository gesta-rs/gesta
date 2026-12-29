//! Decisions over several aggregate instances, committed at all of them or at none
//! ([`gesta_core::Decision`]): the protocol's messages, and [`drive`], the request's side of
//! it, written once for every platform.
//!
//! The **primary** is the involved instance whose object name sorts first; every other one is
//! a **participant**. An **attempt** is one try, named by its `tx`. Its steps:
//!
//! 1. **Read**: each participant answers its state and version ([`Object::decision_read`]).
//! 2. **Decide** and **hold**: the primary decides against every state, its own read in the
//!    same transaction, and holds the plan ([`Object::hold_decision`]).
//! 3. **Prepare**: each participant checks its version is the one read and keeps an intent
//!    ([`Object::prepare_decision`]).
//! 4. **Commit**: the primary records its part and the outcome in one transaction, the commit
//!    point ([`Object::commit_decision`]), or aborts ([`Object::abort_decision`]).
//! 5. **Outcome**: each participant hears it in a lane of its own ([`Message::Decided`]) and
//!    records its part, or lets the intent go.
//!
//! A held instance refuses commands, reads and prepares of other attempts with
//! [`HostError::Held`]. Nothing waits while held, so decisions cannot deadlock. The primary's
//! `decide` job finishes an attempt its request left; a participant whose outcome is late asks
//! the primary ([`Object::decision_outcome`]).
//!
//! [`Object::decision_read`]: crate::Object::decision_read
//! [`Object::hold_decision`]: crate::Object::hold_decision
//! [`Object::prepare_decision`]: crate::Object::prepare_decision
//! [`Object::commit_decision`]: crate::Object::commit_decision
//! [`Object::abort_decision`]: crate::Object::abort_decision
//! [`Object::decision_outcome`]: crate::Object::decision_outcome
//! [`Message::Decided`]: gesta_core::Message::Decided

use std::collections::BTreeMap;

use gesta_core::{DecisionTag, Group, Json, Millis, Model, SendMeta};

use crate::SealKeys;
use serde::{Deserialize, Serialize};

use crate::{CommandResponse, HostError, Limits, Note, Part};

/// A request for a decision: its name, its command and how it was sent.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DecideRequest {
    pub decision: String,
    pub payload: Json,
    pub meta: SendMeta,
}

/// One instance's answer to a read: its state (`None` before its first commit), version and
/// clock, or `Held`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "answer", rename_all = "snake_case")]
pub enum ReadAnswer {
    Read { state: Option<Json>, version: u64, hlc: u64 },
    Held,
}

/// A participant as the request read it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct InstanceRead {
    pub object: String,
    pub state: Option<Json>,
    pub version: u64,
    pub hlc: u64,
}

/// What one instance records if the attempt commits.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PlannedPart {
    pub object: String,
    /// The version read: the part's events are `version + 1` on.
    pub version: u64,
    /// The first event's stamp; the rest follow it, one each.
    pub hlc: u64,
    pub events: Vec<Json>,
}

/// An attempt's plan, held at the primary: every part, in object-name order (the primary's
/// first), and what the receipt answers.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DecisionPlan {
    pub tx: String,
    pub decision: String,
    pub meta: SendMeta,
    /// The command's fingerprint, for the receipt.
    pub fingerprint: String,
    /// When it was held: every part's events carry it as their `at`.
    pub at: Millis,
    pub parts: Vec<PlannedPart>,
    pub reply: Json,
    /// The receipt's consistency token: every part's marks.
    pub token: String,
    /// The receipt's parts.
    pub receipt: Vec<Part>,
    /// The decision's events at each ordered view key reached by two or more of them, by the
    /// key's object name: each part's deliveries there carry its group ([`Group`]).
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub groups: BTreeMap<String, Group>,
    /// What every event of the decision keeps of it, in history.
    pub tag: DecisionTag,
}

impl DecisionPlan {
    /// The primary's object name.
    pub fn primary(&self) -> &str {
        self.parts.first().map_or("", |part| part.object.as_str())
    }

    /// What each participant is asked to prepare.
    pub fn prepares(&self) -> impl Iterator<Item = Prepare> + '_ {
        self.parts.iter().skip(1).map(|part| Prepare {
            tx: self.tx.clone(),
            primary: self.primary().to_string(),
            decision: self.decision.clone(),
            meta: self.meta.clone(),
            fingerprint: self.fingerprint.clone(),
            at: self.at,
            part: part.clone(),
            groups: self.groups.clone(),
            tag: self.tag.clone(),
        })
    }
}

/// What a participant is asked to prepare (`/prepare`): its part of attempt `tx`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Prepare {
    pub tx: String,
    pub primary: String,
    pub decision: String,
    pub meta: SendMeta,
    pub fingerprint: String,
    pub at: Millis,
    pub part: PlannedPart,
    /// The plan's groups: the participant's deliveries to a key in it carry its group.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub groups: BTreeMap<String, Group>,
    /// The plan's tag, which the participant's events keep.
    pub tag: DecisionTag,
}

/// A participant's answer to a prepare.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "answer", rename_all = "snake_case")]
pub enum PrepareAnswer {
    /// It holds the intent (also the answer to a repeat).
    Prepared,
    /// Its version moved since the read.
    Conflict { version: u64 },
    /// It holds another attempt.
    Held,
}

/// The primary's answer to a participant asking about `tx` (`/outcome`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Verdict {
    /// Held, not decided yet: ask again later.
    Pending,
    Committed,
    /// Aborted, or an attempt the primary no longer holds: it forgets one only once every
    /// participant has its outcome, so whoever still asks holds a stray copy.
    Aborted,
}

/// What the primary's hold did.
#[derive(Debug, Clone, PartialEq)]
pub enum Hold {
    /// The command was decided before: its receipt, or a reused id.
    Answered(CommandResponse),
    /// An attempt for this command is held and not decided yet.
    Pending,
    /// The primary takes part in another attempt.
    Held,
    /// `decide` rejected the command. Nothing was written; the rejection stands once a second
    /// read finds every participant unchanged.
    Rejected { rejection: Json },
    /// The plan is held.
    Planned(DecisionPlan),
}

/// Which of an object's decision jobs are due ([`crate::Object::decision_jobs`]).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct DecisionJobs {
    /// The primary's: finish the attempt it holds ([`finish`]).
    pub decide: bool,
    /// The participant's: ask the primary about the intent it holds.
    pub ask: bool,
}

/// What the commit did.
#[derive(Debug, Clone, PartialEq)]
pub enum Finished {
    /// The commit point passed: the receipt.
    Committed(CommandResponse),
    /// The attempt was aborted first (by the primary's job).
    Aborted,
}

/// Who sent a decision. A client's sealed values are sealed at the primary's ingress, with the
/// named subjects' keys the platform fetched; its command id may not use the reserved `~`
/// prefix, and its marks come from a verified token. The model's own decisions (a policy's or
/// saga's, [`gesta_core::Message::Decide`]) carry boxes only, under ids the model derived,
/// and are trusted as a policy's commands are.
#[derive(Clone, Copy)]
pub enum Sender<'a> {
    Client(&'a SealKeys),
    Model,
}

/// The calls a decision's request makes, each answered by one transaction at one object. A
/// platform implements them over its transport; [`drive`] puts them in order.
#[allow(async_fn_in_trait)]
pub trait DecisionCalls {
    /// Total primary attempts, once per answered invocation, including a terminal error.
    fn attempts(&self, _count: u32) {}
    /// A participant explicitly refused prepare because its version changed or it was held.
    fn prepare_conflict(&self) {}

    /// Read a participant (`/decision/read`).
    async fn read(&self, object: &str) -> Result<ReadAnswer, HostError>;
    /// Decide and hold, at the primary. `None`: a participant was held, so only a receipt or a
    /// pending attempt can answer.
    async fn hold(
        &self,
        request: &DecideRequest,
        reads: Option<&[InstanceRead]>,
    ) -> Result<Hold, HostError>;
    /// Prepare a participant (`/prepare`).
    async fn prepare(&self, prepare: &Prepare) -> Result<PrepareAnswer, HostError>;
    /// The commit point, at the primary.
    async fn commit(&self, tx: &str) -> Result<Finished, HostError>;
    /// Abort, at the primary.
    async fn abort(&self, tx: &str) -> Result<(), HostError>;
    /// Wait before attempt `attempt + 1`: about [`backoff`]`(attempt)`, jittered.
    async fn pause(&self, attempt: u32);
}

/// The wait before a decision's next attempt: 10 ms doubling to 250 ms.
pub fn backoff(attempt: u32) -> Millis {
    let doublings = attempt.saturating_sub(1).min(5);
    (10u64 << doublings).min(250)
}

/// The instances a request involves, by object name, sorted: the primary first. Refused with
/// 400 for an unknown decision, a command that does not decode, or more than
/// [`Limits::max_participants`] instances.
pub fn involved(
    model: &Model,
    limits: &Limits,
    request: &DecideRequest,
) -> Result<Vec<String>, HostError> {
    let kit = model.decision(&request.decision).ok_or_else(|| {
        HostError::Kit(gesta_core::KitError::UnknownCommand {
            aggregate: "decisions".into(),
            command: request.decision.clone(),
        })
    })?;
    let mut names: Vec<String> =
        kit.involves(&request.payload)?.iter().map(|address| model.object_name(address)).collect();
    if names.len() > limits.max_participants {
        return Err(HostError::TooManyParticipants {
            participants: names.len(),
            limit: limits.max_participants,
        });
    }
    names.sort();
    Ok(names)
}

/// Run a decision's request: attempts until one commits, is rejected, or answers otherwise.
///
/// An attempt that meets a held or changed instance aborts and tries again after a pause, up to
/// [`Limits::decide_attempts`], then answers [`HostError::Contended`]. A participant refolding
/// or over its storage budget answers as for a command, at once. A request that ends after the
/// hold leaves the attempt to the primary's `decide` job: [`HostError::Pending`].
pub async fn drive(
    model: &Model,
    limits: &Limits,
    request: &DecideRequest,
    calls: &impl DecisionCalls,
) -> Result<CommandResponse, HostError> {
    let names = involved(model, limits, request)?;
    let participants = names.get(1..).unwrap_or_default();
    let attempts = limits.decide_attempts.max(1);
    let mut count = 0;
    let result = async {
        for attempt in 1..=attempts {
            if attempt > 1 {
                calls.pause(attempt - 1).await;
            }
            count = attempt;
            let plan = match hold(request, participants, calls).await? {
                Attempt::Answered(response) => return Ok(response),
                Attempt::Again => continue,
                Attempt::Planned(plan) => plan,
            };
            if let Some(error) = prepare_all(calls, &plan).await {
                calls.abort(&plan.tx).await?;
                match error {
                    Some(error) => return Err(error),
                    None => continue,
                }
            }
            match calls.commit(&plan.tx).await {
                Ok(Finished::Committed(response)) => return Ok(response),
                Ok(Finished::Aborted) => continue,
                Err(error @ HostError::Pending { .. }) => return Err(error),
                Err(error) => {
                    // Refused at the commit point (its part too large): nothing is committed.
                    calls.abort(&plan.tx).await?;
                    return Err(error);
                }
            }
        }
        Err(HostError::Contended { command_id: request.meta.command_id.clone(), attempts })
    }
    .await;
    calls.attempts(count);
    result
}

/// Finish an attempt its request left, as the primary's `decide` job does
/// ([`crate::Object::held_attempt`]): prepare every participant (a repeat answers `Prepared`
/// again), then commit, or abort if one did not prepare. A commit refused at the commit point
/// aborts the attempt too, and answers why.
pub async fn finish(plan: &DecisionPlan, calls: &impl DecisionCalls) -> Result<(), HostError> {
    let prepared = prepare_all(calls, plan).await.is_none();
    match finish_prepared(&plan.tx, prepared, calls).await? {
        None => Ok(()),
        Some(error) => Err(error),
    }
}

/// Finish after the last prepare. `Ok(Some(error))` distinguishes a refused commit that
/// was successfully aborted from an interrupted finish. Never abort a lost commit answer.
pub(crate) async fn finish_prepared(
    tx: &str,
    prepared: bool,
    calls: &impl DecisionCalls,
) -> Result<Option<HostError>, HostError> {
    if !prepared {
        calls.abort(tx).await?;
        return Ok(None);
    }
    match calls.commit(tx).await {
        Ok(_) => Ok(None),
        Err(error @ HostError::Pending { .. }) => Err(error),
        Err(error) => {
            calls.abort(tx).await?;
            Ok(Some(error))
        }
    }
}

/// The participants of a policy's or saga's decision delivered to `at`
/// ([`gesta_core::Message::Decide`]): refused unless `at` is its primary, which a sender
/// computes as every platform does.
pub fn participants_at(
    model: &Model,
    limits: &Limits,
    request: &DecideRequest,
    at: &str,
) -> Result<Vec<String>, HostError> {
    let names = involved(model, limits, request)?;
    if names.first().map(String::as_str) != Some(at) {
        return Err(HostError::WrongMessage {
            object: at.into(),
            message: "a decision it is not the primary of",
        });
    }
    Ok(names.into_iter().skip(1).collect())
}

/// How a delivered decision's answer acknowledges its delivery: its sender (a saga) hears a
/// receipt or a rejection as a command's, under the decision's command name. A reused id fails
/// the delivery. One decided before a delete blanked its receipt was applied: it is a duplicate.
pub fn note(
    model: &Model,
    request: &DecideRequest,
    response: Result<CommandResponse, HostError>,
) -> Result<Note, HostError> {
    let response = match response {
        Err(HostError::ReceiptDeleted { .. }) => return Ok(Note::Duplicate),
        response => response?,
    };
    match response {
        CommandResponse::Accepted { receipt } => Ok(Note::Accepted { receipt }),
        CommandResponse::Rejected { rejection } => {
            let command = model
                .decision(&request.decision)
                .map_or(request.decision.as_str(), |kit| kit.command());
            Ok(Note::Rejected { command: command.into(), rejection })
        }
        CommandResponse::CommandIdReused { command_id } => {
            Err(HostError::CommandIdReused { command_id })
        }
    }
}

/// How the first half of an attempt ended ([`hold`]).
#[derive(Debug)]
pub enum Attempt {
    /// Answered without a new attempt: a stored receipt, or a rejection that stands.
    Answered(CommandResponse),
    /// Held at the primary: prepare each participant, then commit.
    Planned(DecisionPlan),
    /// An instance was held, or moved under a rejection: try again.
    Again,
}

/// The first half of one attempt: read every participant (`participants`, the involved
/// instances after the primary), then decide and hold at the primary. A rejection stands only
/// if a second read finds every participant as the decision read it.
///
/// [`drive`] runs it as each attempt's start; a platform that drives the rest elsewhere (the
/// explorer's steps) runs it alone.
pub async fn hold(
    request: &DecideRequest,
    participants: &[String],
    calls: &impl DecisionCalls,
) -> Result<Attempt, HostError> {
    let reads = read_all(calls, participants).await?;
    // A participant may be held by this very decision, waiting for its outcome: the primary
    // answers a receipt it holds whatever the participants' state.
    let held = calls.hold(request, reads.as_deref()).await?;
    let pending = || HostError::Pending { command_id: request.meta.command_id.clone() };
    let Some(reads) = reads else {
        return match held {
            Hold::Answered(response) => Ok(Attempt::Answered(response)),
            Hold::Pending => Err(pending()),
            _ => Ok(Attempt::Again),
        };
    };
    match held {
        Hold::Answered(response) => Ok(Attempt::Answered(response)),
        Hold::Pending => Err(pending()),
        Hold::Held => Ok(Attempt::Again),
        Hold::Rejected { rejection } => {
            // It stands if nothing it was decided on has moved: then every state read held at
            // once, while the primary decided.
            match read_all(calls, participants).await? {
                Some(again) if again == reads => {
                    Ok(Attempt::Answered(CommandResponse::Rejected { rejection }))
                }
                _ => Ok(Attempt::Again),
            }
        }
        Hold::Planned(plan) => Ok(Attempt::Planned(plan)),
    }
}

/// Every participant's read, or `None` if one is held or did not answer.
async fn read_all(
    calls: &impl DecisionCalls,
    participants: &[String],
) -> Result<Option<Vec<InstanceRead>>, HostError> {
    let mut reads = Vec::with_capacity(participants.len());
    for object in participants {
        match calls.read(object).await {
            Ok(ReadAnswer::Read { state, version, hlc }) => {
                reads.push(InstanceRead { object: object.clone(), state, version, hlc });
            }
            Ok(ReadAnswer::Held) | Err(HostError::Unreachable { .. }) => return Ok(None),
            Err(error) => return Err(error),
        }
    }
    Ok(Some(reads))
}

/// Prepare every participant. `None` if all prepared; `Some(None)` if the attempt must abort and
/// try again; `Some(Some(error))` if it must abort and answer `error`.
async fn prepare_all(calls: &impl DecisionCalls, plan: &DecisionPlan) -> Option<Option<HostError>> {
    for prepare in plan.prepares() {
        match calls.prepare(&prepare).await {
            Ok(PrepareAnswer::Prepared) => {}
            Ok(PrepareAnswer::Conflict { .. } | PrepareAnswer::Held) => {
                calls.prepare_conflict();
                return Some(None);
            }
            Err(HostError::Unreachable { .. }) => return Some(None),
            Err(error) => return Some(Some(error)),
        }
    }
    None
}
