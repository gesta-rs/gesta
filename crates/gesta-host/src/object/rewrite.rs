//! Rewriting an aggregate instance's stored history ([`gesta_core::Rewrite`]).
//!
//! A rewrite is accepted into a `gesta_rewrites` row and then runs in steps, each one
//! transaction, by the `rewrite` job: its history in position order up to the version it was
//! accepted at (`running`), then, for a compacted instance, every holder of events it removed
//! (`recall`, [`super::recall`]), then the copies of what changed (`copies`), then a refold of the
//! state from the rewritten history (`refold`), then `done`. A history that is all local, fits
//! one page and was never compacted runs every step inside the request that sent it.
//!
//! A rewrite that cannot rewrite an event (it moves the event to other view keys, its
//! replacement is too large or holds a plain value) stops there: what it already rewrote stays,
//! the copies and the refold still run, and it ends `failed`.
//!
//! The instance's events are the only way to their copies: which keys hold one, a consumer's own
//! code says, from the event. So none is rewritten while a consumer that was sent it is not
//! declared ([`Object::out_of_reach`]): a rewrite is refused before it starts, and one the
//! rollback finds running stops at its next page. For the same reason a delete that stops, for
//! whatever reason, keeps the events: the next delete tells every consumer again. A SQL projection
//! is told that an event dropped once, however many deletes it takes ([`DROPPED`]).

use std::collections::{BTreeMap, BTreeSet};
use std::panic::{AssertUnwindSafe, catch_unwind};

use gesta_core::{
    Address, Context, Control, DELETE_REWRITE, Json, KitError, LaneEvent, MadeFrom, Message,
    Millis, ObjectKind, Outgoing, Recalled, Route, StoredEvent, StreamId, Target, fingerprint,
};

use super::reasons::{self, LEFT_OUT, NOT_DELETABLE, PANICKED, SEND_AGAIN};
use super::recall::{Recall, Recalling};
use super::rewritten::Pending;
use super::{ARCHIVE_RETRY, Applied, Cols, Cursor, Object};
use crate::archive::{self, HistoryEntry, Log, SegmentRef};
use crate::driver::Job;
use crate::ingress::{self, SealKeys, SealPlan};
use crate::object::HistoryPage;
use crate::observe::Outcome as JobOutcome;
use crate::projections::DROPPED;
use crate::schema::TableGroup;
use crate::token::Token;
use crate::vault::{DataKey, Wrapped};
use crate::{
    HostError, KeyAnswer, Note, RewriteProgress, RewriteReceipt, RewriteRequest, RewriteResponse,
    SqlConn, SqlValue,
};

/// Job: run the instance's rewrite, a step at a time.
pub(super) const REWRITE_JOB: &str = "rewrite";

/// A pending archive segment seals before the rewrite reads the history.
const WAITING: &str = "waiting";
/// Rewriting the history, page by page and segment by segment.
const RUNNING: &str = "running";
/// Telling the holders of events the instance removed.
pub(super) const RECALL: &str = "recall";
/// Rewriting the copies of the changed events still at the source.
pub(super) const COPIES: &str = "copies";
/// Folding the rewritten history into a staged state.
const REFOLD: &str = "refold";
pub(super) const DONE: &str = "done";
pub(super) const FAILED: &str = "failed";

/// How many steps a rewrite that fits one page may take inside the request: every one it needs,
/// with room to spare.
const INLINE_STEPS: usize = 16;

/// The tables whose rows copy the instance's events, in the order the copies step rewrites
/// them. Held rows go first: a released one moves into the outbox, which is rewritten after.
/// The view keys the rewrite sent notices, each told last that it is done.
const REACHED: &str = "gesta_rewrite_reached";
const COPY_TABLES: [&str; 4] = ["gesta_held", "gesta_outbox", "gesta_dead", REACHED];

/// The `WHERE` of a rewrite in progress, word for word as the partial index
/// `gesta_rewrites_active` has it, so the index serves it: neither [`DONE`] nor [`FAILED`].
const ACTIVE: &str = "state NOT IN ('done', 'failed')";

/// What one step of a rewrite did ([`Object::rewrite_step`]).
#[derive(Debug, Clone, PartialEq)]
pub enum RewriteStep {
    /// Nothing to do now.
    Idle,
    /// A step was taken; there are more.
    More,
    /// The next page is this archived segment: fetch it, and step again with it.
    Fetch(SegmentRef),
    /// The next page seals under these named subjects (`s:{subject}`): fetch their keys, or
    /// learn that they were forgotten ([`SealKeys::forgotten`]), and step again with them.
    Keys(Vec<String>),
    /// The archived segment fetched holds changes: write its next generation to the archive,
    /// then [`Object::rewrite_swap`] (or [`Object::rewrite_retry_later`]).
    Put(SegmentPut),
    /// The rewrite ended, done or failed.
    Done,
}

/// The next generation of an archived segment a rewrite changed ([`RewriteStep::Put`]): its
/// bytes for the archive, under a key nothing reads until [`Object::rewrite_swap`] swaps it in.
#[derive(Debug, Clone, PartialEq)]
pub struct SegmentPut {
    /// The new generation: the old segment's range and count, under the next generation's key
    /// ([`archive::next_generation`]), with its checksum and size.
    pub segment: SegmentRef,
    pub bytes: Vec<u8>,
    /// The events it changed, as stored in it: kept for the copies step at the swap.
    changes: Vec<StoredEvent>,
    /// What to tell the view keys of them, staged at the swap.
    notices: Vec<Outgoing>,
    /// At a view key: the pending rows and the recalls the generation applied, settled at the
    /// swap.
    pending: Vec<Pending>,
    recalls: Vec<Recall>,
}

impl SegmentPut {
    /// The SHA-256 of [`SegmentPut::bytes`], as the archive checks it.
    pub fn sha256(&self) -> [u8; 32] {
        archive::sha256(&self.bytes)
    }

    /// A view key's generation of an inbox segment, applying `pending` and `recalls`.
    pub(super) fn pass(
        segment: SegmentRef,
        bytes: Vec<u8>,
        pending: Vec<Pending>,
        recalls: Vec<Recall>,
    ) -> Self {
        SegmentPut { segment, bytes, changes: Vec::new(), notices: Vec::new(), pending, recalls }
    }

    pub(super) fn pending(&self) -> &[Pending] {
        &self.pending
    }

    pub(super) fn recalls(&self) -> &[Recall] {
        &self.recalls
    }
}

impl Active {
    /// Whether this is a delete ([`DELETE_REWRITE`]): its pages are read, not rewritten.
    pub(super) fn deletes(&self) -> bool {
        self.rewrite == DELETE_REWRITE
    }

    /// What fences the batches that fix a projection's rows of an event: the rewrite's id, or
    /// for a delete one id every delete shares, so a second delete drops nothing twice.
    fn fence(&self) -> &str {
        if self.deletes() { DROPPED } else { &self.id }
    }
}

/// What a rewrite makes of a page of history, before it is stored.
enum Pass {
    /// The events it changes, sealed, as they will be stored, and the own key it made for them.
    Changes(Vec<StoredEvent>, Option<(String, Wrapped)>),
    /// It stops at an event, for this reason.
    Stops(String),
    /// Its replacements seal under these named subjects, whose keys are not in hand.
    Keys(Vec<String>),
}

/// The instance's own data key, unless its subject is forgotten, and the row to store if the key
/// was made now.
type OwnKey = (Option<DataKey>, Option<(String, Wrapped)>);

/// What a page's replacements are, and what sealing them takes.
enum Planned {
    Ready { changes: Vec<StoredEvent>, plans: Vec<SealPlan> },
    Stops(String),
    Keys(Vec<String>),
}

/// The rewrite in progress: a `gesta_rewrites` row not yet done or failed.
pub(super) struct Active {
    pub(super) id: String,
    pub(super) rewrite: String,
    pub(super) input: Json,
    pub(super) state: String,
    through: u64,
    pub(super) cursor: u64,
    changed: u64,
    error: Option<String>,
    /// The refold's staged state, with the `STATE_REV` it was folded under.
    staged: Option<Json>,
    /// The key of a segment generation written, or being written, and not yet swapped in.
    pending_key: Option<String>,
    /// The table of [`COPY_TABLES`] the copies step is in (`None`: the first); `cursor` is the
    /// last row of it rewritten.
    copying: Option<String>,
    /// One more than the instance's rewrites before this one ([`Message::Rewritten`]).
    pub(super) ordinal: u64,
}

impl Object {
    /// Rewrite this aggregate instance's history ([`RewriteRequest`]), sent by a caller: its
    /// id may not start with `~`. `keys` are the named subjects' keys
    /// [`Object::rewrite_subjects`] listed.
    ///
    /// Refused with 400 for an unknown rewrite or an input it does not read, `503 Held` while a
    /// decision holds the instance, `503 Refolding` during a refold, `503 Rewriting` while
    /// another rewrite runs, and `503 Undeclared` while a consumer that may hold copies of the
    /// events is not declared by this build. A refusal records nothing: the same id may be sent
    /// again. An instance never written is done at once, and no storage is made.
    /// A rewrite whose history and copies each fit one page runs here, to the end; any other is
    /// recorded and answers [`RewriteResponse::Accepted`]: the `rewrite` job runs it.
    pub fn rewrite(
        &self,
        conn: &dyn SqlConn,
        request: &RewriteRequest,
        keys: &SealKeys,
        now: Millis,
    ) -> Result<Applied<RewriteResponse>, HostError> {
        gesta_core::check_command_id(&request.id)?;
        self.rewrite_sent(conn, request, keys, true, now)
    }

    /// [`Object::rewrite`], for any id: the model's own policies, sagas and rewrite runs send
    /// rewrites under reserved ids ([`Message::Rewrite`], [`gesta_core::run_rewrite_id`]).
    /// Unless `inline`, the `rewrite` job runs the whole rewrite, however small: a handler that
    /// panics there fails the rewrite, where inline it would answer 500 and record nothing.
    pub(crate) fn rewrite_sent(
        &self,
        conn: &dyn SqlConn,
        request: &RewriteRequest,
        keys: &SealKeys,
        inline: bool,
        now: Millis,
    ) -> Result<Applied<RewriteResponse>, HostError> {
        self.check_rewrite(request)?;
        self.guard(|| {
            if !self.exists(conn)? {
                let receipt = self.rewrite_receipt(&request.id, 0, String::new())?;
                return Ok(Applied::new(RewriteResponse::Done { receipt }));
            }
            self.prepare(conn)?;
            let print = self.rewrite_print(request)?;
            if let Some(answer) =
                self.rewrite_answer(conn, &request.id, &request.rewrite, Some(&print))?
            {
                return Ok(Applied::new(answer));
            }
            self.refuse_if_held(conn)?;
            self.refuse_if_rewriting(conn)?;
            if let Some(consumer) = self.out_of_reach(conn)? {
                return Err(HostError::Undeclared { object: self.name.clone(), consumer });
            }
            let meta = self.load_aggregate(conn, self.aggregate_kit()?)?;
            let state = match self.pending_segment(conn, Log::Events)? {
                Some(_) => WAITING,
                None => RUNNING,
            };
            let input = match request.rewrite.as_str() {
                DELETE_REWRITE => Json::Null,
                _ => request.input.clone(),
            };
            self.ensure(conn, TableGroup::Rewrites)?;
            conn.exec(
                "INSERT INTO gesta_rewrites
                     (id, rewrite, input, fingerprint, state, through, cursor, changed, at)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, 0, ?8)",
                &[
                    request.id.as_str().into(),
                    request.rewrite.as_str().into(),
                    serde_json::to_string(&input).map_err(HostError::corrupt)?.into(),
                    print.into(),
                    state.into(),
                    SqlValue::int(meta.version),
                    SqlValue::int(self.floor(conn)?),
                    SqlValue::int(now),
                ],
            )?;
            if inline && self.fits_inline(conn)? {
                for _ in 0..INLINE_STEPS {
                    if self.rewrite_once(conn, None, keys, now)? != RewriteStep::More {
                        break;
                    }
                }
            }
            let answer = self
                .rewrite_answer(conn, &request.id, &request.rewrite, None)?
                .ok_or_else(|| HostError::corrupt("a rewrite accepted and gone"))?;
            if let RewriteResponse::Accepted { .. } = answer {
                self.schedule_rewrite(conn, now)?;
            }
            Ok(Applied { value: answer, alarm: self.next_alarm(conn)? })
        })
    }

    /// A rewrite a policy or saga sent ([`Message::Rewrite`]), under the id derived from what
    /// caused it. The `rewrite` job runs it, however small, so a handler that panics fails it.
    /// Its answer: [`Note::Rewrote`] once done, [`Note::RewriteFailed`], or [`Note::Running`],
    /// which commits the acceptance and sends the delivery again later. A reused id is the
    /// sender's bug: retrying cannot help.
    pub(crate) fn rewrite_delivered(
        &self,
        conn: &dyn SqlConn,
        rewrite: &str,
        input: &Json,
        id: &str,
        now: Millis,
    ) -> Result<Applied<Note>, HostError> {
        let request =
            RewriteRequest { rewrite: rewrite.into(), input: input.clone(), id: id.into() };
        let applied = self.rewrite_sent(conn, &request, &SealKeys::default(), false, now)?;
        let note = match applied.value {
            RewriteResponse::Done { receipt } => Note::Rewrote { receipt },
            RewriteResponse::Failed { error, changed } => {
                Note::RewriteFailed { rewrite: rewrite.into(), error, changed }
            }
            RewriteResponse::Accepted { progress } => Note::Running { progress },
            RewriteResponse::RewriteIdReused { id } => {
                return Err(HostError::CommandIdReused { command_id: id });
            }
        };
        Ok(Applied { value: note, alarm: applied.alarm })
    }

    /// The named subjects (`s:{subject}`) whose keys [`Object::rewrite`] will seal under if it
    /// runs the rewrite inside the request: the platform fetches them first. Empty for a rewrite
    /// already accepted, for one that will be refused, and for one that runs in the background,
    /// which asks for keys a page at a time ([`RewriteStep::Keys`]). Reads, and writes nothing.
    pub fn rewrite_subjects(
        &self,
        conn: &dyn SqlConn,
        request: &RewriteRequest,
    ) -> Result<Vec<String>, HostError> {
        gesta_core::check_command_id(&request.id)?;
        self.check_rewrite(request)?;
        self.guard(|| {
            if request.rewrite == DELETE_REWRITE || !self.exists(conn)? {
                return Ok(Vec::new());
            }
            self.prepare(conn)?;
            let known = self.rewrite_answer(conn, &request.id, &request.rewrite, None)?;
            if known.is_some() || !self.fits_inline(conn)? || self.out_of_reach(conn)?.is_some() {
                return Ok(Vec::new());
            }
            let entries = match self.history_page(conn, self.floor(conn)?, self.page_rows())? {
                HistoryPage::Local(entries) => entries,
                HistoryPage::Archived(_) => return Ok(Vec::new()),
            };
            let active = Active {
                id: request.id.clone(),
                rewrite: request.rewrite.clone(),
                input: request.input.clone(),
                state: RUNNING.into(),
                through: self.load(conn)?.version,
                cursor: 0,
                changed: 0,
                error: None,
                staged: None,
                pending_key: None,
                copying: None,
                ordinal: 0,
            };
            let entries = upto(entries, active.through);
            match self.replacements(&active, &entries, &SealKeys::default())? {
                Planned::Keys(subjects) => Ok(subjects),
                Planned::Ready { .. } | Planned::Stops(_) => Ok(Vec::new()),
            }
        })
    }

    /// One step of the instance's rewrite, when its job is due: the next page of history (local,
    /// or the archived segment `fetched` for an earlier [`RewriteStep::Fetch`]), a page of
    /// copies, a page of the refold, or the end. Each step is one transaction.
    pub fn rewrite_step(
        &self,
        conn: &dyn SqlConn,
        fetched: Option<(&SegmentRef, Option<&[u8]>)>,
        keys: &SealKeys,
        now: Millis,
    ) -> Result<Applied<RewriteStep>, HostError> {
        self.guard(|| {
            let kind = self.address.kind;
            if !(kind == ObjectKind::Aggregate || kind.folds_view()) || !self.exists(conn)? {
                return Ok(Applied::new(RewriteStep::Idle));
            }
            self.prepare(conn)?;
            let job =
                conn.query("SELECT due_at FROM gesta_jobs WHERE name = ?1", &[REWRITE_JOB.into()])?;
            match job.first() {
                Some(row) if Cols::new(row, "rewrite job").u64(0)? <= now => {}
                _ => return Ok(Applied::new(RewriteStep::Idle)),
            }
            self.job_step(Job::Rewrite, JobOutcome::Succeeded);
            let step = match kind {
                ObjectKind::View | ObjectKind::Part => {
                    self.rewrite_pass(conn, fetched, keys, now)?
                }
                _ => self.rewrite_once(conn, fetched, keys, now)?,
            };
            if matches!(step, RewriteStep::Idle) {
                self.job_outcome(JobOutcome::Deferred);
            }
            Ok(Applied { value: step, alarm: self.next_alarm(conn)? })
        })
    }

    /// Refuse a rewrite the model does not define for this aggregate, or an input it cannot
    /// read: before anything is read or written.
    pub(super) fn check_rewrite(&self, request: &RewriteRequest) -> Result<(), HostError> {
        let wrong = |message| HostError::WrongMessage { object: self.name.clone(), message };
        let kit = match self.address.kind {
            ObjectKind::Aggregate => self.aggregate_kit()?,
            _ => return Err(wrong("a rewrite")),
        };
        if request.rewrite == DELETE_REWRITE {
            return match kit.deletable() {
                true => Ok(()),
                false => Err(wrong(NOT_DELETABLE)),
            };
        }
        let rewrite = self
            .model
            .rewrite(&request.rewrite)
            .filter(|rewrite| rewrite.aggregate() == kit.name())
            .ok_or_else(|| KitError::UnknownRewrite { rewrite: request.rewrite.clone() })?;
        rewrite.check_input(&request.input)?;
        Ok(())
    }

    /// What tells two rewrites under one id apart while the input is kept.
    fn rewrite_print(&self, request: &RewriteRequest) -> Result<String, HostError> {
        let command = format!("$rewrite:{}", request.rewrite);
        Ok(fingerprint(self.aggregate_kit()?.name(), &command, &request.input, &Context::new()))
    }

    fn rewrite_receipt(
        &self,
        id: &str,
        changed: u64,
        token: String,
    ) -> Result<RewriteReceipt, HostError> {
        Ok(RewriteReceipt { stream: self.stream()?, rewrite_id: id.to_string(), changed, token })
    }

    /// What rewrite `id` answers, if it was ever accepted. With `print`, a resend: an id
    /// accepted for another rewrite, or for another input while the input is kept, is reused.
    fn rewrite_answer(
        &self,
        conn: &dyn SqlConn,
        id: &str,
        rewrite: &str,
        print: Option<&str>,
    ) -> Result<Option<RewriteResponse>, HostError> {
        let rows = self.query_in(
            conn,
            TableGroup::Rewrites,
            "SELECT rewrite, fingerprint, state, through, cursor, changed, error, token
             FROM gesta_rewrites WHERE id = ?1",
            &[id.into()],
        )?;
        let Some(row) = rows.first() else { return Ok(None) };
        let cols = Cols::new(row, "rewrite");
        if let Some(print) = print {
            let other_print = match cols.get(1)? {
                SqlValue::Null => false,
                _ => cols.str(1)? != print,
            };
            if cols.str(0)? != rewrite || other_print {
                return Ok(Some(RewriteResponse::RewriteIdReused { id: id.to_string() }));
            }
        }
        let changed = cols.u64(5)?;
        Ok(Some(match cols.str(2)? {
            DONE => {
                let token = match cols.get(7)? {
                    SqlValue::Null => String::new(),
                    _ => cols.str(7)?.to_string(),
                };
                RewriteResponse::Done { receipt: self.rewrite_receipt(id, changed, token)? }
            }
            FAILED => {
                RewriteResponse::Failed { error: cols.str(6).unwrap_or("").to_string(), changed }
            }
            state => RewriteResponse::Accepted {
                progress: RewriteProgress {
                    rewrite_id: id.to_string(),
                    state: state.to_string(),
                    cursor: cols.u64(4)?,
                    through: cols.u64(3)?,
                    changed,
                },
            },
        }))
    }

    /// Whether the instance is rewriting its history: what it has changed so far and the
    /// version the rewrite runs through. Asked by every write ([`Object::refuse_if_rewriting`])
    /// and by the drain, which holds back the instance's events meanwhile.
    pub(super) fn rewriting(&self, conn: &dyn SqlConn) -> Result<Option<(u64, u64)>, HostError> {
        let rows = self.query_in(
            conn,
            TableGroup::Rewrites,
            &format!("SELECT changed, through FROM gesta_rewrites WHERE {ACTIVE} LIMIT 1"),
            &[],
        )?;
        let Some(row) = rows.first() else { return Ok(None) };
        let cols = Cols::new(row, "rewrite");
        Ok(Some((cols.u64(0)?, cols.u64(1)?)))
    }

    /// Refuse a write (a command, a record, a decision's hold, prepare or read) while the
    /// instance rewrites its history: `Rewriting`, 503, sent again in five seconds.
    pub(super) fn refuse_if_rewriting(&self, conn: &dyn SqlConn) -> Result<(), HostError> {
        match self.rewriting(conn)? {
            Some((changed, through)) => {
                Err(HostError::Rewriting { object: self.name.clone(), changed, through })
            }
            None => Ok(()),
        }
    }

    /// While a rewrite has history left to read (`waiting`, `running`), the last position it
    /// has passed: rows after it may still change. `None` otherwise.
    pub(super) fn rewrite_passed(&self, conn: &dyn SqlConn) -> Result<Option<u64>, HostError> {
        let rows = self.query_in(
            conn,
            TableGroup::Rewrites,
            &format!("SELECT state, cursor, rewrite FROM gesta_rewrites WHERE {ACTIVE} LIMIT 1"),
            &[],
        )?;
        let Some(row) = rows.first() else { return Ok(None) };
        let cols = Cols::new(row, "rewrite");
        match cols.str(0)? {
            // A delete removes every segment at its end: none may be planned meanwhile.
            _ if cols.str(2)? == DELETE_REWRITE => Ok(Some(0)),
            WAITING | RUNNING => Ok(Some(cols.u64(1)?)),
            _ => Ok(None),
        }
    }

    fn active_rewrite(&self, conn: &dyn SqlConn) -> Result<Option<Active>, HostError> {
        if !self.has(conn, TableGroup::Rewrites)? {
            return Ok(None);
        }
        let rows = conn.query(
            &format!(
                "SELECT id, rewrite, input, state, through, cursor, changed, error, state_json,
                     pending_key, copying, (SELECT rewrites FROM gesta_meta WHERE id = 1) + 1
                 FROM gesta_rewrites WHERE {ACTIVE} LIMIT 1"
            ),
            &[],
        )?;
        let Some(row) = rows.first() else { return Ok(None) };
        let cols = Cols::new(row, "rewrite");
        let optional = |index: usize| -> Result<Option<&str>, HostError> {
            match cols.get(index)? {
                SqlValue::Null => Ok(None),
                _ => cols.str(index).map(Some),
            }
        };
        Ok(Some(Active {
            id: cols.str(0)?.to_string(),
            rewrite: cols.str(1)?.to_string(),
            input: match optional(2)? {
                Some(text) => serde_json::from_str(text).map_err(HostError::corrupt)?,
                None => Json::Null,
            },
            state: cols.str(3)?.to_string(),
            through: cols.u64(4)?,
            cursor: cols.u64(5)?,
            changed: cols.u64(6)?,
            error: optional(7)?.map(str::to_string),
            staged: match optional(8)? {
                Some(text) => Some(serde_json::from_str(text).map_err(HostError::corrupt)?),
                None => None,
            },
            pending_key: optional(9)?.map(str::to_string),
            copying: optional(10)?.map(str::to_string),
            ordinal: cols.u64(11)?,
        }))
    }

    /// How many rewrites of its history this object has folded.
    pub(super) fn rewrites(&self, conn: &dyn SqlConn) -> Result<u64, HostError> {
        if self.root_of().is_some() {
            return self.parts_rewrites(conn);
        }
        let rows = conn.query("SELECT rewrites FROM gesta_meta WHERE id = 1", &[])?;
        rows.first().map_or(Ok(0), |row| Cols::new(row, "meta").u64(0))
    }

    /// Positions at or below it were deleted ([`gesta_core::DELETE_REWRITE`]).
    pub(super) fn floor(&self, conn: &dyn SqlConn) -> Result<u64, HostError> {
        let rows = conn.query("SELECT floor FROM gesta_meta WHERE id = 1", &[])?;
        let row = rows.first().ok_or_else(|| HostError::corrupt("missing meta row"))?;
        Cols::new(row, "floor").u64(0)
    }

    /// Whether the rewrite can run to its end inside the request: the history is all local and
    /// one page, its copies at the source are one page, and it was never compacted: nothing the
    /// instance removed is to be recalled.
    fn fits_inline(&self, conn: &dyn SqlConn) -> Result<bool, HostError> {
        if self.segments_after(conn, Log::Events, 0)? > 0 || self.base(conn)? > 0 {
            return Ok(false);
        }
        let rows = conn.query(
            "SELECT (SELECT COUNT(*) FROM gesta_events),
                    (SELECT COALESCE(SUM(length(payload)), 0) FROM gesta_events),
                    (SELECT COUNT(*) FROM gesta_outbox) + (SELECT COUNT(*) FROM gesta_held)
                        + (SELECT COUNT(*) FROM gesta_dead)",
            &[],
        )?;
        let row = rows.first().ok_or_else(|| HostError::corrupt("rewrite size"))?;
        let cols = Cols::new(row, "rewrite size");
        let rows = self.limits.segment_rows;
        let bytes = usize::try_from(cols.u64(1)?).unwrap_or(usize::MAX);
        Ok(cols.u64(0)? <= rows && bytes <= self.limits.segment_bytes && cols.u64(2)? <= rows)
    }

    /// Make the `rewrite` job due at `now`, or keep it due earlier.
    fn schedule_rewrite(&self, conn: &dyn SqlConn, now: Millis) -> Result<(), HostError> {
        conn.exec(
            "INSERT INTO gesta_jobs (name, due_at) VALUES (?1, ?2)
             ON CONFLICT (name) DO UPDATE SET due_at = MIN(due_at, excluded.due_at)",
            &[REWRITE_JOB.into(), SqlValue::int(now)],
        )?;
        Ok(())
    }

    pub(super) fn set_rewrite(
        &self,
        conn: &dyn SqlConn,
        active: &Active,
        state: &str,
        cursor: u64,
    ) -> Result<(), HostError> {
        self.change_in(
            conn,
            TableGroup::Rewrites,
            "UPDATE gesta_rewrites SET state = ?2, cursor = ?3 WHERE id = ?1",
            &[active.id.as_str().into(), state.into(), SqlValue::int(cursor)],
        )?;
        Ok(())
    }

    /// The next step of the rewrite in progress, inside the caller's transaction.
    fn rewrite_once(
        &self,
        conn: &dyn SqlConn,
        fetched: Option<(&SegmentRef, Option<&[u8]>)>,
        keys: &SealKeys,
        now: Millis,
    ) -> Result<RewriteStep, HostError> {
        let Some(active) = self.active_rewrite(conn)? else {
            self.job_idle();
            conn.exec("DELETE FROM gesta_jobs WHERE name = ?1", &[REWRITE_JOB.into()])?;
            return Ok(RewriteStep::Idle);
        };
        match active.state.as_str() {
            WAITING => self.rewrite_waiting(conn, &active),
            RUNNING => self.rewrite_history(conn, &active, fetched, keys, now),
            RECALL => self.rewrite_recall(conn, &active, now),
            COPIES => self.rewrite_copies(conn, &active, keys, now),
            REFOLD => self.rewrite_refold(conn, &active, fetched, now),
            other => Err(HostError::corrupt(format!("rewrite {} is {other}", active.id))),
        }
    }

    /// A pending segment seals first: its rows may change under the rewrite until it does. The
    /// job waits for the archive job meanwhile.
    fn rewrite_waiting(
        &self,
        conn: &dyn SqlConn,
        active: &Active,
    ) -> Result<RewriteStep, HostError> {
        if self.pending_segment(conn, Log::Events)?.is_some() {
            conn.exec(
                "UPDATE gesta_jobs SET due_at = COALESCE(
                     (SELECT due_at FROM gesta_jobs WHERE name = ?2), due_at)
                 WHERE name = ?1",
                &[REWRITE_JOB.into(), super::ARCHIVE_JOB.into()],
            )?;
            return Ok(RewriteStep::Idle);
        }
        self.set_rewrite(conn, active, RUNNING, active.cursor)?;
        Ok(RewriteStep::More)
    }

    /// Where a rewrite goes after its history: the recall, for a compacted instance, or the
    /// copies. The cursor of either is a row id.
    fn after_history(&self, conn: &dyn SqlConn) -> Result<&'static str, HostError> {
        Ok(if self.base(conn)? > 0 { RECALL } else { COPIES })
    }

    /// The next page of history, or on to the recall or the copies once it reaches `through`.
    fn rewrite_history(
        &self,
        conn: &dyn SqlConn,
        active: &Active,
        fetched: Option<(&SegmentRef, Option<&[u8]>)>,
        keys: &SealKeys,
        now: Millis,
    ) -> Result<RewriteStep, HostError> {
        if active.cursor >= active.through {
            self.set_rewrite(conn, active, self.after_history(conn)?, 0)?;
            return Ok(RewriteStep::More);
        }
        if let Some(consumer) = self.events_out_of_reach(conn)? {
            let error = format!(
                "{consumer} may hold copies of this instance's events, and this build does not \
                 declare it: declare or retire it, {SEND_AGAIN}"
            );
            self.stop_rewrite(conn, active, &error, now)?;
            return Ok(RewriteStep::More);
        }
        let entries = match self.history_page(conn, active.cursor, self.page_rows())? {
            HistoryPage::Local(entries) => entries,
            HistoryPage::Archived(segment) => {
                return match fetched.filter(|(given, _)| **given == segment) {
                    Some((_, bytes)) => {
                        self.rewrite_segment(conn, active, &segment, bytes, keys, now)
                    }
                    None => Ok(RewriteStep::Fetch(segment)),
                };
            }
        };
        let entries = upto(entries, active.through);
        let Some(last) = entries.last().map(|entry| entry.position) else {
            let problem = format!("history ends at {}, before {}", active.cursor, active.through);
            return Err(HostError::corrupt(problem));
        };
        if active.deletes() {
            let notices = self.notices(conn, active, &entries, &[])?;
            self.stage_notices(conn, &notices, now)?;
            self.job_items(entries.len() as u64);
            self.advance_rewrite(conn, active, last, entries.len() as u64, now)?;
            return Ok(RewriteStep::More);
        }
        match self.rewrite_events(conn, active, &entries, keys)? {
            Pass::Keys(subjects) => return Ok(RewriteStep::Keys(subjects)),
            Pass::Changes(changes, made) => {
                if let Some((to, wrapped)) = made {
                    self.insert_key(conn, &to, &wrapped)?;
                }
                for new in &changes {
                    self.store_change(conn, new)?;
                }
                let notices = self.notices(conn, active, &entries, &changes)?;
                self.stage_notices(conn, &notices, now)?;
                self.job_items(entries.len() as u64);
                self.advance_rewrite(conn, active, last, changes.len() as u64, now)?;
            }
            Pass::Stops(error) => self.stop_rewrite(conn, active, &error, now)?,
        }
        Ok(RewriteStep::More)
    }

    /// An archived segment, fetched and not yet verified: unchanged, the cursor passes it;
    /// changed, its next generation is recorded as pending, for the platform to write.
    fn rewrite_segment(
        &self,
        conn: &dyn SqlConn,
        active: &Active,
        segment: &SegmentRef,
        bytes: Option<&[u8]>,
        keys: &SealKeys,
        now: Millis,
    ) -> Result<RewriteStep, HostError> {
        let entries = self.read_segment(segment, bytes, active.cursor, usize::MAX)?;
        let entries = upto(entries, active.through);
        if active.deletes() {
            let notices = self.notices(conn, active, &entries, &[])?;
            self.stage_notices(conn, &notices, now)?;
            self.job_items(entries.len() as u64);
            self.advance_rewrite(conn, active, segment.last, entries.len() as u64, now)?;
            return Ok(RewriteStep::More);
        }
        let (changes, made) = match self.rewrite_events(conn, active, &entries, keys)? {
            Pass::Keys(subjects) => return Ok(RewriteStep::Keys(subjects)),
            Pass::Stops(error) => {
                self.stop_rewrite(conn, active, &error, now)?;
                return Ok(RewriteStep::More);
            }
            Pass::Changes(changes, made) => (changes, made),
        };
        if changes.is_empty() {
            self.job_items(entries.len() as u64);
            self.advance_rewrite(conn, active, segment.last, 0, now)?;
            return Ok(RewriteStep::More);
        }
        if let Some((to, wrapped)) = made {
            self.insert_key(conn, &to, &wrapped)?;
        }
        // `read_segment` checked the bytes: they are there.
        let bytes = archive::replace_events(bytes.unwrap_or_default(), &changes)?;
        let next = SegmentRef {
            key: archive::next_generation(&segment.key),
            sha256: archive::sha256_hex(&bytes),
            bytes: bytes.len() as u64,
            ..segment.clone()
        };
        self.change_in(
            conn,
            TableGroup::Rewrites,
            "UPDATE gesta_rewrites SET pending_key = ?2 WHERE id = ?1",
            &[active.id.as_str().into(), next.key.as_str().into()],
        )?;
        let notices = self.notices(conn, active, &entries, &changes)?;
        Ok(RewriteStep::Put(SegmentPut {
            segment: next,
            bytes,
            changes,
            notices,
            pending: Vec::new(),
            recalls: Vec::new(),
        }))
    }

    /// The cursor passes `last`, with `changed` more events changed. What the rewrite has passed
    /// will not change again, so archiving may take it ([`Object::archive_range`]).
    fn advance_rewrite(
        &self,
        conn: &dyn SqlConn,
        active: &Active,
        last: u64,
        changed: u64,
        now: Millis,
    ) -> Result<(), HostError> {
        self.change_in(
            conn,
            TableGroup::Rewrites,
            "UPDATE gesta_rewrites SET cursor = ?2, changed = changed + ?3 WHERE id = ?1",
            &[active.id.as_str().into(), SqlValue::int(last), SqlValue::int(changed)],
        )?;
        self.schedule_archive(conn, now)?;
        Ok(())
    }

    /// The rewrite stops at an event: it goes on as after its last page, and ends failed. What
    /// the instance removed came before every event it holds, so it is recalled. A segment
    /// generation written and not swapped in is garbage. A delete drops the copies here of the
    /// events it told of, and no others: those stay, and are still delivered.
    fn stop_rewrite(
        &self,
        conn: &dyn SqlConn,
        active: &Active,
        error: &str,
        now: Millis,
    ) -> Result<(), HostError> {
        if let Some(key) = &active.pending_key {
            self.queue_garbage(conn, key, now)?;
        }
        self.job_outcome(JobOutcome::Failed);
        let through = if active.deletes() { active.cursor } else { active.through };
        self.change_in(
            conn,
            TableGroup::Rewrites,
            "UPDATE gesta_rewrites SET state = ?2, error = ?3, through = ?4, pending_key = NULL,
                 cursor = 0
             WHERE id = ?1",
            &[
                active.id.as_str().into(),
                self.after_history(conn)?.into(),
                error.into(),
                SqlValue::int(through),
            ],
        )?;
        Ok(())
    }

    /// A rewrite's segment write succeeded ([`RewriteStep::Put`]): swap the new generation into
    /// `gesta_segments` and queue the old key as garbage, in one transaction, and pass the
    /// cursor beyond the segment (at a view key, settle the pending rows it applied). Repeating
    /// it does nothing.
    pub fn rewrite_swap(
        &self,
        conn: &dyn SqlConn,
        put: &SegmentPut,
        now: Millis,
    ) -> Result<Applied<RewriteStep>, HostError> {
        self.guard(|| {
            self.prepare(conn)?;
            if self.address.kind.folds_view() {
                self.job_step(Job::Rewrite, JobOutcome::Succeeded);
                let step = self.pass_swap(conn, put, now)?;
                return Ok(Applied { value: step, alarm: self.next_alarm(conn)? });
            }
            let Some(active) = self.active_rewrite(conn)? else {
                return Ok(Applied::new(RewriteStep::Idle));
            };
            if active.pending_key.as_deref() != Some(put.segment.key.as_str()) {
                return Ok(Applied::new(RewriteStep::More));
            }
            self.job_step(Job::Rewrite, JobOutcome::Succeeded);
            let segment = &put.segment;
            // The rewrite may cover only a suffix or prefix of an archived page.
            if active.cursor < segment.first && active.through >= segment.last {
                self.job_items(segment.count);
            }
            let rows = self.query_in(
                conn,
                TableGroup::Archive,
                "SELECT key FROM gesta_segments WHERE log = ?1 AND first = ?2 AND sealed = 1",
                &[segment.log.as_str().into(), SqlValue::int(segment.first)],
            )?;
            let old = match rows.first() {
                Some(row) => Cols::new(row, "segment").str(0)?.to_string(),
                None => return Err(HostError::corrupt(format!("no segment for {}", segment.key))),
            };
            if archive::next_generation(&old) != segment.key {
                let problem = format!("{} is not the next generation of {old}", segment.key);
                return Err(HostError::corrupt(problem));
            }
            self.change_in(
                conn,
                TableGroup::Archive,
                "UPDATE gesta_segments SET key = ?3, sha256 = ?4, bytes = ?5
                 WHERE log = ?1 AND first = ?2",
                &[
                    segment.log.as_str().into(),
                    SqlValue::int(segment.first),
                    segment.key.as_str().into(),
                    segment.sha256.as_str().into(),
                    SqlValue::int(segment.bytes),
                ],
            )?;
            self.queue_garbage(conn, &old, now)?;
            for new in &put.changes {
                self.store_change(conn, new)?;
            }
            self.stage_notices(conn, &put.notices, now)?;
            self.change_in(
                conn,
                TableGroup::Rewrites,
                "UPDATE gesta_rewrites SET pending_key = NULL WHERE id = ?1",
                &[active.id.as_str().into()],
            )?;
            self.advance_rewrite(conn, &active, segment.last, put.changes.len() as u64, now)?;
            Ok(Applied { value: RewriteStep::More, alarm: self.next_alarm(conn)? })
        })
    }

    /// A step of the rewrite panicked (a handler, or `evolve` in the refold): end it failed,
    /// or at a view key, give its pass up (keeping the state it had), in a transaction of its
    /// own after the platform rolled the step back. A pure handler
    /// panics the same way at every retry, so retrying would hold the instance for good. Pages
    /// already rewritten stay rewritten; their copies and the refold still run, unless the
    /// refold is what panicked.
    pub fn rewrite_panicked(
        &self,
        conn: &dyn SqlConn,
        panic: &str,
        now: Millis,
    ) -> Result<Applied<()>, HostError> {
        self.guard(|| {
            self.prepare(conn)?;
            if self.address.kind.folds_view() {
                self.give_up_pass(conn)?;
                return Ok(Applied { value: (), alarm: self.next_alarm(conn)? });
            }
            let Some(active) = self.active_rewrite(conn)? else {
                return Ok(Applied::new(()));
            };
            let error = format!("{PANICKED}{panic}");
            match active.state.as_str() {
                WAITING | RUNNING => self.stop_rewrite(conn, &active, &error, now)?,
                RECALL => self.recall_panicked(conn, &active, &error)?,
                _ => {
                    self.change_in(
                        conn,
                        TableGroup::Rewrites,
                        "UPDATE gesta_rewrites SET error = ?2 WHERE id = ?1",
                        &[active.id.as_str().into(), error.as_str().into()],
                    )?;
                    self.end_unfolded(conn, &Active { error: Some(error), ..active }, now)?;
                }
            }
            Ok(Applied { value: (), alarm: self.next_alarm(conn)? })
        })
    }

    /// A call a rewrite's step needed failed: an archive read or write (a write may or may not
    /// have happened), or a key object. The step is taken again after `ARCHIVE_RETRY`; a write
    /// is made again under the same key.
    pub fn rewrite_retry_later(
        &self,
        conn: &dyn SqlConn,
        now: Millis,
    ) -> Result<Applied<()>, HostError> {
        self.guard(|| {
            self.prepare(conn)?;
            conn.exec(
                "UPDATE gesta_jobs SET due_at = ?1 WHERE name = ?2",
                &[SqlValue::int(now.saturating_add(ARCHIVE_RETRY)), REWRITE_JOB.into()],
            )?;
            Ok(Applied { value: (), alarm: self.next_alarm(conn)? })
        })
    }

    fn page_rows(&self) -> usize {
        usize::try_from(self.limits.segment_rows).unwrap_or(usize::MAX)
    }

    /// What the rewrite makes of `entries`: the events it changes, sealed as they will be
    /// stored, or why it stops at one of them, or the keys it needs first. Errors only for what
    /// a retry can mend (storage, the vault).
    fn rewrite_events(
        &self,
        conn: &dyn SqlConn,
        active: &Active,
        entries: &[HistoryEntry],
        keys: &SealKeys,
    ) -> Result<Pass, HostError> {
        let (mut changes, plans) = match self.replacements(active, entries, keys)? {
            Planned::Ready { changes, plans } => (changes, plans),
            Planned::Stops(error) => return Ok(Pass::Stops(error)),
            Planned::Keys(subjects) => return Ok(Pass::Keys(subjects)),
        };
        let made = match plans.iter().any(SealPlan::seals) {
            true => self.seal_changes(conn, active, &mut changes, &plans, keys)?,
            false => None,
        };
        for new in &changes {
            if let Err(error) = self.encode("event", &new.payload) {
                return match stops(&error) {
                    true => Ok(Pass::Stops(error.to_string())),
                    false => Err(error),
                };
            }
        }
        Ok(Pass::Changes(changes, made))
    }

    /// Run the handler over `entries`, and plan what sealing each replacement takes.
    fn replacements(
        &self,
        active: &Active,
        entries: &[HistoryEntry],
        keys: &SealKeys,
    ) -> Result<Planned, HostError> {
        let mut changes = Vec::new();
        for entry in entries {
            match self.model.rewrite_event(
                &active.rewrite,
                &self.address.key,
                &active.input,
                &entry.event,
            ) {
                Ok(Some(new)) => changes.push(new),
                Ok(None) => {}
                Err(error) => return Ok(Planned::Stops(error.to_string())),
            }
        }
        let mut plans = Vec::with_capacity(changes.len());
        let mut missing = BTreeSet::new();
        for new in &changes {
            let plan = match ingress::plan_stored(&new.payload, self.limits.max_subjects) {
                Ok(plan) => plan,
                Err(error) if stops(&error) => return Ok(Planned::Stops(error.to_string())),
                Err(error) => return Err(error),
            };
            missing.extend(plan.named().filter(|to| !keys.has(to)).map(str::to_string));
            plans.push(plan);
        }
        if plans.iter().any(SealPlan::seals) && self.model.vault().is_none() {
            return Ok(Planned::Stops(HostError::NoVault.to_string()));
        }
        if !missing.is_empty() {
            return Ok(Planned::Keys(missing.into_iter().collect()));
        }
        Ok(Planned::Ready { changes, plans })
    }

    /// Seal each replacement's plain values ([`Object::seal_replacement`]). Returns the own key
    /// made for them, to store with them.
    fn seal_changes(
        &self,
        conn: &dyn SqlConn,
        active: &Active,
        changes: &mut [StoredEvent],
        plans: &[SealPlan],
        keys: &SealKeys,
    ) -> Result<Option<(String, Wrapped)>, HostError> {
        let (own, made) = match plans.iter().any(SealPlan::own) {
            false => (None, None),
            true => self.own_key(conn)?,
        };
        for (new, plan) in changes.iter_mut().zip(plans).filter(|(_, plan)| plan.seals()) {
            self.seal_replacement(&active.id, &self.name, own.as_ref(), new, plan, keys)?;
        }
        Ok(made)
    }

    /// The instance's own data key, `None` once its subject is forgotten; made now if it has
    /// none, and then also returned as the row to store with what it seals.
    fn own_key(&self, conn: &dyn SqlConn) -> Result<OwnKey, HostError> {
        let vault = self.unlocked()?;
        let model = self.model.name();
        let own = format!("o:{}", self.name);
        Ok(match self.key_row(conn, &own)? {
            Some(KeyAnswer::Forgotten) => (None, None),
            Some(KeyAnswer::Key(wrapped)) => {
                (Some(vault.roots().unwrap(&wrapped, model, &own)?), None)
            }
            Some(KeyAnswer::Absent) | None => {
                let key = DataKey::generate(model, &own, vault.entropy())?;
                let wrapped = vault.roots().wrap(&key, model, &own, vault.entropy())?;
                (Some(key), Some((own, wrapped)))
            }
        })
    }

    /// What to tell of the events a step changed: each view key the old version of a changed
    /// event reached ([`Message::Rewritten`]), each SQL projection, its handler's batch
    /// ([`Message::RewriteProject`]), and each handler projection, the old and new versions
    /// ([`Message::RewriteSink`]); in every case only if the route was sent the event (a live
    /// or holding route everything through its `seq`, a lagging one through its `through`;
    /// later events are discovered already rewritten). A projection batch or handler entry
    /// dead-lettered here never reached its store, so it is told nothing: its dead letter is
    /// rewritten instead, and a replay sends that.
    ///
    /// A handler entry still in the outbox is rewritten in place too ([`Self::rewrite_copy`]),
    /// and may be in flight, sent before the rewrite began: so it is told as well, and a store
    /// can hear the new version twice. Handlers are at least once.
    /// `olds` are the step's events as they were, `news` the new versions of those that
    /// changed; for a delete, every event drops.
    fn notices(
        &self,
        conn: &dyn SqlConn,
        active: &Active,
        olds: &[HistoryEntry],
        news: &[StoredEvent],
    ) -> Result<Vec<Outgoing>, HostError> {
        let news: BTreeMap<u64, &StoredEvent> = news.iter().map(|new| (new.seq, new)).collect();
        let cursors = self.read_cursors(conn)?;
        // Only merge views hold; a projection's route is lagging or live, so a handler batch
        // never overtakes its event's batch, which waits in the outbox (held back while the
        // rewrite runs) ahead of it in the same lane.
        let sent = |route: &str, seq: u64| match cursors.get(route) {
            Some(Cursor::Live { seq: at } | Cursor::Holding { seq: at }) => seq <= *at,
            Some(Cursor::Lagging { through }) => seq <= *through,
            None => false,
        };
        // Nor was a route sent what a roll-up stands for there, or a roll-up of what it was sent.
        let bases = self.route_bases(conn)?;
        let sent =
            |route: &str, event: &StoredEvent| sent(route, event.seq) && bases.hears(route, event);
        let kit = self.aggregate_kit()?;
        let dead = self.dead_projections(conn)?;
        let source = self.stream()?;
        let mut handlers = Vec::new();
        let mut told: BTreeMap<String, (Vec<StoredEvent>, Option<u64>)> = BTreeMap::new();
        for old in olds.iter().map(|entry| &entry.event) {
            let new = news.get(&old.seq);
            if old.is_dropped() || (new.is_none() && !active.deletes()) {
                continue;
            }
            for fix in kit.rewrite_projections(&self.address.key, old, new.copied())? {
                if !sent(&Route::projection(&fix.projection), old)
                    || dead.contains(&(fix.projection.clone(), old.seq))
                {
                    continue;
                }
                handlers.push(Outgoing {
                    target: fix.target,
                    message: Message::RewriteProject {
                        projection: fix.projection,
                        source: source.clone(),
                        seq: old.seq,
                        rewrite: active.fence().to_string(),
                        statements: fix.statements,
                        made_from: Some(MadeFrom::Event {
                            old: Box::new(old.clone()),
                            new: new
                                .copied()
                                .filter(|new| !new.is_dropped())
                                .map(|new| Box::new(new.clone())),
                        }),
                    },
                });
            }
            for projection in kit.handlers() {
                if !sent(&Route::projection(projection), old)
                    || dead.contains(&(projection.to_string(), old.seq))
                {
                    continue;
                }
                handlers.push(Outgoing {
                    target: Target::Sink(projection.to_string()),
                    message: Message::RewriteSink {
                        projection: projection.to_string(),
                        source: source.clone(),
                        seq: old.seq,
                        rewrite: active.id.clone(),
                        old: old.clone(),
                        new: new.copied().filter(|new| !new.is_dropped()).cloned(),
                    },
                });
            }
            for target in kit.view_keys(&self.address.key, old)? {
                if !sent(&Route::view(&view_target(&target)?.name), old) {
                    continue;
                }
                let (entries, dropped) = told.entry(target).or_default();
                match new {
                    Some(new) => entries.push((*new).clone()),
                    None => *dropped = Some(old.seq.max(dropped.unwrap_or(0))),
                }
            }
        }
        let mut notices = handlers;
        for (target, (entries, dropped)) in told {
            notices.extend(self.split_notice(&source, active, &target, entries, dropped)?);
        }
        Ok(notices)
    }

    /// Make a rewrite's batch in SQL lane `lane` again, by the handler this build has: the one that
    /// made it can be what its database refuses. It keeps the statements it has if this build
    /// cannot: the handler fails or panics, or the projection is gone or on another database.
    pub(super) fn make_again(&self, lane: &str, message: &mut Message) -> Result<(), HostError> {
        let Message::RewriteProject { projection, statements, made_from: Some(from), .. } = message
        else {
            return Ok(());
        };
        let kit = self.aggregate_kit()?;
        if !kit.lane_projections(lane).contains(&projection.as_str()) {
            return Ok(());
        }
        let key = self.address.key.as_str();
        let made = catch_unwind(AssertUnwindSafe(|| match &*from {
            MadeFrom::Event { old, new } => {
                kit.rewrite_projection(projection, key, old, new.as_deref())
            }
            MadeFrom::Recall { name, input, through } => {
                kit.recall_projection(projection, key, *through, &Recalled::new(name, input))
            }
        }));
        if let Ok(Ok(sql)) = made {
            *statements = sql.map(|sql| sql.statements).unwrap_or_default();
        }
        Ok(())
    }

    /// The projection batches and handler entries of this instance's events dead-lettered
    /// here, on every kind of projection lane (`d1:`, `pg:`, `sink:`), as `(projection, seq)`.
    fn dead_projections(&self, conn: &dyn SqlConn) -> Result<BTreeSet<(String, u64)>, HostError> {
        let mut dead = BTreeSet::new();
        let rows = conn.query(
            "SELECT body FROM gesta_dead
             WHERE target LIKE 'd1:%' OR target LIKE 'pg:%' OR target LIKE 'sink:%'",
            &[],
        )?;
        for row in &rows {
            match Cols::new(row, "dead").decode(0)? {
                Message::Project { projection, seq, .. } => dead.insert((projection, seq)),
                Message::Sink { projection, event, .. } => dead.insert((projection, event.seq)),
                _ => false,
            };
        }
        Ok(dead)
    }

    /// The notices that tell `target` of `entries` and `dropped_through`: as many as it takes for
    /// each to fit [`crate::Limits::max_message_bytes`], the last carrying `dropped_through`.
    fn split_notice(
        &self,
        source: &StreamId,
        active: &Active,
        target: &str,
        entries: Vec<StoredEvent>,
        dropped_through: Option<u64>,
    ) -> Result<Vec<Outgoing>, HostError> {
        let empty = self.notice(source, active, target, Vec::new(), dropped_through, false)?;
        let base = serde_json::to_string(&empty.message).map_err(HostError::corrupt)?.len();
        let limit = self.limits.max_message_bytes;
        let mut runs: Vec<Vec<StoredEvent>> = Vec::new();
        let (mut run, mut bytes) = (Vec::new(), base);
        for entry in entries {
            // Each entry adds itself and a comma.
            let size = serde_json::to_string(&entry).map_err(HostError::corrupt)?.len() + 1;
            if !run.is_empty() && bytes.saturating_add(size) > limit {
                runs.push(std::mem::take(&mut run));
                bytes = base;
            }
            bytes = bytes.saturating_add(size);
            run.push(entry);
        }
        runs.push(run);
        let last = runs.len().saturating_sub(1);
        runs.into_iter()
            .enumerate()
            .map(|(at, run)| {
                let dropped = dropped_through.filter(|_| at == last);
                self.notice(source, active, target, run, dropped, false)
            })
            .collect()
    }

    /// A notice of rewrite `active` to view key or partition `target`
    /// ([`Address::view_target`]).
    pub(super) fn notice(
        &self,
        source: &StreamId,
        active: &Active,
        target: &str,
        entries: Vec<StoredEvent>,
        dropped_through: Option<u64>,
        done: bool,
    ) -> Result<Outgoing, HostError> {
        Ok(Outgoing {
            target: Target::Object(view_target(target)?),
            message: Message::Rewritten {
                source: source.clone(),
                rewrite: active.id.clone(),
                ordinal: active.ordinal,
                entries,
                dropped_through,
                done,
            },
        })
    }

    /// Stage `notices` in their keys' lanes, and remember each key, to tell it when the rewrite
    /// is done.
    pub(super) fn stage_notices(
        &self,
        conn: &dyn SqlConn,
        notices: &[Outgoing],
        now: Millis,
    ) -> Result<(), HostError> {
        for notice in notices {
            if let Some(target) = notice.target.object().and_then(Address::view_target) {
                self.ensure(conn, TableGroup::Rewrites)?;
                conn.exec(
                    "INSERT INTO gesta_rewrite_reached (target) VALUES (?1)
                     ON CONFLICT (target) DO NOTHING",
                    &[target.into()],
                )?;
            }
        }
        self.stage(conn, notices, now)
    }

    /// Stage `messages` in the outbox. The drain is due only if one can go now: a lane whose
    /// head the hold keeps back waits for its end, which makes the drain due anyway.
    pub(super) fn stage(
        &self,
        conn: &dyn SqlConn,
        messages: &[Outgoing],
        now: Millis,
    ) -> Result<(), HostError> {
        let mut due = false;
        for message in messages {
            let (lane, body) = self.outbox_row(message)?;
            conn.exec(
                "INSERT INTO gesta_outbox (target, lane, body, attempts, next_at)
                 VALUES (?1, ?1, ?2, 0, ?3)",
                &[lane.as_str().into(), body.into(), SqlValue::int(now)],
            )?;
            due = due || !self.held_back(conn, &lane)?;
        }
        if due {
            self.schedule_drain(conn, now)?;
        }
        Ok(())
    }

    fn store_change(&self, conn: &dyn SqlConn, new: &StoredEvent) -> Result<(), HostError> {
        let payload = self.encode("event", &new.payload)?;
        conn.exec(
            "UPDATE gesta_events SET kind = ?2, rev = ?3, payload = ?4 WHERE seq = ?1",
            &[SqlValue::int(new.seq), new.kind.as_str().into(), new.rev.into(), payload.into()],
        )?;
        let event = serde_json::to_string(new).map_err(HostError::corrupt)?;
        self.ensure(conn, TableGroup::Rewrites)?;
        conn.exec(
            "INSERT INTO gesta_rewrite_changes (seq, event) VALUES (?1, ?2)
             ON CONFLICT (seq) DO UPDATE SET event = excluded.event",
            &[SqlValue::int(new.seq), event.into()],
        )?;
        Ok(())
    }

    /// Rewrite a page of the copies of what changed still at the source, table by table, and leave
    /// out the errors kept with them: one can quote any event of the history. Then refold. A
    /// rewrite that changed nothing ends here, unless it recalled: the holders have yet to hear
    /// that it is done, and a copy here may be of an event removed.
    fn rewrite_copies(
        &self,
        conn: &dyn SqlConn,
        active: &Active,
        keys: &SealKeys,
        now: Millis,
    ) -> Result<RewriteStep, HostError> {
        if active.changed == 0 && self.base(conn)? == 0 {
            return self.finish_rewrite(conn, active, now);
        }
        let table = active.copying.as_deref().unwrap_or(COPY_TABLES[0]);
        let Some(at) = COPY_TABLES.iter().position(|known| *known == table) else {
            return Err(HostError::corrupt(format!("rewrite {} copies {table}", active.id)));
        };
        let page = self.page_rows();
        let column = if table == REACHED { "target" } else { "body" };
        let error = match table {
            "gesta_outbox" => "last_error",
            "gesta_dead" => "error",
            _ => "NULL",
        };
        // A table the instance never created holds no copies.
        let rows = match self.holds(conn, table)? {
            true => conn.query(
                &format!(
                    "SELECT id, {column}, {error} FROM {table} WHERE id > ?1 ORDER BY id LIMIT ?2"
                ),
                &[SqlValue::int(active.cursor), SqlValue::int(page as u64)],
            )?,
            false => Vec::new(),
        };
        let stream = self.stream()?;
        let removed = Recall {
            id: 0,
            source: stream.clone(),
            rewrite: active.id.clone(),
            name: active.rewrite.clone(),
            input: active.input.clone(),
            through: self.floor(conn)?,
        };
        let (keys, made) = match removed.through > 0 && self.model.vault().is_some() {
            true => self.with_own_key(conn, keys)?,
            false => (keys.clone(), None),
        };
        let mut recalling = Recalling::new(&keys);
        let mut last = active.cursor;
        let (mut done, mut changed, mut quoting) = (Vec::new(), Vec::new(), Vec::new());
        for row in &rows {
            let cols = Cols::new(row, "copy");
            last = cols.u64(0)?;
            if table == REACHED {
                done.push(self.notice(&stream, active, cols.str(1)?, Vec::new(), None, true)?);
                continue;
            }
            let mut message: Message = cols.decode(1)?;
            if self.rewrite_copy(conn, active, &removed, &mut recalling, &mut message)? {
                let body = serde_json::to_string(&message).map_err(HostError::corrupt)?;
                changed.push((last, body));
            }
            if cols.get(2)?.as_str().is_some_and(|error| error != LEFT_OUT) {
                quoting.push(last);
            }
        }
        if let Some(fetch) = recalling.fetch() {
            return Ok(fetch);
        }
        if let Some((to, wrapped)) = made.filter(|_| recalling.sealed_own) {
            self.insert_key(conn, &to, &wrapped)?;
        }
        self.recalled_with(&recalling);
        for (id, body) in changed {
            conn.exec(
                &format!("UPDATE {table} SET body = ?2 WHERE id = ?1"),
                &[SqlValue::int(id), body.into()],
            )?;
        }
        for id in quoting {
            conn.exec(
                &format!("UPDATE {table} SET {error} = ?2 WHERE id = ?1"),
                &[SqlValue::int(id), LEFT_OUT.into()],
            )?;
        }
        self.job_items(rows.len() as u64);
        self.stage(conn, &done, now)?;
        let id = active.id.as_str();
        match COPY_TABLES.get(at + 1) {
            _ if rows.len() >= page => self.change_in(
                conn,
                TableGroup::Rewrites,
                "UPDATE gesta_rewrites SET cursor = ?2 WHERE id = ?1",
                &[id.into(), SqlValue::int(last)],
            )?,
            Some(next) => self.change_in(
                conn,
                TableGroup::Rewrites,
                "UPDATE gesta_rewrites SET copying = ?2, cursor = 0 WHERE id = ?1",
                &[id.into(), (*next).into()],
            )?,
            None => {
                self.leave_out_errors(conn, active, now)?;
                self.change_in(
                    conn,
                    TableGroup::Rewrites,
                    "UPDATE gesta_rewrites SET state = ?2, cursor = ?3, copying = NULL,
                         state_json = NULL
                     WHERE id = ?1",
                    &[id.into(), REFOLD.into(), SqlValue::int(self.fold_start(conn)?)],
                )?
            }
        };
        Ok(RewriteStep::More)
    }

    /// Leave out the errors kept apart from the copies: a stopped lane's, a compaction's, and those
    /// of earlier rewrites, of which the kind stays. A projection's status object was told of the
    /// lanes in trouble, and is told again, in the same transaction.
    fn leave_out_errors(
        &self,
        conn: &dyn SqlConn,
        active: &Active,
        now: Millis,
    ) -> Result<(), HostError> {
        let lanes = conn.query(
            "SELECT l.lane, l.open_since, l.stopped_at, o.body
             FROM gesta_lanes l LEFT JOIN gesta_outbox o ON o.id = l.stopped_id
             WHERE l.open_since IS NOT NULL OR l.stopped_id IS NOT NULL",
            &[],
        )?;
        for row in &lanes {
            let cols = Cols::new(row, "lane");
            let error = LEFT_OUT.to_string();
            let (event, at) = match cols.get(1)? {
                SqlValue::Null => {
                    let seq = cols.decode(3).map_or(0, |message| super::entry_seq(&message));
                    (LaneEvent::Stopped { seq, error }, cols.u64(2)?)
                }
                _ => (LaneEvent::BreakerOpened { error }, cols.u64(1)?),
            };
            self.report_lane_at(conn, cols.str(0)?, event, at, now)?;
        }
        conn.exec(
            "UPDATE gesta_lanes SET stopped_error = ?1 WHERE stopped_id IS NOT NULL",
            &[LEFT_OUT.into()],
        )?;
        self.change_in(
            conn,
            TableGroup::Compaction,
            "UPDATE gesta_compaction SET error = ?1 WHERE error IS NOT NULL",
            &[LEFT_OUT.into()],
        )?;
        let failed = self.query_in(
            conn,
            TableGroup::Rewrites,
            "SELECT id, rewrite, error FROM gesta_rewrites WHERE error IS NOT NULL AND id <> ?1",
            &[active.id.as_str().into()],
        )?;
        for row in &failed {
            let cols = Cols::new(row, "failed rewrite");
            let (id, reason) = (cols.str(0)?, reasons::stopped(cols.str(1)?, cols.str(2)?));
            self.change_in(
                conn,
                TableGroup::Rewrites,
                "UPDATE gesta_rewrites SET error = ?2 WHERE id = ?1",
                &[id.into(), reason.into()],
            )?;
        }
        Ok(())
    }

    /// `keys`, and the instance's own key as a recall names it (`o:{instance}`), with the row to
    /// store if it was made now.
    fn with_own_key(
        &self,
        conn: &dyn SqlConn,
        keys: &SealKeys,
    ) -> Result<(SealKeys, Option<(String, Wrapped)>), HostError> {
        let (own, made) = self.own_key(conn)?;
        let mut keys = keys.clone();
        let to = format!("o:{}", self.name);
        match own {
            Some(key) => keys.insert(to, key),
            None => keys.forgotten(to),
        }
        Ok((keys, made))
    }

    /// Put the rewritten version of the event `message` carries in its place, if the rewrite
    /// changed it; a projection batch is projected again from it. An event the instance removed
    /// (`removed`: a dead letter's) has no change recorded, so the rewrite is applied to the copy
    /// itself; a projection batch of one can no longer be made again, and is left empty. Whether
    /// it changed.
    fn rewrite_copy(
        &self,
        conn: &dyn SqlConn,
        active: &Active,
        removed: &Recall,
        recalling: &mut Recalling<'_>,
        message: &mut Message,
    ) -> Result<bool, HostError> {
        if reasons::blank(message) {
            return Ok(true);
        }
        let stream = &removed.source;
        if let Message::Project { projection, source, seq, statements, rewritten, .. } = message
            && source == stream
        {
            let fence = active.fence();
            if *seq <= removed.through && !rewritten.iter().any(|known| known == fence) {
                statements.clear();
                rewritten.push(fence.to_string());
                return Ok(true);
            }
            return self.project_again(conn, active, projection, *seq, statements, rewritten);
        }
        let event = match message {
            Message::Event { source, event, .. } | Message::Sink { source, event, .. }
                if source == stream =>
            {
                event
            }
            Message::Control { control: Control::Feed { source, event } } if source == stream => {
                event
            }
            _ => return Ok(false),
        };
        if active.deletes() {
            if event.seq > active.through || event.is_dropped() {
                return Ok(false);
            }
            *event = event.dropped();
            return Ok(true);
        }
        if event.seq <= removed.through {
            let new = self.recall_event(removed, event, recalling)?;
            let changed = new.is_some();
            *event = new.unwrap_or_else(|| event.clone());
            return Ok(changed);
        }
        let rows = self.query_in(
            conn,
            TableGroup::Rewrites,
            "SELECT event FROM gesta_rewrite_changes WHERE seq = ?1",
            &[SqlValue::int(event.seq)],
        )?;
        match rows.first() {
            Some(row) => {
                *event = Cols::new(row, "rewrite change").decode(0)?;
                Ok(true)
            }
            None => Ok(false),
        }
    }

    /// A batch of `projection` for event `seq`, still at the source, made again from what the
    /// rewrite made of the event (nothing, for one dropped or deleted), and marked with the
    /// rewrite, so applying it writes the rewrite's fence row too. One a delete emptied stays so:
    /// the database refuses whatever comes after a drop. Whether it changed.
    fn project_again(
        &self,
        conn: &dyn SqlConn,
        active: &Active,
        projection: &str,
        seq: u64,
        statements: &mut Vec<gesta_core::Statement>,
        rewritten: &mut Vec<String>,
    ) -> Result<bool, HostError> {
        if rewritten.iter().any(|known| known == active.fence() || known == DROPPED) {
            return Ok(false);
        }
        let new = if active.deletes() {
            if seq > active.through {
                return Ok(false);
            }
            None
        } else {
            let rows = self.query_in(
                conn,
                TableGroup::Rewrites,
                "SELECT event FROM gesta_rewrite_changes WHERE seq = ?1",
                &[SqlValue::int(seq)],
            )?;
            match rows.first() {
                Some(row) => Some(Cols::new(row, "rewrite change").decode::<StoredEvent>(0)?),
                None => return Ok(false),
            }
        };
        let kit = self.aggregate_kit()?;
        *statements = match new.filter(|new| !new.is_dropped()) {
            Some(new) => {
                let new = kit.upcast(new)?;
                let route = Route::projection(projection);
                kit.route(&route, &self.address.key, &new)?
                    .into_iter()
                    .find_map(|outgoing| match outgoing.message {
                        Message::Project { statements, .. } => Some(statements),
                        _ => None,
                    })
                    .unwrap_or_default()
            }
            None => Vec::new(),
        };
        rewritten.push(active.fence().to_string());
        Ok(true)
    }

    /// Fold the next page of the rewritten history into the staged state; past `through`, swap
    /// it in. A staged state folded under another `STATE_REV` (a deploy since) starts over.
    fn rewrite_refold(
        &self,
        conn: &dyn SqlConn,
        active: &Active,
        fetched: Option<(&SegmentRef, Option<&[u8]>)>,
        now: Millis,
    ) -> Result<RewriteStep, HostError> {
        if active.deletes() {
            return match active.error {
                None => self.finish_delete(conn, active, now),
                Some(_) => self.end_unfolded(conn, active, now),
            };
        }
        let kit = self.aggregate_kit()?;
        let rev = kit.state_rev();
        let staged = active.staged.as_ref().filter(|staged| staged["rev"] == rev);
        let (state, cursor) = match staged {
            Some(staged) => (staged["state"].clone(), active.cursor),
            None => (kit.initial()?, self.fold_start(conn)?),
        };
        if cursor >= active.through {
            conn.exec(
                "UPDATE gesta_meta SET state = ?1, state_rev = ?2, rewrites = rewrites + 1
                 WHERE id = 1",
                &[self.encode("state", &state)?.into(), rev.into()],
            )?;
            return self.finish_rewrite(conn, active, now);
        }
        let entries = match self.history_page(conn, cursor, self.page_rows())? {
            HistoryPage::Local(entries) => upto(entries, active.through),
            HistoryPage::Archived(segment) => match fetched.filter(|(given, _)| **given == segment)
            {
                Some((_, bytes)) => {
                    upto(self.read_segment(&segment, bytes, cursor, usize::MAX)?, active.through)
                }
                None => return Ok(RewriteStep::Fetch(segment)),
            },
        };
        let Some(last) = entries.last().map(|entry| entry.position) else {
            let problem = format!("history ends at {cursor}, before {}", active.through);
            return Err(HostError::corrupt(problem));
        };
        self.job_items(entries.len() as u64);
        let events: Vec<StoredEvent> = entries.into_iter().map(|entry| entry.event).collect();
        let state = kit.fold(state, &events)?;
        let staged = serde_json::json!({ "rev": rev, "state": state });
        self.change_in(
            conn,
            TableGroup::Rewrites,
            "UPDATE gesta_rewrites SET cursor = ?2, state_json = ?3 WHERE id = ?1",
            &[
                active.id.as_str().into(),
                SqlValue::int(last),
                self.encode("staged state", &staged)?.into(),
            ],
        )?;
        Ok(RewriteStep::More)
    }

    /// A delete's last transaction: every event at or below `through` goes (its rows; its
    /// segments, queued as garbage), the floor rises to `through`, the state is `initial()`
    /// again, receipts are blanked and timers go, the holders of what it removed are forgotten, and
    /// so is the instance's own subject. The version stays. Only a delete that told every consumer gets
    /// here: any other keeps it all ([`Object::end_unfolded`]).
    fn finish_delete(
        &self,
        conn: &dyn SqlConn,
        active: &Active,
        now: Millis,
    ) -> Result<RewriteStep, HostError> {
        let kit = self.aggregate_kit()?;
        let through = SqlValue::int(active.through);
        let events = Log::Events.as_str();
        conn.exec("DELETE FROM gesta_events WHERE seq <= ?1", std::slice::from_ref(&through))?;
        let segments = self.query_in(
            conn,
            TableGroup::Archive,
            "SELECT key FROM gesta_segments WHERE log = ?1",
            &[events.into()],
        )?;
        for row in &segments {
            self.queue_garbage(conn, Cols::new(row, "segment").str(0)?, now)?;
        }
        self.change_in(
            conn,
            TableGroup::Archive,
            "DELETE FROM gesta_segments WHERE log = ?1",
            &[events.into()],
        )?;
        self.change_in(
            conn,
            TableGroup::Archive,
            "DELETE FROM gesta_segment_sources WHERE log = ?1",
            &[events.into()],
        )?;
        // Each command id stays until its receipt would have been pruned, so a sender whose
        // answer was lost does not apply the command again. Nothing that quotes the command does.
        conn.exec(
            "UPDATE gesta_receipts SET fingerprint = ?1, reply = 'null', token = '', parts = ''
             WHERE fingerprint != ?1",
            &[super::BLANKED.into()],
        )?;
        conn.exec(
            "DELETE FROM gesta_outbox WHERE lane LIKE ?1",
            &[format!("{}%", super::TIMER).into()],
        )?;
        self.change_in(conn, TableGroup::Compaction, "DELETE FROM gesta_holders", &[])?;
        // Nothing is left of the roll-up either.
        self.change_in(
            conn,
            TableGroup::Compaction,
            "UPDATE gesta_compaction SET base = 0, rolled = 0, refused = 0, error = NULL",
            &[],
        )?;
        if self.model.vault().is_some() {
            self.tombstone(conn, &format!("o:{}", self.name), now)?;
        }
        conn.exec(
            "UPDATE gesta_meta SET state = ?1, state_rev = ?2, floor = ?3, rewrites = rewrites + 1
             WHERE id = 1",
            &[self.encode("state", &kit.initial()?)?.into(), kit.state_rev().into(), through],
        )?;
        self.finish_rewrite(conn, active, now)
    }

    /// End a failed rewrite that leaves the state as it is: a delete that stopped, whose events
    /// the next one needs, or a rewrite whose refold panicked. It counts as a rewrite all the
    /// same: a merging key that heard of it takes no answer that counts fewer
    /// ([`Message::Rewritten`]'s `ordinal`).
    fn end_unfolded(
        &self,
        conn: &dyn SqlConn,
        active: &Active,
        now: Millis,
    ) -> Result<RewriteStep, HostError> {
        conn.exec("UPDATE gesta_meta SET rewrites = rewrites + 1 WHERE id = 1", &[])?;
        self.finish_rewrite(conn, active, now)
    }

    /// End the rewrite: done, or failed if it stopped at an event. Its input and fingerprint are
    /// blanked, so nothing keeps what it looked for; so are the plans of settled decisions.
    fn finish_rewrite(
        &self,
        conn: &dyn SqlConn,
        active: &Active,
        now: Millis,
    ) -> Result<RewriteStep, HostError> {
        let state = match active.error {
            Some(_) => {
                self.job_outcome(JobOutcome::Failed);
                FAILED
            }
            None => DONE,
        };
        // The receipt's token: a read of a key the rewrite reached waits for the key's pass.
        let mut token = Token::new();
        let stream = self.stream()?;
        for row in &self.query_in(
            conn,
            TableGroup::Rewrites,
            "SELECT target FROM gesta_rewrite_reached",
            &[],
        )? {
            let reached = Address::parse_view_target(Cols::new(row, "reached").str(0)?);
            if let Some(key) = reached.map(|reached| reached.viewed()) {
                token.add_rewrite(&key.name, &key.key, &stream, &active.id);
            }
        }
        self.change_in(
            conn,
            TableGroup::Rewrites,
            "UPDATE gesta_rewrites SET state = ?2, input = NULL, fingerprint = NULL,
                 state_json = NULL, finished = ?3, token = ?4
             WHERE id = ?1",
            &[active.id.as_str().into(), state.into(), SqlValue::int(now), token.encode().into()],
        )?;
        self.change_in(conn, TableGroup::Rewrites, "DELETE FROM gesta_rewrite_changes", &[])?;
        self.change_in(conn, TableGroup::Rewrites, "DELETE FROM gesta_rewrite_reached", &[])?;
        self.blank_settled(conn)?;
        conn.exec("DELETE FROM gesta_jobs WHERE name = ?1", &[REWRITE_JOB.into()])?;
        // Kept for the retention window, so a resend gets the same answer; then pruned.
        conn.exec(
            "INSERT INTO gesta_jobs (name, due_at) VALUES (?1, ?2)
             ON CONFLICT (name) DO UPDATE SET due_at = MIN(due_at, excluded.due_at)",
            &[super::PRUNE_JOB.into(), SqlValue::int(now.saturating_add(self.limits.retention()))],
        )?;
        // The hold ends: what the drain held back goes now.
        self.schedule_drain(conn, now)?;
        // A rewrite run's poke reports, in this transaction.
        self.settle_pokes(conn, now)?;
        // A compaction waited for the history to stand still.
        self.wake_compaction(conn, now)?;
        Ok(RewriteStep::Done)
    }
}

/// The entries at or below `through`: what a rewrite accepted at `through` reaches.
fn upto(mut entries: Vec<HistoryEntry>, through: u64) -> Vec<HistoryEntry> {
    entries.retain(|entry| entry.position <= through);
    entries
}

/// Whether `error`, met storing a replacement, stops the rewrite rather than waiting for a retry.
fn stops(error: &HostError) -> bool {
    matches!(error, HostError::TooLarge { .. } | HostError::Unsealed { .. } | HostError::Sealed(_))
}

/// The view key or partition that `target` names. A copy whose holder cannot be told fails the
/// rewrite: it is never passed over.
pub(super) fn view_target(target: &str) -> Result<Address, HostError> {
    Address::parse_view_target(target)
        .ok_or_else(|| HostError::corrupt(format!("view target {target}")))
}
