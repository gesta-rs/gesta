//! The model every platform runs for conformance: ledgers, three views, a mirroring policy and a
//! saga that moves money between ledgers.
//!
//! Ids look like `{prefix}:{name}`. The `Activity` view is keyed by the prefix, so each scenario
//! (and each run against a persistent deployment) gets its own fan-in key.
//!
//! The two views take backfill's two paths: `Totals` is keyed by source (each ledger feeds its own
//! key, in stream order), `Activity` merges many ledgers at one key (a new ledger holds what it
//! routes there until `Activity`'s backfill run has passed its barrier).
//!
//! `Causal` sees each mirrored credit and the credit `Mirror` made of it, at one key: the effect
//! must never be applied first. A credit of [`POISON`] is one `Causal` cannot apply, so its
//! effect waits on a cause that is dead-lettered. The `Move` saga debits a ledger, credits
//! another, and waits for the second to confirm, within a deadline.
//!
//! [`profile`]'s profiles hold personal data sealed under both kinds of subject, under the
//! vault's root [`VAULT_ROOT`], and forget it in every way a model can.
//!
//! [`settle`]'s decision debits one ledger and credits another at once; a policy and a saga send
//! it too.
//!
//! [`Recorded`], a handler projection, posts every ledger event to a recorder at
//! [`RECORDER_URL`] (memory: an endpoint in memory; the conformance Worker: its `Recorder`
//! Durable Object), which keeps each entry once, by key.
//!
//! [`till`]'s tills are compacted, and feed a view with relays and one split into partitions.
//!
//! Old history is archived to [`ARCHIVE`]. `Bulk` commits many (padded) credits at once, for
//! runs that fill an object. The `rev2` feature bumps `Ledger::STATE_REV` and `Activity::REV`,
//! so a Worker rebuilt with it refolds both from their history. The `rolled-back` feature builds
//! the fixture without [`till::Takings`], as [`rolled_back`] does in memory.

pub mod profile;
pub mod settle;
pub mod till;

pub use profile::VAULT_ROOT;

use gesta_core::{
    Address, Aggregate, Command, Cx, Effects, Envelope, Event, Handler, Handles, Keys, Model,
    ObjectKind, Policy, PolicyOf, Rewrite, Rewritten, Steps, Stored, Vault, View, ViewOf, When,
    bindings::{Binding, BlobStore},
    saga,
};
use serde::{Deserialize, Serialize};

pub const MODEL: &str = "Conformance";

/// Where old history goes.
pub const ARCHIVE: Binding<BlobStore> = Binding::new("ARCHIVE");

/// The handler projection of every ledger event: the platform's `HttpHandler` posts each
/// batch of [`RECORDED_BATCH`] entries at most to [`RECORDER_URL`].
pub struct Recorded;

impl Handler for Recorded {
    const NAME: &'static str = "Recorded";
}

/// Where [`Recorded`]'s handler posts. The conformance Worker routes it to its `Recorder`
/// Durable Object; it never leaves the Worker.
pub const RECORDER_URL: &str = "https://recorder.conformance.invalid/entries";

/// The most entries of one stream a call to [`Recorded`]'s handler carries.
pub const RECORDED_BATCH: usize = 4;

/// The key [`Recorded`]'s handler gives event `seq` of ledger `id`: what the recorder refuses
/// by.
pub fn recorded_key(id: &str, seq: u64) -> String {
    format!("{}/{}/{id}/{seq}", Recorded::NAME, <Ledger as Aggregate>::NAME)
}

/// The Postgres database, through Hyperdrive, that the `postgres` build projects to
/// (`Balances`).
pub const PG: Binding<gesta_core::bindings::Postgres> = Binding::new("PG");

/// Each ledger's credits and debits in Postgres (the `postgres` feature). Its SQL adds to what
/// the row holds, so an event applied twice, or not at all, shows in the totals.
#[cfg(feature = "postgres")]
pub struct Balances;

/// The table `Balances` (the `postgres` feature) writes, made the first time a batch finds it
/// missing.
pub const BALANCES_TABLE: &str = "conformance_balances";

#[cfg(feature = "postgres")]
impl gesta_core::Projection for Balances {
    const NAME: &'static str = "Balances";
    type Database = gesta_core::bindings::Postgres;
    const DATABASE: Binding<gesta_core::bindings::Postgres> = PG;
    const SETUP: &'static [&'static str] = &["CREATE TABLE IF NOT EXISTS conformance_balances (
        ledger TEXT PRIMARY KEY, credited BIGINT NOT NULL DEFAULT 0,
        debited BIGINT NOT NULL DEFAULT 0, entries BIGINT NOT NULL DEFAULT 0)"];
}

/// What `event` moves: (credited, debited, entries).
#[cfg(feature = "postgres")]
fn moved(event: &LedgerEvent) -> (i64, i64, i64) {
    let amount = |n: &u64| i64::try_from(*n).unwrap_or(i64::MAX);
    match event {
        LedgerEvent::Credited { amount: n, .. } => (amount(n), 0, 1),
        LedgerEvent::Debited { amount: n } => (0, amount(n), 1),
        _ => (0, 0, 0),
    }
}

#[cfg(feature = "postgres")]
fn add(ledger: &str, (credited, debited, entries): (i64, i64, i64), sql: &mut gesta_core::Sql) {
    sql.exec(
        "INSERT INTO conformance_balances (ledger, credited, debited, entries)
         VALUES ($1, $2, $3, $4)
         ON CONFLICT (ledger) DO UPDATE SET
           credited = conformance_balances.credited + EXCLUDED.credited,
           debited = conformance_balances.debited + EXCLUDED.debited,
           entries = conformance_balances.entries + EXCLUDED.entries",
        [ledger.into(), credited.into(), debited.into(), entries.into()],
    );
}

#[cfg(feature = "postgres")]
impl gesta_core::ProjectionOf<Ledger> for Balances {
    fn project(e: &Envelope<LedgerEvent>, sql: &mut gesta_core::Sql) {
        let moves = moved(&e.event);
        if moves != (0, 0, 0) {
            add(e.stream.id.as_str(), moves, sql);
        }
    }
}

/// A rewritten event moves the row by what its new version moves less what the old one did.
#[cfg(feature = "postgres")]
impl gesta_core::RewriteOf<Ledger> for Balances {
    fn rewrite(
        old: &Envelope<LedgerEvent>,
        new: Option<&Envelope<LedgerEvent>>,
        sql: &mut gesta_core::Sql,
    ) {
        let (before, after) = (moved(&old.event), new.map_or((0, 0, 0), |new| moved(&new.event)));
        if before != after {
            let delta = (after.0 - before.0, after.1 - before.1, after.2 - before.2);
            add(old.stream.id.as_str(), delta, sql);
        }
    }
}

/// The revision `rev2` builds bump to.
const FIXTURE_REV: u32 = if cfg!(feature = "rev2") { 2 } else { 1 };

pub struct Ledger;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type")]
pub enum LedgerEvent {
    Credited {
        amount: u64,
        mirror: bool,
        /// Padding from `Bulk`; absent from other credits.
        #[serde(default, skip_serializing_if = "String::is_empty")]
        memo: String,
        /// The credit this one mirrors, `{id}#{seq}` ([`Mirror`]).
        #[serde(default, skip_serializing_if = "Option::is_none")]
        of: Option<String>,
    },
    Debited {
        amount: u64,
    },
    /// A [`Transfer`] asked for: the `Move` saga at `key` takes it from here.
    Transferring {
        key: String,
        to: String,
        amount: u64,
        within_ms: u64,
    },
    /// The ledger confirmed the transfer at `key` reached it.
    Confirmed {
        key: String,
    },
}

impl Event for LedgerEvent {
    fn kind(&self) -> &'static str {
        match self {
            LedgerEvent::Credited { .. } => "Credited",
            LedgerEvent::Debited { .. } => "Debited",
            LedgerEvent::Transferring { .. } => "Transferring",
            LedgerEvent::Confirmed { .. } => "Confirmed",
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct Balance {
    pub balance: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type")]
pub enum LedgerRejection {
    InvalidAmount,
    Insufficient {
        balance: u64,
        requested: u64,
    },
    /// A transfer needs a saga key.
    MissingKey,
}

/// Credit a ledger. With `mirror`, the `Mirror` policy credits `{id}~mirror` the same amount.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Credit {
    pub amount: u64,
    #[serde(default)]
    pub mirror: bool,
    /// The credit this one mirrors, `{id}#{seq}`: set by [`Mirror`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub of: Option<String>,
}

/// A credit of this amount cannot be applied by `Activity` (its `evolve` panics): settled by a
/// decision, it is an event the key holds and has to give up.
pub const UNCOUNTED: u64 = 13_014;

/// A credit of this amount cannot be applied by `Causal` (its `evolve` panics): the cause in the
/// stuck-cause scenario.
pub const POISON: u64 = 13_013;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Debit {
    pub amount: u64,
}

impl Command for Credit {
    const NAME: &'static str = "Credit";
    type Reply = Balance;
    type Rejection = LedgerRejection;
}

/// A bug on purpose: `decide` panics. Platforms must roll back, answer (not hang), and carry on.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Panic;

impl Command for Panic {
    const NAME: &'static str = "Panic";
    type Reply = ();
    type Rejection = LedgerRejection;
}

impl Command for Debit {
    const NAME: &'static str = "Debit";
    type Reply = Balance;
    type Rejection = LedgerRejection;
}

/// `count` credits of 1 in one commit, each with a memo of `memo_bytes` bytes.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Bulk {
    pub count: u32,
    pub memo_bytes: u32,
}

impl Command for Bulk {
    const NAME: &'static str = "Bulk";
    type Reply = Balance;
    type Rejection = LedgerRejection;
}

/// Move `amount` to ledger `to` through the `Move` saga at `key`. It finishes once `to`
/// confirms ([`Confirm`]), and gives up `within_ms` after it started.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Transfer {
    pub key: String,
    pub to: String,
    pub amount: u64,
    pub within_ms: u64,
}

impl Command for Transfer {
    const NAME: &'static str = "Transfer";
    type Reply = ();
    type Rejection = LedgerRejection;
}

/// Confirm that the transfer at `key` reached this ledger.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Confirm {
    pub key: String,
}

impl Command for Confirm {
    const NAME: &'static str = "Confirm";
    type Reply = ();
    type Rejection = LedgerRejection;
}

/// The most credits one `Bulk` commits.
pub const MAX_BULK: u32 = 10_000;

impl Aggregate for Ledger {
    const NAME: &'static str = "Ledger";
    const STATE_REV: u32 = FIXTURE_REV;
    type State = Balance;
    type Event = LedgerEvent;

    fn initial() -> Balance {
        Balance::default()
    }

    fn evolve(state: &mut Balance, event: &LedgerEvent) {
        match event {
            LedgerEvent::Credited { amount, .. } => {
                state.balance = state.balance.saturating_add(*amount)
            }
            LedgerEvent::Debited { amount } => {
                state.balance = state.balance.saturating_sub(*amount)
            }
            LedgerEvent::Transferring { .. } | LedgerEvent::Confirmed { .. } => {}
        }
    }
}

impl Handles<Credit> for Ledger {
    fn decide(
        _: &Balance,
        command: &Credit,
        _: &Cx<'_>,
    ) -> Result<Vec<LedgerEvent>, LedgerRejection> {
        if command.amount == 0 {
            return Err(LedgerRejection::InvalidAmount);
        }
        Ok(vec![LedgerEvent::Credited {
            amount: command.amount,
            mirror: command.mirror,
            memo: String::new(),
            of: command.of.clone(),
        }])
    }

    fn reply(state: &Balance, _: &[LedgerEvent]) -> Balance {
        state.clone()
    }
}

/// A timer whose effect is observable without calling its owner again.
#[derive(Debug, Serialize, Deserialize)]
pub struct Later {
    pub delay: u64,
}

impl Command for Later {
    const NAME: &'static str = "Later";
    type Reply = ();
    type Rejection = LedgerRejection;
}

impl Handles<Later> for Ledger {
    fn decide(
        _: &Balance,
        later: &Later,
        cx: &Cx<'_>,
    ) -> Result<Vec<LedgerEvent>, LedgerRejection> {
        cx.schedule_self(When::After(later.delay), Credit { amount: 7, mirror: true, of: None });
        Ok(Vec::new())
    }

    fn reply(_: &Balance, _: &[LedgerEvent]) {}
}

impl Handles<Bulk> for Ledger {
    fn decide(
        _: &Balance,
        command: &Bulk,
        _: &Cx<'_>,
    ) -> Result<Vec<LedgerEvent>, LedgerRejection> {
        if command.count == 0 || command.count > MAX_BULK {
            return Err(LedgerRejection::InvalidAmount);
        }
        let memo = "m".repeat(command.memo_bytes as usize);
        let credit = LedgerEvent::Credited { amount: 1, mirror: false, memo, of: None };
        Ok(vec![credit; command.count as usize])
    }

    fn reply(state: &Balance, _: &[LedgerEvent]) -> Balance {
        state.clone()
    }
}

impl Handles<Panic> for Ledger {
    #[allow(clippy::panic)]
    fn decide(_: &Balance, _: &Panic, _: &Cx<'_>) -> Result<Vec<LedgerEvent>, LedgerRejection> {
        panic!("Panic: a deliberate bug in decide")
    }

    fn reply(_: &Balance, _: &[LedgerEvent]) {}
}

impl Handles<Debit> for Ledger {
    fn decide(
        state: &Balance,
        command: &Debit,
        _: &Cx<'_>,
    ) -> Result<Vec<LedgerEvent>, LedgerRejection> {
        if command.amount == 0 {
            return Err(LedgerRejection::InvalidAmount);
        }
        if command.amount > state.balance {
            return Err(LedgerRejection::Insufficient {
                balance: state.balance,
                requested: command.amount,
            });
        }
        Ok(vec![LedgerEvent::Debited { amount: command.amount }])
    }

    fn reply(state: &Balance, _: &[LedgerEvent]) -> Balance {
        state.clone()
    }
}

impl Handles<Transfer> for Ledger {
    fn decide(
        _: &Balance,
        command: &Transfer,
        _: &Cx<'_>,
    ) -> Result<Vec<LedgerEvent>, LedgerRejection> {
        if command.key.is_empty() {
            return Err(LedgerRejection::MissingKey);
        }
        if command.amount == 0 {
            return Err(LedgerRejection::InvalidAmount);
        }
        Ok(vec![LedgerEvent::Transferring {
            key: command.key.clone(),
            to: command.to.clone(),
            amount: command.amount,
            within_ms: command.within_ms,
        }])
    }

    fn reply(_: &Balance, _: &[LedgerEvent]) {}
}

impl Handles<Confirm> for Ledger {
    fn decide(
        _: &Balance,
        command: &Confirm,
        _: &Cx<'_>,
    ) -> Result<Vec<LedgerEvent>, LedgerRejection> {
        if command.key.is_empty() {
            return Err(LedgerRejection::MissingKey);
        }
        Ok(vec![LedgerEvent::Confirmed { key: command.key.clone() }])
    }

    fn reply(_: &Balance, _: &[LedgerEvent]) {}
}

/// Per-ledger totals, plus a check that events arrived in stream order. Keyed by source.
pub struct Totals;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TotalsState {
    pub credits: u32,
    pub debits: u32,
    pub balance: u64,
    pub last_seq: u64,
    pub in_order: bool,
}

impl View for Totals {
    const NAME: &'static str = "Totals";
    type State = TotalsState;

    fn initial(_: &str) -> TotalsState {
        TotalsState { credits: 0, debits: 0, balance: 0, last_seq: 0, in_order: true }
    }
}

impl ViewOf<Ledger> for Totals {
    fn evolve(totals: &mut TotalsState, e: &Envelope<LedgerEvent>) {
        // Every ledger event routes here, so seqs must arrive contiguously.
        totals.in_order &= e.seq == totals.last_seq + 1;
        totals.last_seq = e.seq;
        match e.event {
            LedgerEvent::Credited { amount, .. } => {
                totals.credits += 1;
                totals.balance = totals.balance.saturating_add(amount);
            }
            LedgerEvent::Debited { amount } => {
                totals.debits += 1;
                totals.balance = totals.balance.saturating_sub(amount);
            }
            LedgerEvent::Transferring { .. } | LedgerEvent::Confirmed { .. } => {}
        }
    }
}

/// Fan-in: every event of every ledger sharing an id prefix.
pub struct Activity;

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct ActivityState {
    pub events: u64,
}

impl View for Activity {
    const NAME: &'static str = "Activity";
    const REV: u32 = FIXTURE_REV;
    type State = ActivityState;

    fn initial(_: &str) -> ActivityState {
        ActivityState::default()
    }
}

/// The part of an id before its first `:`.
pub fn prefix_of(id: &str) -> &str {
    id.split_once(':').map_or(id, |(prefix, _)| prefix)
}

impl ViewOf<Ledger> for Activity {
    fn keys(e: &Envelope<LedgerEvent>) -> Keys {
        Keys::one(prefix_of(&e.stream.id))
    }

    #[allow(clippy::panic)]
    fn evolve(activity: &mut ActivityState, e: &Envelope<LedgerEvent>) {
        if matches!(e.event, LedgerEvent::Credited { amount: UNCOUNTED, .. }) {
            panic!("Activity cannot apply a credit of {UNCOUNTED}: a deliberate bug");
        }
        activity.events += 1;
    }
}

/// Each credit made with `mirror: true` and each credit `Mirror` made of one, keyed by id prefix.
/// Ordered (the default): a mirror's credit must never be applied before the credit it mirrors.
pub struct Causal;

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct CausalState {
    /// Credits applied, `{id}#{seq}`, in the order they were.
    pub applied: Vec<String>,
    /// Effects applied before their causes: always empty.
    pub early: Vec<String>,
}

impl View for Causal {
    const NAME: &'static str = "Causal";
    type State = CausalState;

    fn initial(_: &str) -> CausalState {
        CausalState::default()
    }
}

impl ViewOf<Ledger> for Causal {
    fn keys(e: &Envelope<LedgerEvent>) -> Keys {
        match &e.event {
            LedgerEvent::Credited { mirror: true, .. }
            | LedgerEvent::Credited { of: Some(_), .. } => Keys::one(prefix_of(&e.stream.id)),
            _ => Keys::none(),
        }
    }

    #[allow(clippy::panic)]
    fn evolve(causal: &mut CausalState, e: &Envelope<LedgerEvent>) {
        let LedgerEvent::Credited { amount, of, .. } = &e.event else { return };
        if *amount == POISON {
            panic!("Causal cannot apply a credit of {POISON}: a deliberate bug");
        }
        let id = format!("{}#{}", e.stream.id, e.seq);
        if let Some(cause) = of
            && !causal.applied.contains(cause)
        {
            causal.early.push(format!("{id} before {cause}"));
        }
        causal.applied.push(id);
    }
}

/// Credits `{id}~mirror` whenever a ledger is credited with `mirror: true`.
pub struct Mirror;

impl Policy for Mirror {
    const NAME: &'static str = "Mirror";
}

pub fn mirror_of(id: &str) -> String {
    format!("{id}~mirror")
}

impl PolicyOf<Ledger> for Mirror {
    fn react(e: &Envelope<LedgerEvent>, effects: &mut Effects) {
        if let LedgerEvent::Credited { amount, mirror: true, .. } = e.event {
            let of = Some(format!("{}#{}", e.stream.id, e.seq));
            effects.send::<Ledger, Credit>(
                mirror_of(&e.stream.id),
                Credit { amount, mirror: false, of },
            );
        }
    }
}

/// Every object that may hold an outbox after commands to ledger `id`: the ledger, its mirror,
/// the Mirror policy keys of both, its Settler policy key and the ledger it settles into. Platforms that cannot list their objects (Durable Objects
/// cannot) ask these for dead letters. Objects whose names are too long to exist
/// ([`gesta_core::MAX_OBJECT_NAME_LEN`]) are left out.
pub fn senders(id: &str) -> Vec<Address> {
    let mirror = mirror_of(id);
    let settler = <settle::Settler as Policy>::NAME;
    [
        Address::aggregate(Ledger::NAME, id),
        Address::policy(Mirror::NAME, id),
        Address::aggregate(Ledger::NAME, &mirror),
        Address::policy(Mirror::NAME, &mirror),
        Address::policy(settler, id),
        Address::aggregate(Ledger::NAME, settle::settled_of(id)),
    ]
    .into_iter()
    .filter(|sender| sender.check_object_name(MODEL).is_ok())
    .collect()
}

/// A transfer between ledgers ([`Transfer`]): debit `from`, credit `to`, then wait for `to` to
/// confirm. A refused debit ends it; so does the deadline, which finishing cancels.
pub struct Move;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct MoveState {
    pub from: String,
    pub to: String,
    pub amount: u64,
    pub phase: String,
    /// Every phase, in order.
    pub log: Vec<String>,
}

impl MoveState {
    fn step(&mut self, phase: impl Into<String>) {
        self.phase = phase.into();
        self.log.push(self.phase.clone());
    }
}

/// The `Move` saga's timer.
pub const DEADLINE: &str = "deadline";

#[saga(state = MoveState)]
impl Move {
    #[keys(Ledger)]
    fn key(e: &Envelope<LedgerEvent>) -> Keys {
        match &e.event {
            LedgerEvent::Transferring { key, .. } | LedgerEvent::Confirmed { key } => {
                Keys::one(key)
            }
            _ => Keys::none(),
        }
    }

    #[start(Ledger)]
    fn transferring(e: &Envelope<LedgerEvent>, steps: &mut Steps) -> Option<MoveState> {
        let LedgerEvent::Transferring { to, amount, within_ms, .. } = &e.event else {
            return None;
        };
        steps.send::<Ledger, Debit>(&e.stream.id, Debit { amount: *amount });
        steps.schedule(DEADLINE, When::After(*within_ms));
        let mut state = MoveState {
            from: e.stream.id.clone(),
            to: to.clone(),
            amount: *amount,
            phase: String::new(),
            log: Vec::new(),
        };
        state.step("debiting");
        Some(state)
    }

    #[on(Ledger)]
    fn confirmed(state: &mut MoveState, e: &Envelope<LedgerEvent>, steps: &mut Steps) {
        if matches!(e.event, LedgerEvent::Confirmed { .. }) && state.phase == "credited" {
            state.step("done");
            steps.finish();
        }
    }

    #[reply(Ledger)]
    fn debited(state: &mut MoveState, _: &Debit, _: &Balance, steps: &mut Steps) {
        let credit = Credit { amount: state.amount, mirror: false, of: None };
        steps.send::<Ledger, Credit>(&state.to, credit);
        state.step("crediting");
    }

    #[rejected(Ledger)]
    fn debit_refused(state: &mut MoveState, _: &Debit, _: &LedgerRejection, steps: &mut Steps) {
        state.step("refused");
        steps.finish();
    }

    #[reply(Ledger)]
    fn credited(state: &mut MoveState, _: &Credit, _: &Balance, _: &mut Steps) {
        state.step("credited");
    }

    #[timeout]
    fn deadline(state: &mut MoveState, _: &str, steps: &mut Steps) {
        state.step(format!("timed out {}", state.phase));
        steps.finish();
    }
}

/// Blanks the memo of each credit that has one (a `Bulk` credit's padding): a rewrite of a
/// ledger's history.
pub struct ClearMemos;

impl Rewrite for ClearMemos {
    const NAME: &'static str = "ClearMemos";
    type Of = Ledger;
    type Input = ();

    fn rewrite(event: &Stored<'_, Ledger>, _: &()) -> Rewritten<LedgerEvent> {
        match event.event() {
            Ok(LedgerEvent::Credited { amount, mirror, memo, of }) if !memo.is_empty() => {
                let (amount, mirror, of) = (*amount, *mirror, of.clone());
                Rewritten::Replace(LedgerEvent::Credited {
                    amount,
                    mirror,
                    memo: String::new(),
                    of,
                })
            }
            _ => Rewritten::Keep,
        }
    }
}

/// The `Move` saga at `key`.
pub fn saga(key: &str) -> Address {
    Address::new(ObjectKind::Saga, "Move", key)
}

pub fn model() -> Result<Model, Vec<gesta_core::DefinitionError>> {
    build(!cfg!(feature = "rolled-back"))
}

/// The build before [`till::Takings`] was added, for a rollback past it ([`crate::Rollback`]).
pub fn rolled_back() -> Result<Model, Vec<gesta_core::DefinitionError>> {
    build(false)
}

fn build(takings: bool) -> Result<Model, Vec<gesta_core::DefinitionError>> {
    let fixture = Model::builder(MODEL)
        .archive(ARCHIVE)
        .aggregate::<Ledger>(|a| {
            a.handles::<Credit>()
                .handles::<Later>()
                .handles::<Debit>()
                .handles::<Panic>()
                .handles::<Bulk>()
                .handles::<Transfer>()
                .handles::<Confirm>()
        })
        .view::<Totals>(|v| v.of::<Ledger>().keyed_by_source())
        .view::<Activity>(|v| v.of::<Ledger>())
        .view::<Causal>(|v| v.of::<Ledger>())
        .policy::<Mirror>(|p| p.of::<Ledger>().sends::<Ledger, Credit>())
        .saga::<Move>(Move::wire)
        .decision::<settle::Settle>(|d| d.reads::<Ledger>())
        .policy::<settle::Settler>(|p| p.of::<Ledger>().decides::<settle::Settle>())
        .saga::<settle::Escrow>(settle::Escrow::wire)
        .handler::<Recorded>(|h| h.of::<Ledger>().rewrites::<Ledger>().batch(RECORDED_BATCH))
        .vault(Vault::root(VAULT_ROOT))
        .rewrite::<ClearMemos>()
        .aggregate::<profile::Profile>(|a| {
            a.handles::<profile::Name>()
                .handles::<profile::Note>()
                .handles::<profile::Erase>()
                .handles::<profile::Leave>()
                .handles::<profile::Close>()
                .deletable()
        })
        .rewrite::<profile::DropNotes>()
        .rewrite::<profile::Jam>()
        .view::<profile::Profiles>(|v| v.of::<profile::Profile>().keyed_by_source())
        .policy::<profile::Shredder>(|p| p.of::<profile::Profile>())
        .policy::<profile::Closer>(|p| {
            p.of::<profile::Profile>().rewrites::<profile::Jam>().deletes::<profile::Profile>()
        })
        .saga::<profile::Closure>(profile::Closure::wire)
        .aggregate::<till::Till>(|a| a.handles::<till::Sell>().deletable())
        .compaction::<till::CashUp>(|c| c)
        .rewrite::<till::Anonymize>()
        .view::<till::Desk>(|v| v.of::<till::Till>().unordered())
        .view::<till::Shop>(|v| {
            v.of::<till::Till>().unordered().split(till::PARTS).relays(till::RELAYS)
        });
    let fixture = if takings {
        fixture
            .view::<till::Takings>(|v| v.of::<till::Till>().keyed_by_source().relays(till::RELAYS))
    } else {
        fixture
    };
    // The postgres build projects ledgers to Postgres as well.
    #[cfg(feature = "postgres")]
    let fixture = fixture.projection::<Balances>(|p| p.of::<Ledger>().rewrites::<Ledger>());
    fixture.build()
}
