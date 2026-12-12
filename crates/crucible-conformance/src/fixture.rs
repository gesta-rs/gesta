//! The model every platform runs for conformance: ledgers, two views and a mirroring policy.
//!
//! Ids look like `{prefix}:{name}`. The `Activity` view is keyed by the prefix, so each scenario
//! (and each run against a persistent deployment) gets its own fan-in key.
//!
//! The two views take backfill's two paths: `Totals` is keyed by source (each ledger feeds its own
//! key, in stream order), `Activity` merges many ledgers at one key (a new ledger holds what it
//! routes there until `Activity`'s backfill run has passed its barrier).
//!
//! Old history is archived to [`ARCHIVE`]. `Bulk` commits many (padded) credits at once, for
//! runs that fill an object. The `rev2` feature bumps `Ledger::STATE_REV` and `Activity::REV`,
//! so a Worker rebuilt with it refolds both from their history.

use crucible_core::{
    Address, Aggregate, Command, Cx, Effects, Envelope, Event, Handles, Keys, Model, Policy,
    PolicyOf, View, ViewOf,
    bindings::{Binding, R2},
};
use serde::{Deserialize, Serialize};

pub const MODEL: &str = "Conformance";

/// Where old history goes.
pub const ARCHIVE: Binding<R2> = Binding::new("ARCHIVE");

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
    },
    Debited {
        amount: u64,
    },
}

impl Event for LedgerEvent {
    fn kind(&self) -> &'static str {
        match self {
            LedgerEvent::Credited { .. } => "Credited",
            LedgerEvent::Debited { .. } => "Debited",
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
    Insufficient { balance: u64, requested: u64 },
}

/// Credit a ledger. With `mirror`, the `Mirror` policy credits `{id}~mirror` the same amount.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Credit {
    pub amount: u64,
    #[serde(default)]
    pub mirror: bool,
}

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
        }])
    }

    fn reply(state: &Balance, _: &[LedgerEvent]) -> Balance {
        state.clone()
    }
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
        let credit = LedgerEvent::Credited { amount: 1, mirror: false, memo };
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

    fn evolve(activity: &mut ActivityState, _: &Envelope<LedgerEvent>) {
        activity.events += 1;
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
            effects
                .send::<Ledger, Credit>(mirror_of(&e.stream.id), Credit { amount, mirror: false });
        }
    }
}

/// Every object that may hold an outbox after commands to ledger `id`: the ledger, its mirror,
/// and the Mirror policy keys of both. Platforms that cannot list their objects (Durable Objects
/// cannot) ask these for dead letters. Objects whose names are too long to exist
/// ([`crucible_core::MAX_OBJECT_NAME_LEN`]) are left out.
pub fn senders(id: &str) -> Vec<Address> {
    let mirror = mirror_of(id);
    [
        Address::aggregate(Ledger::NAME, id),
        Address::policy(Mirror::NAME, id),
        Address::aggregate(Ledger::NAME, &mirror),
        Address::policy(Mirror::NAME, &mirror),
    ]
    .into_iter()
    .filter(|sender| sender.check_object_name(MODEL).is_ok())
    .collect()
}

pub fn model() -> Result<Model, Vec<crucible_core::DefinitionError>> {
    Model::builder(MODEL)
        .archive(ARCHIVE)
        .aggregate::<Ledger>(|a| {
            a.handles::<Credit>().handles::<Debit>().handles::<Panic>().handles::<Bulk>()
        })
        .view::<Totals>(|v| v.of::<Ledger>().keyed_by_source())
        .view::<Activity>(|v| v.of::<Ledger>())
        .policy::<Mirror>(|p| p.of::<Ledger>().sends::<Ledger, Credit>())
        .build()
}
