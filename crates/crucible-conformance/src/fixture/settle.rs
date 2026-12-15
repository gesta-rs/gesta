//! A decision over two ledgers ([`Settle`]), and the model's two senders of it: the [`Settler`]
//! policy and the [`Escrow`] saga.
//!
//! `Settle` debits one ledger and credits another, at both or at neither. Both parts reach the
//! `Activity` key of their prefix, which applies them together.

use crucible_core::{
    Address, Command, Decision, DecisionCx, Effects, Envelope, Involves, Keys, ObjectKind, Policy,
    PolicyOf, Reads, Records, Steps, saga,
};
use serde::{Deserialize, Serialize};

use super::{Balance, Ledger, LedgerEvent, LedgerRejection};

/// Move `amount` from ledger `from` to ledger `to`, at both or at neither.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SettleUp {
    pub from: String,
    pub to: String,
    pub amount: u64,
}

/// Both ledgers' balances after a [`SettleUp`].
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Settled {
    pub from: u64,
    pub to: u64,
}

impl Command for SettleUp {
    const NAME: &'static str = "SettleUp";
    type Reply = Settled;
    type Rejection = LedgerRejection;
}

/// Debit `from` and credit `to` together.
pub struct Settle;

fn balance(reads: &Reads, id: &str) -> u64 {
    reads.state::<Ledger>(id).map_or(0, |state: &Balance| state.balance)
}

impl Decision for Settle {
    const NAME: &'static str = "Settle";
    type Command = SettleUp;

    fn involves(c: &SettleUp, parts: &mut Involves) {
        parts.of::<Ledger>(&c.from).of::<Ledger>(&c.to);
    }

    fn decide(reads: &Reads, c: &SettleUp, _: &DecisionCx<'_>) -> Result<Records, LedgerRejection> {
        if c.amount == 0 {
            return Err(LedgerRejection::InvalidAmount);
        }
        let balance = balance(reads, &c.from);
        if c.amount > balance {
            return Err(LedgerRejection::Insufficient { balance, requested: c.amount });
        }
        let mut records = Records::new();
        records.record::<Ledger>(&c.from, LedgerEvent::Debited { amount: c.amount });
        let credited = LedgerEvent::Credited {
            amount: c.amount,
            mirror: false,
            memo: String::new(),
            of: None,
        };
        records.record::<Ledger>(&c.to, credited);
        Ok(records)
    }

    fn reply(after: &Reads, c: &SettleUp) -> Settled {
        Settled { from: balance(after, &c.from), to: balance(after, &c.to) }
    }
}

/// Settles whatever a ledger whose id ends with `~settle` is credited into [`settled_of`] it, by
/// a [`Settle`] decision.
pub struct Settler;

impl Policy for Settler {
    const NAME: &'static str = "Settler";
}

/// Where [`Settler`] settles ledger `id`'s credits.
pub fn settled_of(id: &str) -> String {
    format!("{id}~settled")
}

/// Whether [`Settler`] settles ledger `id`'s credits.
pub fn settles(id: &str) -> bool {
    id.ends_with("~settle")
}

// ANCHOR: settler
impl PolicyOf<Ledger> for Settler {
    fn keys(e: &Envelope<LedgerEvent>) -> Keys {
        if settles(&e.stream.id) { Keys::one(&e.stream.id) } else { Keys::none() }
    }

    fn react(e: &Envelope<LedgerEvent>, effects: &mut Effects) {
        if let LedgerEvent::Credited { amount, .. } = e.event
            && settles(&e.stream.id)
        {
            let to = settled_of(&e.stream.id);
            effects.decide::<Settle>(SettleUp { from: e.stream.id.clone(), to, amount });
        }
    }
}
// ANCHOR_END: settler

/// What an [`Escrow`] settles.
pub const ESCROW: u64 = 25;

/// The prefix of a confirmation key that starts an [`Escrow`]: `escrow:{to}`.
pub const ESCROW_PREFIX: &str = "escrow:";

/// When a ledger confirms key `escrow:{to}`, settles [`ESCROW`] from it into ledger `to` by a
/// [`Settle`] decision, and keeps what became of it.
pub struct Escrow;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct EscrowState {
    pub outcome: String,
}

// ANCHOR: escrow
#[saga(state = EscrowState)]
impl Escrow {
    #[keys(Ledger)]
    fn key(e: &Envelope<LedgerEvent>) -> Keys {
        match &e.event {
            LedgerEvent::Confirmed { key } if key.starts_with(ESCROW_PREFIX) => Keys::one(key),
            _ => Keys::none(),
        }
    }

    #[start(Ledger)]
    fn confirmed(e: &Envelope<LedgerEvent>, steps: &mut Steps) -> Option<EscrowState> {
        let LedgerEvent::Confirmed { key } = &e.event else { return None };
        let to = key.strip_prefix(ESCROW_PREFIX)?.to_string();
        steps.decide::<Settle>(SettleUp { from: e.stream.id.clone(), to, amount: ESCROW });
        Some(EscrowState { outcome: "settling".into() })
    }

    #[reply(decision = Settle)]
    fn settled(state: &mut EscrowState, _: &SettleUp, reply: &Settled, steps: &mut Steps) {
        state.outcome = format!("settled: {} {}", reply.from, reply.to);
        steps.finish();
    }

    #[rejected(decision = Settle)]
    fn refused(state: &mut EscrowState, _: &SettleUp, why: &LedgerRejection, steps: &mut Steps) {
        state.outcome = format!("refused: {why:?}");
        steps.finish();
    }
}
// ANCHOR_END: escrow

/// The [`Escrow`] saga at `key`.
pub fn escrow(key: &str) -> Address {
    Address::new(ObjectKind::Saga, "Escrow", key)
}
