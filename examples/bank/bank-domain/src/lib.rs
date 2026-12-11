//! A small bank: accounts you open, deposit into and withdraw from; a per-account summary view;
//! and a policy that pays a welcome bonus when an account opens.

use crucible_core::{
    Aggregate, Command, Cx, DefinitionError, Effects, Envelope, Event, Handles, Model, Policy,
    PolicyOf, View, ViewOf,
};
use serde::{Deserialize, Serialize};

/// Paid by [`WelcomeBonus`] into every newly opened account.
pub const WELCOME_BONUS: u64 = 10;

// ---------------------------------------------------------------------------------------------
// Account aggregate
// ---------------------------------------------------------------------------------------------

pub struct Account;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type")]
pub enum AccountEvent {
    Opened { owner: String },
    Deposited { amount: u64 },
    Withdrew { amount: u64 },
}

impl Event for AccountEvent {
    fn kind(&self) -> &'static str {
        match self {
            AccountEvent::Opened { .. } => "Opened",
            AccountEvent::Deposited { .. } => "Deposited",
            AccountEvent::Withdrew { .. } => "Withdrew",
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct AccountState {
    pub owner: Option<String>,
    pub balance: u64,
}

/// Why an account refused a command.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type")]
pub enum Rejection {
    AlreadyOpen,
    NotOpen,
    InvalidAmount,
    InsufficientFunds { balance: u64, requested: u64 },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Balance {
    pub balance: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Open {
    pub owner: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Deposit {
    pub amount: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Withdraw {
    pub amount: u64,
}

impl Command for Open {
    const NAME: &'static str = "Open";
    type Reply = ();
    type Rejection = Rejection;
}

impl Command for Deposit {
    const NAME: &'static str = "Deposit";
    type Reply = Balance;
    type Rejection = Rejection;
}

impl Command for Withdraw {
    const NAME: &'static str = "Withdraw";
    type Reply = Balance;
    type Rejection = Rejection;
}

impl Aggregate for Account {
    const NAME: &'static str = "Account";
    type State = AccountState;
    type Event = AccountEvent;

    fn initial() -> AccountState {
        AccountState::default()
    }

    fn evolve(state: &mut AccountState, event: &AccountEvent) {
        match event {
            AccountEvent::Opened { owner } => state.owner = Some(owner.clone()),
            AccountEvent::Deposited { amount } => {
                state.balance = state.balance.saturating_add(*amount)
            }
            AccountEvent::Withdrew { amount } => {
                state.balance = state.balance.saturating_sub(*amount)
            }
        }
    }
}

fn require_open(state: &AccountState) -> Result<(), Rejection> {
    if state.owner.is_some() { Ok(()) } else { Err(Rejection::NotOpen) }
}

impl Handles<Open> for Account {
    fn decide(
        state: &AccountState,
        command: &Open,
        _: &Cx<'_>,
    ) -> Result<Vec<AccountEvent>, Rejection> {
        if state.owner.is_some() {
            return Err(Rejection::AlreadyOpen);
        }
        Ok(vec![AccountEvent::Opened { owner: command.owner.clone() }])
    }

    fn reply(_: &AccountState, _: &[AccountEvent]) {}
}

impl Handles<Deposit> for Account {
    fn decide(
        state: &AccountState,
        command: &Deposit,
        _: &Cx<'_>,
    ) -> Result<Vec<AccountEvent>, Rejection> {
        require_open(state)?;
        if command.amount == 0 {
            return Err(Rejection::InvalidAmount);
        }
        Ok(vec![AccountEvent::Deposited { amount: command.amount }])
    }

    fn reply(state: &AccountState, _: &[AccountEvent]) -> Balance {
        Balance { balance: state.balance }
    }
}

impl Handles<Withdraw> for Account {
    fn decide(
        state: &AccountState,
        command: &Withdraw,
        _: &Cx<'_>,
    ) -> Result<Vec<AccountEvent>, Rejection> {
        require_open(state)?;
        if command.amount == 0 {
            return Err(Rejection::InvalidAmount);
        }
        if command.amount > state.balance {
            return Err(Rejection::InsufficientFunds {
                balance: state.balance,
                requested: command.amount,
            });
        }
        Ok(vec![AccountEvent::Withdrew { amount: command.amount }])
    }

    fn reply(state: &AccountState, _: &[AccountEvent]) -> Balance {
        Balance { balance: state.balance }
    }
}

// ---------------------------------------------------------------------------------------------
// AccountSummary view
// ---------------------------------------------------------------------------------------------

pub struct AccountSummary;

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct Summary {
    pub owner: Option<String>,
    pub balance: u64,
    pub transactions: u32,
}

impl View for AccountSummary {
    const NAME: &'static str = "AccountSummary";
    type State = Summary;

    fn initial(_: &str) -> Summary {
        Summary::default()
    }
}

impl ViewOf<Account> for AccountSummary {
    fn evolve(summary: &mut Summary, envelope: &Envelope<AccountEvent>) {
        match &envelope.event {
            AccountEvent::Opened { owner } => summary.owner = Some(owner.clone()),
            AccountEvent::Deposited { amount } => {
                summary.balance = summary.balance.saturating_add(*amount);
                summary.transactions += 1;
            }
            AccountEvent::Withdrew { amount } => {
                summary.balance = summary.balance.saturating_sub(*amount);
                summary.transactions += 1;
            }
        }
    }
}

// ---------------------------------------------------------------------------------------------
// WelcomeBonus policy
// ---------------------------------------------------------------------------------------------

pub struct WelcomeBonus;

impl Policy for WelcomeBonus {
    const NAME: &'static str = "WelcomeBonus";
}

impl PolicyOf<Account> for WelcomeBonus {
    fn react(envelope: &Envelope<AccountEvent>, effects: &mut Effects) {
        if let AccountEvent::Opened { .. } = envelope.event {
            effects
                .send::<Account, Deposit>(&envelope.stream.id, Deposit { amount: WELCOME_BONUS });
        }
    }
}

// ---------------------------------------------------------------------------------------------
// Model
// ---------------------------------------------------------------------------------------------

/// The bank's model definition, with every definition error. Hosts load this.
pub fn definition() -> Result<Model, Vec<DefinitionError>> {
    Model::builder("Bank")
        .aggregate::<Account>(|a| a.handles::<Open>().handles::<Deposit>().handles::<Withdraw>())
        .view::<AccountSummary>(|v| v.of::<Account>())
        .policy::<WelcomeBonus>(|p| p.of::<Account>().sends::<Account, Deposit>())
        .build()
}

/// The bank's model, for stories. Panics only if [`definition`] is invalid, which the tests catch.
pub fn model() -> Model {
    match definition() {
        Ok(model) => model,
        Err(errors) => {
            let errors: Vec<String> = errors.iter().map(ToString::to_string).collect();
            #[allow(clippy::panic)]
            {
                panic!("invalid Bank model:\n{}", errors.join("\n"))
            }
        }
    }
}
