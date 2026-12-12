//! A small bank: accounts you open, deposit into and withdraw from; a per-account summary view;
//! a policy that pays a welcome bonus when an account opens; one that raises an alert on a queue
//! when a large amount is withdrawn; and a projection listing every account in a D1 database.
//! Old history is archived to an R2 bucket.

use crucible_core::{
    Command, DefinitionError, Effects, Envelope, Event, Migration, Model, Policy, PolicyOf,
    Projection, ProjectionOf, Queued, Sql, Statement, View, ViewOf, aggregate,
    bindings::{Binding, D1, Queue, R2, StoreSecret},
};
use serde::{Deserialize, Serialize};

// ANCHOR: revision
/// The state revision of [`Account`] and [`AccountSummary`]. The `rev2` feature bumps both, so a
/// deployment built with it refolds every account and summary from its history: a test of
/// refolding archived history on a real deployment, not a change of the bank's logic.
pub const REVISION: u32 = if cfg!(feature = "rev2") { 2 } else { 1 };
// ANCHOR_END: revision

/// Paid by [`WelcomeBonus`] into every newly opened account.
pub const WELCOME_BONUS: u64 = 10;

// ---------------------------------------------------------------------------------------------
// Account aggregate
// ---------------------------------------------------------------------------------------------

// ANCHOR: account
pub struct Account;
// ANCHOR_END: account

// ANCHOR: account-events
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Event)]
#[serde(tag = "type")]
pub enum AccountEvent {
    Opened { owner: String },
    Deposited { amount: u64 },
    Withdrew { amount: u64 },
}
// ANCHOR_END: account-events

// ANCHOR: account-state
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct AccountState {
    pub owner: Option<String>,
    pub balance: u64,
}
// ANCHOR_END: account-state

// ANCHOR: rejection
/// Why an account refused a command.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type")]
pub enum Rejection {
    AlreadyOpen,
    NotOpen,
    InvalidAmount,
    InsufficientFunds { balance: u64, requested: u64 },
}
// ANCHOR_END: rejection

// ANCHOR: commands
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Balance {
    pub balance: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, Command)]
#[command(rejection = Rejection)]
pub struct Open {
    pub owner: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, Command)]
#[command(reply = Balance, rejection = Rejection)]
pub struct Deposit {
    pub amount: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, Command)]
#[command(reply = Balance, rejection = Rejection)]
pub struct Withdraw {
    pub amount: u64,
}
// ANCHOR_END: commands

fn require_open(state: &AccountState) -> Result<(), Rejection> {
    if state.owner.is_some() { Ok(()) } else { Err(Rejection::NotOpen) }
}

// ANCHOR: evolve
#[aggregate(state = AccountState, event = AccountEvent, state_rev = REVISION)]
impl Account {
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
    // ANCHOR_END: evolve

    #[handles]
    fn open(state: &AccountState, command: &Open) -> Result<Vec<AccountEvent>, Rejection> {
        if state.owner.is_some() {
            return Err(Rejection::AlreadyOpen);
        }
        Ok(vec![AccountEvent::Opened { owner: command.owner.clone() }])
    }

    #[handles(reply = balance)]
    fn deposit(state: &AccountState, command: &Deposit) -> Result<Vec<AccountEvent>, Rejection> {
        require_open(state)?;
        if command.amount == 0 {
            return Err(Rejection::InvalidAmount);
        }
        Ok(vec![AccountEvent::Deposited { amount: command.amount }])
    }

    // ANCHOR: withdraw
    #[handles(reply = balance)]
    fn withdraw(state: &AccountState, command: &Withdraw) -> Result<Vec<AccountEvent>, Rejection> {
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
    // ANCHOR_END: withdraw

    // ANCHOR: balance-reply
    /// The reply to deposits and withdrawals: the balance after them.
    fn balance(state: &AccountState, _: &[AccountEvent]) -> Balance {
        Balance { balance: state.balance }
    }
    // ANCHOR_END: balance-reply
}

// ---------------------------------------------------------------------------------------------
// AccountSummary view
// ---------------------------------------------------------------------------------------------

// ANCHOR: account-summary
pub struct AccountSummary;

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct Summary {
    pub owner: Option<String>,
    pub balance: u64,
    pub transactions: u32,
}

impl View for AccountSummary {
    const NAME: &'static str = "AccountSummary";
    const REV: u32 = REVISION;
    type State = Summary;

    fn initial(_: &str) -> Summary {
        Summary::default()
    }
}
// ANCHOR_END: account-summary

// ANCHOR: account-summary-evolve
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
// ANCHOR_END: account-summary-evolve

// ---------------------------------------------------------------------------------------------
// WelcomeBonus policy
// ---------------------------------------------------------------------------------------------

// ANCHOR: welcome-bonus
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
// ANCHOR_END: welcome-bonus

// ---------------------------------------------------------------------------------------------
// LargeWithdrawals policy
// ---------------------------------------------------------------------------------------------

// ANCHOR: alerts
/// Withdrawals of at least this much raise an [`Alert`].
pub const LARGE_WITHDRAWAL: u64 = 1_000;

/// The queue alerts go to. The Worker binds it (`bank-infra`) and consumes it (`bank-worker`).
pub const ALERTS: Binding<Queue<Alert>> = Binding::new("ALERTS");

/// A large withdrawal, for someone to look at.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Alert {
    pub account: String,
    pub amount: u64,
}
// ANCHOR_END: alerts

// ANCHOR: large-withdrawals
pub struct LargeWithdrawals;

impl Policy for LargeWithdrawals {
    const NAME: &'static str = "LargeWithdrawals";
}

impl PolicyOf<Account> for LargeWithdrawals {
    fn react(envelope: &Envelope<AccountEvent>, effects: &mut Effects) {
        if let AccountEvent::Withdrew { amount } = envelope.event
            && amount >= LARGE_WITHDRAWAL
        {
            effects.enqueue(ALERTS, &Alert { account: envelope.stream.id.clone(), amount });
        }
    }
}
// ANCHOR_END: large-withdrawals

// ANCHOR: record-alert
/// How the Worker's queue consumer records an alert: once, however often the queue delivers it.
pub fn record_alert(alert: &Queued<Alert>) -> Statement {
    Statement::new(
        "INSERT INTO alerts (id, account, amount, correlation_id) VALUES (?1, ?2, ?3, ?4)
         ON CONFLICT (id) DO NOTHING",
        [
            alert.id.as_str().into(),
            alert.body.account.as_str().into(),
            alert.body.amount.into(),
            alert.correlation_id.as_str().into(),
        ],
    )
}
// ANCHOR_END: record-alert

// ---------------------------------------------------------------------------------------------
// Accounts projection
// ---------------------------------------------------------------------------------------------

// ANCHOR: ledger
/// The bank's D1 database: the [`Accounts`] projection and the alerts the Worker records.
pub const LEDGER: Binding<D1> = Binding::new("LEDGER");

/// The ledger's schema, applied by the deployment (and by `wrangler d1 migrations apply`).
pub const MIGRATIONS: &[Migration] =
    crucible_core::migrations!("../migrations", "0001_accounts.sql", "0002_alerts.sql");
// ANCHOR_END: ledger

// ANCHOR: accounts-projection
/// Every account in one table, for listing and searching (a view answers one key at a time).
pub struct Accounts;

impl Projection for Accounts {
    const NAME: &'static str = "Accounts";
    const DATABASE: Binding<D1> = LEDGER;
}

impl ProjectionOf<Account> for Accounts {
    fn project(e: &Envelope<AccountEvent>, sql: &mut Sql) {
        let id = e.stream.id.as_str();
        match &e.event {
            AccountEvent::Opened { owner } => sql.exec(
                "INSERT INTO accounts (id, owner, opened_at) VALUES (?1, ?2, ?3)",
                [id.into(), owner.into(), e.at.into()],
            ),
            // Not idempotent, and need not be: each event is applied exactly once.
            AccountEvent::Deposited { amount } => sql.exec(
                "UPDATE accounts SET balance = balance + ?2, transactions = transactions + 1
                 WHERE id = ?1",
                [id.into(), (*amount).into()],
            ),
            AccountEvent::Withdrew { amount } => sql.exec(
                "UPDATE accounts SET balance = balance - ?2, transactions = transactions + 1
                 WHERE id = ?1",
                [id.into(), (*amount).into()],
            ),
        }
    }
}
// ANCHOR_END: accounts-projection

// ---------------------------------------------------------------------------------------------
// Model
// ---------------------------------------------------------------------------------------------

// ANCHOR: archive-binding
/// Where accounts' old events and views' old inboxes go once there are enough of them: the
/// bank's whole history stays readable while each object keeps only a recent tail.
pub const ARCHIVE: Binding<R2> = Binding::new("ARCHIVE");
// ANCHOR_END: archive-binding

// ANCHOR: access-key-binding
/// The key every request to a deployed bank carries. `bank-infra` binds it as a Worker secret,
/// or from the account's Secrets Store; `bank-worker` reads it either way.
pub const ACCESS_KEY: Binding<StoreSecret> = Binding::new("BANK_ACCESS_KEY");
// ANCHOR_END: access-key-binding

// ANCHOR: model
/// The bank's model definition, with every definition error. Hosts load this.
pub fn definition() -> Result<Model, Vec<DefinitionError>> {
    Model::builder("Bank")
        .archive(ARCHIVE)
        .aggregate::<Account>(Account::handles_all)
        .view::<AccountSummary>(|v| v.of::<Account>())
        .policy::<WelcomeBonus>(|p| p.of::<Account>().sends::<Account, Deposit>())
        .policy::<LargeWithdrawals>(|p| p.of::<Account>().enqueues(ALERTS))
        .projection::<Accounts>(|p| p.of::<Account>())
        .build()
}
// ANCHOR_END: model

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
