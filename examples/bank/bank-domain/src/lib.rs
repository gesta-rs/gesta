//! A small bank: accounts you open, deposit into, withdraw from and transfer between; a
//! per-account summary view; a policy that pays a welcome bonus when an account opens; one that
//! credits the other account of a transfer; one that raises an alert on a queue when a large
//! amount is withdrawn; and a projection listing every account in a D1 database. Old history is
//! archived to an R2 bucket.
//!
//! [`late_consumers`] are consumers that arrive after accounts have history, which backfill
//! fills: [`OwnerActivity`], [`AccountTotals`] and the [`Movements`] projection.
//! [`definition_with_late_consumers`] is the bank with them; `bank-worker` deploys it when built
//! with its `late-consumers` feature.

use crucible_core::{
    Command, DefinitionError, Effects, Envelope, Event, Keys, Migration, Model, ModelBuilder,
    Policy, PolicyOf, Projection, ProjectionOf, Queued, Sql, SqlArg, Statement, View, ViewOf,
    aggregate,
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
    TransferredOut { to: String, amount: u64 },
    TransferredIn { from: String, amount: u64 },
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

#[derive(Debug, Clone, Serialize, Deserialize, Command)]
#[command(reply = Balance, rejection = Rejection)]
pub struct Transfer {
    pub to: String,
    pub amount: u64,
}

/// Sent by [`Transfers`]: the other side of a [`Transfer`].
#[derive(Debug, Clone, Serialize, Deserialize, Command)]
#[command(reply = Balance, rejection = Rejection)]
pub struct ReceiveTransfer {
    pub from: String,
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
            AccountEvent::Withdrew { amount } | AccountEvent::TransferredOut { amount, .. } => {
                state.balance = state.balance.saturating_sub(*amount)
            }
            AccountEvent::TransferredIn { amount, .. } => {
                state.balance = state.balance.saturating_add(*amount)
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

    // ANCHOR: transfer
    #[handles(reply = balance)]
    fn transfer(state: &AccountState, command: &Transfer) -> Result<Vec<AccountEvent>, Rejection> {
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
        Ok(vec![AccountEvent::TransferredOut { to: command.to.clone(), amount: command.amount }])
    }

    /// Always accepted: the money left the other account, so it lands here, open or not.
    #[handles(reply = balance)]
    fn receive_transfer(
        _: &AccountState,
        command: &ReceiveTransfer,
    ) -> Result<Vec<AccountEvent>, Rejection> {
        Ok(vec![AccountEvent::TransferredIn { from: command.from.clone(), amount: command.amount }])
    }
    // ANCHOR_END: transfer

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
            AccountEvent::Deposited { amount } | AccountEvent::TransferredIn { amount, .. } => {
                summary.balance = summary.balance.saturating_add(*amount);
                summary.transactions += 1;
            }
            AccountEvent::Withdrew { amount } | AccountEvent::TransferredOut { amount, .. } => {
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
// Transfers policy
// ---------------------------------------------------------------------------------------------

// ANCHOR: transfers
/// The other side of a transfer: money that left one account is received by the other.
pub struct Transfers;

impl Policy for Transfers {
    const NAME: &'static str = "Transfers";
}

impl PolicyOf<Account> for Transfers {
    fn react(envelope: &Envelope<AccountEvent>, effects: &mut Effects) {
        if let AccountEvent::TransferredOut { to, amount } = &envelope.event {
            let from = envelope.stream.id.clone();
            effects.send::<Account, ReceiveTransfer>(to, ReceiveTransfer { from, amount: *amount });
        }
    }
}
// ANCHOR_END: transfers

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
pub const MIGRATIONS: &[Migration] = crucible_core::migrations!(
    "../migrations",
    "0001_accounts.sql",
    "0002_alerts.sql",
    "0003_movements.sql"
);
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
            AccountEvent::Deposited { amount } | AccountEvent::TransferredIn { amount, .. } => sql
                .exec(
                    "UPDATE accounts SET balance = balance + ?2, transactions = transactions + 1
                     WHERE id = ?1",
                    [id.into(), (*amount).into()],
                ),
            AccountEvent::Withdrew { amount } | AccountEvent::TransferredOut { amount, .. } => sql
                .exec(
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
        .view::<AccountSummary>(|v| v.of::<Account>().keyed_by_source())
        .policy::<WelcomeBonus>(|p| p.of::<Account>().sends::<Account, Deposit>())
        .policy::<Transfers>(|p| p.of::<Account>().sends::<Account, ReceiveTransfer>())
        .policy::<LargeWithdrawals>(|p| p.of::<Account>().enqueues(ALERTS))
        .projection::<Accounts>(|p| p.of::<Account>())
        .build()
}
// ANCHOR_END: model

// ---------------------------------------------------------------------------------------------
// Late consumers
// ---------------------------------------------------------------------------------------------

// ANCHOR: late-consumers
/// The consumers that arrive after accounts have history. Added to a running bank, they are
/// filled by backfill: [`AccountTotals`] and [`Movements`] account by account, [`OwnerActivity`]
/// by merging each owner's accounts in causal order.
pub fn late_consumers(bank: ModelBuilder) -> ModelBuilder {
    bank.view::<OwnerActivity>(|v| v.of::<Account>())
        .view::<AccountTotals>(|v| v.of::<Account>().keyed_by_source())
        .projection::<Movements>(|p| p.of::<Account>())
}
// ANCHOR_END: late-consumers

/// The bank ([`definition`]) with its [`late_consumers`]: what `bank-worker` deploys when built
/// with its `late-consumers` feature, and what stories add to a bank with history.
pub fn definition_with_late_consumers() -> Result<Model, Vec<DefinitionError>> {
    late_consumers(builder()).build()
}

/// [`definition`]'s builder, to extend: the stories check that the two build the same model.
pub fn builder() -> ModelBuilder {
    Model::builder("Bank")
        .archive(ARCHIVE)
        .aggregate::<Account>(Account::handles_all)
        .view::<AccountSummary>(|v| v.of::<Account>().keyed_by_source())
        .policy::<WelcomeBonus>(|p| p.of::<Account>().sends::<Account, Deposit>())
        .policy::<Transfers>(|p| p.of::<Account>().sends::<Account, ReceiveTransfer>())
        .policy::<LargeWithdrawals>(|p| p.of::<Account>().enqueues(ALERTS))
        .projection::<Accounts>(|p| p.of::<Account>())
}

/// The owner an account belongs to, by the bank's naming: accounts are named `{owner}.{n}`, and
/// an id without a `.` is its owner's only account. (Only `Opened` carries the owner, and a
/// view's keys see one event at a time.)
pub fn owner_of(account: &str) -> &str {
    account.split_once('.').map_or(account, |(owner, _)| owner)
}

// ANCHOR: owner-activity
/// Every event of one owner's accounts, in the order they happened: a transfer between two of
/// them lists the money leaving before it arrives. Keyed by owner, so 2–5 accounts feed a key.
pub struct OwnerActivity;

/// One line of an owner's activity: an event of one of the owner's accounts, and its stamp.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Line {
    pub account: String,
    pub seq: u64,
    pub stamp: u64,
    pub event: AccountEvent,
}

impl View for OwnerActivity {
    const NAME: &'static str = "OwnerActivity";
    type State = Vec<Line>;

    fn initial(_: &str) -> Vec<Line> {
        Vec::new()
    }
}

impl ViewOf<Account> for OwnerActivity {
    fn keys(envelope: &Envelope<AccountEvent>) -> Keys {
        Keys::one(owner_of(&envelope.stream.id))
    }

    fn evolve(lines: &mut Vec<Line>, envelope: &Envelope<AccountEvent>) {
        lines.push(Line {
            account: envelope.stream.id.clone(),
            seq: envelope.seq,
            stamp: envelope.hlc,
            event: envelope.event.clone(),
        });
    }
}
// ANCHOR_END: owner-activity

/// Money in and out of one account, by kind. Keyed by source: each account fills its own key.
pub struct AccountTotals;

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Totals {
    pub deposited: u64,
    pub withdrawn: u64,
    pub transferred_in: u64,
    pub transferred_out: u64,
}

impl View for AccountTotals {
    const NAME: &'static str = "AccountTotals";
    type State = Totals;

    fn initial(_: &str) -> Totals {
        Totals::default()
    }
}

impl ViewOf<Account> for AccountTotals {
    fn evolve(totals: &mut Totals, envelope: &Envelope<AccountEvent>) {
        match &envelope.event {
            AccountEvent::Opened { .. } => {}
            AccountEvent::Deposited { amount } => totals.deposited += amount,
            AccountEvent::Withdrew { amount } => totals.withdrawn += amount,
            AccountEvent::TransferredIn { amount, .. } => totals.transferred_in += amount,
            AccountEvent::TransferredOut { amount, .. } => totals.transferred_out += amount,
        }
    }
}

/// Every movement of money, one row each, in the ledger's `movements` table.
pub struct Movements;

impl Projection for Movements {
    const NAME: &'static str = "Movements";
    const DATABASE: Binding<D1> = LEDGER;
}

impl ProjectionOf<Account> for Movements {
    fn project(e: &Envelope<AccountEvent>, sql: &mut Sql) {
        let (amount, counterparty) = match &e.event {
            AccountEvent::Opened { .. } => return,
            AccountEvent::Deposited { amount } | AccountEvent::Withdrew { amount } => {
                (*amount, None)
            }
            AccountEvent::TransferredOut { to: other, amount }
            | AccountEvent::TransferredIn { from: other, amount } => {
                (*amount, Some(other.as_str()))
            }
        };
        sql.exec(
            "INSERT INTO movements (account, seq, kind, amount, counterparty, at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
            [
                e.stream.id.as_str().into(),
                e.seq.into(),
                e.event.kind().into(),
                amount.into(),
                counterparty.map_or(SqlArg::Null, SqlArg::from),
                e.at.into(),
            ],
        );
    }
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
