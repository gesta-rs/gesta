//! A small bank: accounts you open, deposit into, withdraw from and transfer between; a
//! per-account summary view; a policy that pays a welcome bonus when an account opens; one that
//! credits the other account of a transfer; one that raises an alert on a queue when a large
//! amount is withdrawn; and a projection listing every account in a D1 database. Old history is
//! archived to an R2 bucket.
//!
//! A [`Move`] moves money between two accounts in one decision: both record their part, or
//! neither does. [`OwnerBalance`] sums an owner's accounts, and never shows a move half done.
//!
//! Payments go through the [`Payment`] saga: it debits the payer, credits the payee, retries a
//! payee that is not open yet, and refunds the payer at the deadline. The [`Payments`] view lists
//! each payment's events from both accounts in causal order.
//!
//! Personal data is sealed ([`Sealed`]): an account's holder under its owner (`owner:{owner}`),
//! a payment's memo under the payer's account. Forgetting an owner shreds the holder of every
//! account they own; [`Erase`] shreds an account's memos in the commit that records it.
//!
//! [`late_consumers`] are consumers that arrive after accounts have history, which backfill
//! fills: [`OwnerActivity`], [`AccountTotals`] and the [`Movements`] projection.
//! [`definition_with_late_consumers`] is the bank with them; `bank-worker` deploys it when built
//! with its `late-consumers` feature.
//!
//! A deposit carries a note. The base build stores it plain, by mistake ([`NoteText`]); the
//! `sealed-notes` build seals new notes under the account's own subject, and its `SealNotes`
//! rewrite seals the notes stored before. Accounts are deletable: a delete drops an account's
//! history, and its rows in the ledger.
//!
//! [`BringForward`] compacts an account: one [`AccountEvent::BroughtForward`] stands for its
//! history, whose events go to a keeper (the Worker's writes them to the archive's bucket, under
//! [`compacted`]) and leave the account. The ledger's recall handlers ([`RecallOf`]) reach the
//! rows those events made when the account is rewritten or deleted afterwards.
//!
//! The `totals` feature adds [`BankTotals`]: one key every account's events reach, split into
//! partitions and watched through relays.
//!
//! [`Feed`] posts every account event to a store outside Gesta, at least once and in order per
//! account; the Worker gives it a writer with [`feed`]. The `postgres` feature also projects
//! accounts to Postgres ([`PgAccounts`]), exactly once.

use gesta_core::{
    Command, Compaction, CompactionBuilder, Cx, Decision, DecisionCx, DefinitionError, Effects,
    Envelope, Event, Handler, Involves, Keys, Millis, Model, ModelBuilder, Policy, PolicyOf,
    Projection, ProjectionOf, Queued, Reads, RecallOf, Recalled, Records, RewriteOf, RollUp,
    Sealed, Sql, SqlArg, Statement, Steps, StreamId, Subject, Vault, View, ViewOf, When, aggregate,
    bindings::{Binding, BlobStore, Queue, Secret, Sqlite},
    saga,
};
use gesta_host::{
    fetch::{Fetch, HttpHandler},
    handlers::Handlers,
};
use gesta_sqlite_migrations::Migration;
use serde::{Deserialize, Serialize};

pub mod http;

// ANCHOR: revision
/// The state revision of [`Account`] and [`AccountSummary`]. The `rev2` feature bumps both, so a
/// deployment built with it refolds every account and summary from its history: a test of
/// refolding archived history on a real deployment, not a change of the bank's logic.
pub const REVISION: u32 = if cfg!(feature = "rev2") { 2 } else { 1 };
// ANCHOR_END: revision

/// Paid by [`WelcomeBonus`] into every newly opened account.
pub const WELCOME_BONUS: u64 = 10;

// ANCHOR: note-text
/// A deposit's note as this build stores it. The base build stores it plain: a mistake, since a
/// note can name a person. The `sealed-notes` build seals it under the account's own subject, at
/// revision 2 of `Deposited`, and [`SealNotes`] seals the notes stored before.
#[cfg(not(feature = "sealed-notes"))]
pub type NoteText = String;
/// A deposit's note as this build stores it: sealed under the account's own subject. The base
/// build stored it plain, and [`SealNotes`] seals what it stored.
#[cfg(feature = "sealed-notes")]
pub type NoteText = Sealed<String>;
// ANCHOR_END: note-text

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
    Opened {
        owner: String,
        /// The holder's name, sealed under `owner:{owner}`.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        holder: Option<Sealed<String>>,
    },
    #[cfg_attr(feature = "sealed-notes", event(rev = 2, upcast = [plain_note_v1]))]
    Deposited {
        amount: u64,
        /// The depositor's note ([`NoteText`]).
        #[serde(default, skip_serializing_if = "Option::is_none")]
        note: Option<NoteText>,
    },
    Withdrew {
        amount: u64,
    },
    TransferredOut {
        to: String,
        amount: u64,
        /// Recorded by a [`Move`], which recorded the `TransferredIn` too, so [`Transfers`] has
        /// nothing to send.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        moved: bool,
    },
    TransferredIn {
        from: String,
        amount: u64,
    },
    // The steps of a payment, which the `Payment` saga carries out.
    PaymentRequested {
        payment: String,
        to: String,
        amount: u64,
        /// Sealed under the payer's account.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        memo: Option<Sealed<String>>,
    },
    Debited {
        payment: String,
        amount: u64,
    },
    Credited {
        payment: String,
        from: String,
        amount: u64,
        /// The payer's memo, still sealed under the payer's account.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        memo: Option<Sealed<String>>,
    },
    Refunded {
        payment: String,
        amount: u64,
    },
    /// The account's own subject was forgotten in this commit: its memos no longer open.
    Erased,
    /// The account as it was when its history was compacted ([`BringForward`]). It stands for
    /// every event before it.
    BroughtForward {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        owner: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        holder: Option<Sealed<String>>,
        balance: u64,
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        erased: bool,
    },
}
// ANCHOR_END: account-events

// ANCHOR: account-state
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct AccountState {
    pub owner: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub holder: Option<Sealed<String>>,
    pub balance: u64,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub erased: bool,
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
    InsufficientFunds {
        balance: u64,
        requested: u64,
    },
    /// An [`Open`]'s holder must be sealed under `owner:{owner}`.
    HolderNotTheOwners,
    /// The account was erased ([`Erase`]).
    Erased,
    /// A [`MoveMoney`] from an account to itself.
    SameAccount,
}
// ANCHOR_END: rejection

// ANCHOR: commands
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Balance {
    pub balance: u64,
}

// ANCHOR: open-command
#[derive(Debug, Clone, Serialize, Deserialize, Command)]
#[command(rejection = Rejection)]
pub struct Open {
    pub owner: String,
    /// The holder's name, which the client seals under `owner:{owner}`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub holder: Option<Sealed<String>>,
}
// ANCHOR_END: open-command

#[derive(Debug, Clone, Serialize, Deserialize, Command)]
#[command(reply = Balance, rejection = Rejection)]
pub struct Deposit {
    pub amount: u64,
    /// A note for the deposit ([`NoteText`]): in the `sealed-notes` build, the client sends it
    /// as `Sealed::own`, and the account seals it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<NoteText>,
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

/// Forget the account's own subject, so its memos never open again, and refuse what needs the
/// account open from then on.
#[derive(Debug, Clone, Serialize, Deserialize, Command)]
#[command(rejection = Rejection)]
pub struct Erase {}
// ANCHOR_END: commands

// ANCHOR: payment-commands
/// Pay `amount` to account `to`, through a [`Payment`]. The reply names the payment.
#[derive(Debug, Clone, Serialize, Deserialize, Command)]
#[command(reply = Paying, rejection = Rejection)]
pub struct Pay {
    pub to: String,
    pub amount: u64,
    /// Sealed under the payer's account: `Sealed::own(text)`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub memo: Option<Sealed<String>>,
}

/// The reply to [`Pay`]: the payment's id, which keys its saga and its [`Payments`] timeline.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Paying {
    pub payment: String,
}

/// Sent by [`Payment`]: take the payment's money from the payer.
#[derive(Debug, Clone, Serialize, Deserialize, Command)]
#[command(reply = Balance, rejection = Rejection)]
pub struct Debit {
    pub payment: String,
    pub amount: u64,
}

/// Sent by [`Payment`]: give the money to the payee, if its account is open.
#[derive(Debug, Clone, Serialize, Deserialize, Command)]
#[command(reply = Balance, rejection = Rejection)]
pub struct Credit {
    pub payment: String,
    pub from: String,
    pub amount: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub memo: Option<Sealed<String>>,
}

/// Sent by [`Payment`]: give the money back to the payer.
#[derive(Debug, Clone, Serialize, Deserialize, Command)]
#[command(reply = Balance, rejection = Rejection)]
pub struct Refund {
    pub payment: String,
    pub amount: u64,
}
// ANCHOR_END: payment-commands

fn require_open(state: &AccountState) -> Result<(), Rejection> {
    if state.erased {
        return Err(Rejection::Erased);
    }
    if state.owner.is_some() { Ok(()) } else { Err(Rejection::NotOpen) }
}

// ANCHOR: evolve
#[aggregate(state = AccountState, event = AccountEvent, state_rev = REVISION)]
impl Account {
    fn evolve(state: &mut AccountState, event: &AccountEvent) {
        match event {
            AccountEvent::Opened { owner, holder } => {
                state.owner = Some(owner.clone());
                state.holder = holder.clone();
            }
            AccountEvent::Deposited { amount, .. } => {
                state.balance = state.balance.saturating_add(*amount)
            }
            AccountEvent::Withdrew { amount }
            | AccountEvent::TransferredOut { amount, .. }
            | AccountEvent::Debited { amount, .. } => {
                state.balance = state.balance.saturating_sub(*amount)
            }
            AccountEvent::TransferredIn { amount, .. }
            | AccountEvent::Credited { amount, .. }
            | AccountEvent::Refunded { amount, .. } => {
                state.balance = state.balance.saturating_add(*amount)
            }
            AccountEvent::PaymentRequested { .. } => {}
            AccountEvent::Erased => state.erased = true,
            AccountEvent::BroughtForward { owner, holder, balance, erased } => {
                *state = AccountState {
                    owner: owner.clone(),
                    holder: holder.clone(),
                    balance: *balance,
                    erased: *erased,
                }
            }
        }
    }
    // ANCHOR_END: evolve

    // ANCHOR: open
    #[handles]
    fn open(state: &AccountState, command: &Open) -> Result<Vec<AccountEvent>, Rejection> {
        if state.owner.is_some() {
            return Err(Rejection::AlreadyOpen);
        }
        // Decide sees a box, never the name, but it can check whose key sealed it.
        let owners = format!("owner:{}", command.owner);
        if command.holder.as_ref().is_some_and(|h| h.subject() != Subject::Named(&owners)) {
            return Err(Rejection::HolderNotTheOwners);
        }
        Ok(vec![AccountEvent::Opened {
            owner: command.owner.clone(),
            holder: command.holder.clone(),
        }])
    }
    // ANCHOR_END: open

    #[handles(reply = balance)]
    fn deposit(state: &AccountState, command: &Deposit) -> Result<Vec<AccountEvent>, Rejection> {
        require_open(state)?;
        if command.amount == 0 {
            return Err(Rejection::InvalidAmount);
        }
        Ok(vec![AccountEvent::Deposited { amount: command.amount, note: command.note.clone() }])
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
        Ok(vec![AccountEvent::TransferredOut {
            to: command.to.clone(),
            amount: command.amount,
            moved: false,
        }])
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

    // ANCHOR: payment-handlers
    /// Starts a payment; the [`Payment`] saga takes it from there. Funds are checked by its debit.
    #[handles(reply = paying)]
    fn pay(state: &AccountState, command: &Pay, cx: &Cx) -> Result<Vec<AccountEvent>, Rejection> {
        require_open(state)?;
        if command.amount == 0 {
            return Err(Rejection::InvalidAmount);
        }
        let payment = cx.derive_id("payment");
        Ok(vec![AccountEvent::PaymentRequested {
            payment,
            to: command.to.clone(),
            amount: command.amount,
            memo: command.memo.clone(),
        }])
    }

    #[handles(reply = balance)]
    fn debit(state: &AccountState, command: &Debit) -> Result<Vec<AccountEvent>, Rejection> {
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
        Ok(vec![AccountEvent::Debited { payment: command.payment.clone(), amount: command.amount }])
    }

    #[handles(reply = balance)]
    fn credit(state: &AccountState, command: &Credit) -> Result<Vec<AccountEvent>, Rejection> {
        require_open(state)?;
        Ok(vec![AccountEvent::Credited {
            payment: command.payment.clone(),
            from: command.from.clone(),
            amount: command.amount,
            memo: command.memo.clone(),
        }])
    }

    /// Always accepted: the money left this account, so it comes back, open or not.
    #[handles(reply = balance)]
    fn refund(_: &AccountState, command: &Refund) -> Result<Vec<AccountEvent>, Rejection> {
        Ok(vec![AccountEvent::Refunded {
            payment: command.payment.clone(),
            amount: command.amount,
        }])
    }

    /// The reply to [`Pay`]: the payment's id.
    fn paying(_: &AccountState, events: &[AccountEvent]) -> Paying {
        let payment = events.iter().find_map(|event| match event {
            AccountEvent::PaymentRequested { payment, .. } => Some(payment.clone()),
            _ => None,
        });
        Paying { payment: payment.unwrap_or_default() }
    }
    // ANCHOR_END: payment-handlers

    // ANCHOR: erase
    /// Shred the account's own subject in this commit: its memos, in every copy, stop opening.
    #[handles]
    fn erase(state: &AccountState, _: &Erase, cx: &Cx) -> Result<Vec<AccountEvent>, Rejection> {
        require_open(state)?;
        cx.forget_self();
        Ok(vec![AccountEvent::Erased])
    }
    // ANCHOR_END: erase

    // ANCHOR: balance-reply
    /// The reply to deposits and withdrawals: the balance after them.
    fn balance(state: &AccountState, _: &[AccountEvent]) -> Balance {
        Balance { balance: state.balance }
    }
    // ANCHOR_END: balance-reply
}

// ---------------------------------------------------------------------------------------------
// Sealing the notes stored plain
// ---------------------------------------------------------------------------------------------

// ANCHOR: note-upcaster
/// A `Deposited` stored at revision 1, by the base build, as revision 2: a plain note cannot be
/// a box, so the typed event goes without it. [`SealNotes`] reads the note from the payload as
/// stored, and seals it.
#[cfg(feature = "sealed-notes")]
pub fn plain_note_v1(mut payload: serde_json::Value) -> Result<serde_json::Value, String> {
    if let Some(fields) = payload.as_object_mut() {
        fields.remove("note");
    }
    Ok(payload)
}
// ANCHOR_END: note-upcaster

// ANCHOR: seal-notes
/// Seals the notes the base build stored plain: each `Deposited` stored at revision 1 with a
/// note becomes the same deposit with the note sealed under the account's own subject. Every
/// other event is kept. Run it over every account with `rewrite start SealNotes`, once the
/// `sealed-notes` build is deployed.
#[cfg(feature = "sealed-notes")]
pub struct SealNotes;

#[cfg(feature = "sealed-notes")]
impl gesta_core::Rewrite for SealNotes {
    const NAME: &'static str = "SealNotes";
    type Of = Account;
    type Input = ();

    fn rewrite(
        event: &gesta_core::Stored<'_, Account>,
        _: &(),
    ) -> gesta_core::Rewritten<AccountEvent> {
        let plain = event.payload().get("note").and_then(serde_json::Value::as_str);
        match (event.kind(), event.rev(), plain, event.event()) {
            ("Deposited", 1, Some(note), Ok(AccountEvent::Deposited { amount, .. })) => {
                let note = Some(Sealed::own(note.to_string()));
                gesta_core::Rewritten::Replace(AccountEvent::Deposited { amount: *amount, note })
            }
            _ => gesta_core::Rewritten::Keep,
        }
    }
}
// ANCHOR_END: seal-notes

// ANCHOR: register-rewrites
/// The bank's rewrites: [`SealNotes`] in the `sealed-notes` build, none in the base build.
pub fn rewrites(bank: ModelBuilder) -> ModelBuilder {
    #[cfg(feature = "sealed-notes")]
    let bank = bank.rewrite::<SealNotes>();
    bank
}
// ANCHOR_END: register-rewrites

// ---------------------------------------------------------------------------------------------
// Compacting an account
// ---------------------------------------------------------------------------------------------

// ANCHOR: bring-forward
/// Compacts an account into one event that carries it.
pub struct BringForward;

impl Compaction for BringForward {
    const NAME: &'static str = "BringForward";
    type Of = Account;

    fn roll_up(account: &AccountState, _: &RollUp<'_>) -> Vec<AccountEvent> {
        // Never opened, or deleted: no event rebuilds it.
        if *account == AccountState::default() {
            return Vec::new();
        }
        let AccountState { owner, holder, balance, erased } = account.clone();
        vec![AccountEvent::BroughtForward { owner, holder, balance, erased }]
    }
}
// ANCHOR_END: bring-forward

// ANCHOR: compact-after
/// How many events after its last roll-up an account compacts itself: `BANK_COMPACT_AFTER` when
/// the bank is built. Without it, an account is compacted only when asked.
const COMPACT_AFTER: Option<&str> = option_env!("BANK_COMPACT_AFTER");

fn compact_after(compaction: CompactionBuilder<BringForward>) -> CompactionBuilder<BringForward> {
    match COMPACT_AFTER.and_then(|events| events.parse().ok()) {
        Some(events) => compaction.after_events(events),
        None => compaction,
    }
}
// ANCHOR_END: compact-after

// ANCHOR: compacted
/// What the names of `stream`'s compacted pages start with, in the bucket the keeper writes them
/// to. An id may hold a `/`: escaped, one account's prefix never covers another's pages.
pub fn compacted(stream: &StreamId) -> String {
    let id = stream.id.replace('%', "%25").replace('/', "%2F");
    format!("compacted/{}/{id}/", stream.aggregate)
}
// ANCHOR_END: compacted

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
            AccountEvent::Opened { owner, .. } => summary.owner = Some(owner.clone()),
            AccountEvent::Deposited { amount, .. }
            | AccountEvent::TransferredIn { amount, .. }
            | AccountEvent::Credited { amount, .. }
            | AccountEvent::Refunded { amount, .. } => {
                summary.balance = summary.balance.saturating_add(*amount);
                summary.transactions += 1;
            }
            AccountEvent::Withdrew { amount }
            | AccountEvent::TransferredOut { amount, .. }
            | AccountEvent::Debited { amount, .. } => {
                summary.balance = summary.balance.saturating_sub(*amount);
                summary.transactions += 1;
            }
            // The count of transactions is not the account's to carry: it starts again here.
            AccountEvent::BroughtForward { owner, balance, .. } => {
                summary.owner = owner.clone();
                summary.balance = *balance;
            }
            AccountEvent::PaymentRequested { .. } | AccountEvent::Erased => {}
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
            effects.send::<Account, Deposit>(
                &envelope.stream.id,
                Deposit { amount: WELCOME_BONUS, note: None },
            );
        }
    }
}
// ANCHOR_END: welcome-bonus

// ---------------------------------------------------------------------------------------------
// Transfers policy
// ---------------------------------------------------------------------------------------------

// ANCHOR: transfers
/// The other side of a transfer: money that left one account is received by the other. A move's
/// `TransferredOut` is skipped: the [`Move`] that recorded it recorded the other side too.
pub struct Transfers;

impl Policy for Transfers {
    const NAME: &'static str = "Transfers";
}

impl PolicyOf<Account> for Transfers {
    fn react(envelope: &Envelope<AccountEvent>, effects: &mut Effects) {
        if let AccountEvent::TransferredOut { to, amount, moved: false } = &envelope.event {
            let from = envelope.stream.id.clone();
            effects.send::<Account, ReceiveTransfer>(to, ReceiveTransfer { from, amount: *amount });
        }
    }
}
// ANCHOR_END: transfers

// ---------------------------------------------------------------------------------------------
// Moves
// ---------------------------------------------------------------------------------------------

// ANCHOR: move
// ANCHOR: move-command
/// Move money between two accounts at once: both record their part, or neither does. A
/// [`Transfer`] moves it in two commits, with the money in flight between them.
#[derive(Debug, Clone, Serialize, Deserialize, Command)]
#[command(reply = Moved, rejection = Rejection)]
pub struct MoveMoney {
    pub from: String,
    pub to: String,
    pub amount: u64,
}

/// The two balances after a move.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Moved {
    pub from: u64,
    pub to: u64,
}
// ANCHOR_END: move-command

// ANCHOR: move-decision
/// Decides a [`MoveMoney`] over both accounts.
pub struct Move;

impl Decision for Move {
    const NAME: &'static str = "Move";
    type Command = MoveMoney;

    fn involves(command: &MoveMoney, accounts: &mut Involves) {
        accounts.of::<Account>(&command.from).of::<Account>(&command.to);
    }

    fn decide(reads: &Reads, command: &MoveMoney, _: &DecisionCx) -> Result<Records, Rejection> {
        if command.amount == 0 {
            return Err(Rejection::InvalidAmount);
        }
        if command.from == command.to {
            return Err(Rejection::SameAccount);
        }
        let from = account(reads, &command.from);
        require_open(&from)?;
        require_open(&account(reads, &command.to))?;
        if command.amount > from.balance {
            return Err(Rejection::InsufficientFunds {
                balance: from.balance,
                requested: command.amount,
            });
        }
        let (to, amount) = (command.to.clone(), command.amount);
        let mut records = Records::new();
        records
            .record::<Account>(
                &command.from,
                AccountEvent::TransferredOut { to, amount, moved: true },
            )
            .record::<Account>(
                &command.to,
                AccountEvent::TransferredIn { from: command.from.clone(), amount },
            );
        Ok(records)
    }

    fn reply(after: &Reads, command: &MoveMoney) -> Moved {
        Moved {
            from: account(after, &command.from).balance,
            to: account(after, &command.to).balance,
        }
    }
}

/// An involved account's state, as the decision read it.
fn account(reads: &Reads, id: &str) -> AccountState {
    reads.state::<Account>(id).cloned().unwrap_or_default()
}
// ANCHOR_END: move-decision
// ANCHOR_END: move

// ---------------------------------------------------------------------------------------------
// OwnerBalance view
// ---------------------------------------------------------------------------------------------

// ANCHOR: owner-balance
/// What one owner holds across their accounts. A [`Move`] between two of them reaches this key
/// whole, so no read shows the money gone from one and not yet in the other. A [`Transfer`] or
/// a [`Pay`] between them takes two commits, and a read between them shows the money in flight.
pub struct OwnerBalance;

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct OwnerTotal {
    pub balance: u64,
}

impl View for OwnerBalance {
    const NAME: &'static str = "OwnerBalance";
    type State = OwnerTotal;

    fn initial(_: &str) -> OwnerTotal {
        OwnerTotal::default()
    }
}

impl ViewOf<Account> for OwnerBalance {
    fn keys(envelope: &Envelope<AccountEvent>) -> Keys {
        Keys::one(owner_of(&envelope.stream.id))
    }

    fn evolve(total: &mut OwnerTotal, envelope: &Envelope<AccountEvent>) {
        match &envelope.event {
            AccountEvent::Deposited { amount, .. }
            | AccountEvent::TransferredIn { amount, .. }
            | AccountEvent::Credited { amount, .. }
            | AccountEvent::Refunded { amount, .. }
            | AccountEvent::BroughtForward { balance: amount, .. } => {
                total.balance = total.balance.saturating_add(*amount);
            }
            AccountEvent::Withdrew { amount }
            | AccountEvent::TransferredOut { amount, .. }
            | AccountEvent::Debited { amount, .. } => {
                total.balance = total.balance.saturating_sub(*amount);
            }
            AccountEvent::Opened { .. }
            | AccountEvent::PaymentRequested { .. }
            | AccountEvent::Erased => {}
        }
    }
}
// ANCHOR_END: owner-balance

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
pub const LEDGER: Binding<Sqlite> = Binding::new("LEDGER");

/// The ledger's schema, applied by the deployment (and by `wrangler d1 migrations apply`).
pub const MIGRATIONS: &[Migration] = gesta_sqlite_migrations::migrations!(
    "../migrations",
    "0001_accounts.sql",
    "0002_alerts.sql",
    "0003_movements.sql",
    "0004_holders.sql",
    "0005_notes.sql"
);
// ANCHOR_END: ledger

// ANCHOR: accounts-projection
/// Every account in one table, for listing and searching (a view answers one key at a time).
pub struct Accounts;

impl Projection for Accounts {
    const NAME: &'static str = "Accounts";
    type Database = Sqlite;
    const DATABASE: Binding<Sqlite> = LEDGER;
}

impl ProjectionOf<Account> for Accounts {
    fn project(e: &Envelope<AccountEvent>, sql: &mut Sql) {
        let id = e.stream.id.as_str();
        match &e.event {
            // The holder goes in as its box: the ledger never holds the name.
            AccountEvent::Opened { owner, holder } => sql.exec(
                "INSERT INTO accounts (id, owner, opened_at, holder) VALUES (?1, ?2, ?3, ?4)",
                [id.into(), owner.into(), e.at.into(), boxed(holder)],
            ),
            // Not idempotent, and need not be: each event is applied exactly once.
            AccountEvent::Deposited { amount, .. }
            | AccountEvent::TransferredIn { amount, .. }
            | AccountEvent::Credited { amount, .. }
            | AccountEvent::Refunded { amount, .. } => sql.exec(
                "UPDATE accounts SET balance = balance + ?2, transactions = transactions + 1
                 WHERE id = ?1",
                [id.into(), (*amount).into()],
            ),
            AccountEvent::Withdrew { amount }
            | AccountEvent::TransferredOut { amount, .. }
            | AccountEvent::Debited { amount, .. } => sql.exec(
                "UPDATE accounts SET balance = balance - ?2, transactions = transactions + 1
                 WHERE id = ?1",
                [id.into(), (*amount).into()],
            ),
            // Heard only by a projection added after the account was compacted: its first event.
            AccountEvent::BroughtForward { owner: Some(owner), holder, balance, .. } => sql.exec(
                "INSERT INTO accounts (id, owner, opened_at, holder, balance)
                 VALUES (?1, ?2, ?3, ?4, ?5)",
                [id.into(), owner.into(), e.at.into(), boxed(holder), (*balance).into()],
            ),
            AccountEvent::BroughtForward { owner: None, .. }
            | AccountEvent::PaymentRequested { .. }
            | AccountEvent::Erased => {}
        }
    }
}

/// What an event moved in its account's row: the balance and the count of transactions.
fn moved(event: &AccountEvent) -> (i64, i64) {
    let signed = |amount: &u64| i64::try_from(*amount).unwrap_or(i64::MAX);
    match event {
        AccountEvent::Deposited { amount, .. }
        | AccountEvent::TransferredIn { amount, .. }
        | AccountEvent::Credited { amount, .. }
        | AccountEvent::Refunded { amount, .. } => (signed(amount), 1),
        AccountEvent::Withdrew { amount }
        | AccountEvent::TransferredOut { amount, .. }
        | AccountEvent::Debited { amount, .. } => (-signed(amount), 1),
        AccountEvent::BroughtForward { balance, .. } => (signed(balance), 0),
        AccountEvent::Opened { .. }
        | AccountEvent::PaymentRequested { .. }
        | AccountEvent::Erased => (0, 0),
    }
}

// ANCHOR: accounts-rewrite
/// A rewritten or deleted account's row: a deleted opening, or a deleted roll-up, takes the row
/// with it; any other event moves the balance and the count by what the new version moves less
/// what the old one did.
impl RewriteOf<Account> for Accounts {
    fn rewrite(old: &Envelope<AccountEvent>, new: Option<&Envelope<AccountEvent>>, sql: &mut Sql) {
        let id = old.stream.id.as_str();
        match (&old.event, new.map(|new| &new.event)) {
            (AccountEvent::Opened { .. } | AccountEvent::BroughtForward { .. }, None) => {
                sql.exec("DELETE FROM accounts WHERE id = ?1", [id.into()]);
            }
            (AccountEvent::Opened { .. }, Some(AccountEvent::Opened { owner, holder })) => sql
                .exec(
                    "UPDATE accounts SET owner = ?2, holder = ?3 WHERE id = ?1",
                    [id.into(), owner.into(), boxed(holder)],
                ),
            (old, new) => {
                let (before, after) = (moved(old), new.map_or((0, 0), moved));
                if before != after {
                    sql.exec(
                        "UPDATE accounts SET balance = balance + ?2,
                         transactions = transactions + ?3 WHERE id = ?1",
                        [id.into(), (after.0 - before.0).into(), (after.1 - before.1).into()],
                    );
                }
            }
        }
    }
}
// ANCHOR_END: accounts-rewrite

// ANCHOR: accounts-recall
/// A rewrite or a delete of an account whose history was compacted: the events that made its row
/// are gone. A delete takes the row. No rewrite of the bank's changes one: it holds no note.
impl RecallOf<Account> for Accounts {
    fn recall(stream: &StreamId, _through: u64, what: &Recalled<'_>, sql: &mut Sql) {
        if *what == Recalled::Delete {
            sql.exec("DELETE FROM accounts WHERE id = ?1", [stream.id.as_str().into()]);
        }
    }
}
// ANCHOR_END: accounts-recall

/// A sealed value as a ledger column: its box as JSON text, or `NULL`.
fn boxed(value: &Option<Sealed<String>>) -> SqlArg {
    match value.as_ref().map(serde_json::to_string) {
        Some(Ok(text)) => text.into(),
        _ => SqlArg::Null,
    }
}
// ANCHOR_END: accounts-projection

// ---------------------------------------------------------------------------------------------
// Outside Gesta: a feed of every account event, and accounts in Postgres
// ---------------------------------------------------------------------------------------------

// ANCHOR: feed
/// Every account event, posted to a store outside Gesta: a handler projection, so each account's
/// events arrive in order and at least once. A deleted account's events reach the store as
/// rewrites, each with no new version, so the store can drop them. The Worker gives it a writer with [`feed`]; in a
/// story, memory keeps what it was sent.
pub struct Feed;

impl Handler for Feed {
    const NAME: &'static str = "Feed";
}

/// The most events of one account a call to [`Feed`]'s writer carries.
pub const FEED_BATCH: usize = 10;

/// [`Feed`]'s writer: the built-in HTTP handler, posting each batch as JSON to `url` through
/// `fetch`, with `key` as a bearer token when there is one. The store dedupes by each entry's
/// `key`.
pub fn feed<F: Fetch>(fetch: F, url: &str, key: Option<&str>) -> Handlers {
    let handler = HttpHandler::<_, Feed>::new(fetch, url);
    let handler = match key {
        Some(key) => handler.bearer(key),
        None => handler,
    };
    Handlers::new().with_recall::<Account, _>(handler)
}
// ANCHOR_END: feed

/// Every account event again, as an audit trail the bank adds once accounts have history: a
/// handler projection among the [`late_consumers`], filled from each account's whole history,
/// archived segments included, then live, in order.
pub struct Audit;

impl Handler for Audit {
    const NAME: &'static str = "Audit";
}

/// `handlers` with [`Audit`]'s writer: the built-in HTTP handler, posting to `url` as [`feed`]'s
/// does.
pub fn audit<F: Fetch>(handlers: Handlers, fetch: F, url: &str, key: Option<&str>) -> Handlers {
    let handler = HttpHandler::<_, Audit>::new(fetch, url);
    let handler = match key {
        Some(key) => handler.bearer(key),
        None => handler,
    };
    handlers.with_recall::<Account, _>(handler)
}

// ANCHOR: pg-accounts
/// The bank's Postgres database, through Hyperdrive. Only the `postgres` build projects to it
/// ([`PgAccounts`]); the infrastructure binds it when a database is configured.
pub const PG: Binding<gesta_core::bindings::Postgres> = Binding::new("PG");

/// Every account in Postgres: [`Accounts`]'s rows, applied exactly once through the same fence
/// as D1. Its table is made the first time a batch finds it missing.
pub struct PgAccounts;

impl Projection for PgAccounts {
    const NAME: &'static str = "PgAccounts";
    type Database = gesta_core::bindings::Postgres;
    const DATABASE: Binding<gesta_core::bindings::Postgres> = PG;
    const SETUP: &'static [&'static str] =
        &["CREATE TABLE IF NOT EXISTS pg_accounts (id TEXT PRIMARY KEY, owner TEXT NOT NULL,
           opened_at TIMESTAMPTZ NOT NULL, holder JSONB,
           balance BIGINT NOT NULL DEFAULT 0, transactions BIGINT NOT NULL DEFAULT 0)"];
}

impl ProjectionOf<Account> for PgAccounts {
    fn project(e: &Envelope<AccountEvent>, sql: &mut Sql) {
        let id = e.stream.id.as_str();
        match &e.event {
            AccountEvent::Opened { owner, holder } => sql.exec(
                "INSERT INTO pg_accounts (id, owner, opened_at, holder)
                 VALUES ($1, $2, to_timestamp($3 / 1000.0), $4)",
                [id.into(), owner.into(), e.at.into(), boxed(holder)],
            ),
            AccountEvent::BroughtForward { owner: Some(owner), holder, balance, .. } => sql.exec(
                "INSERT INTO pg_accounts (id, owner, opened_at, holder, balance)
                 VALUES ($1, $2, to_timestamp($3 / 1000.0), $4, $5)",
                [id.into(), owner.into(), e.at.into(), boxed(holder), (*balance).into()],
            ),
            event => {
                let (amount, count) = moved(event);
                if count != 0 {
                    sql.exec(
                        "UPDATE pg_accounts SET balance = balance + $2,
                         transactions = transactions + $3 WHERE id = $1",
                        [id.into(), amount.into(), count.into()],
                    );
                }
            }
        }
    }
}

/// As [`Accounts`]'s: a deleted opening or roll-up takes the row; any other event moves the row
/// by what its new version moves less what the old one did.
impl RewriteOf<Account> for PgAccounts {
    fn rewrite(old: &Envelope<AccountEvent>, new: Option<&Envelope<AccountEvent>>, sql: &mut Sql) {
        let id = old.stream.id.as_str();
        match (&old.event, new.map(|new| &new.event)) {
            (AccountEvent::Opened { .. } | AccountEvent::BroughtForward { .. }, None) => {
                sql.exec("DELETE FROM pg_accounts WHERE id = $1", [id.into()]);
            }
            (AccountEvent::Opened { .. }, Some(AccountEvent::Opened { owner, holder })) => sql
                .exec(
                    "UPDATE pg_accounts SET owner = $2, holder = $3 WHERE id = $1",
                    [id.into(), owner.into(), boxed(holder)],
                ),
            (old, new) => {
                let (before, after) = (moved(old), new.map_or((0, 0), moved));
                if before != after {
                    sql.exec(
                        "UPDATE pg_accounts SET balance = balance + $2,
                         transactions = transactions + $3 WHERE id = $1",
                        [id.into(), (after.0 - before.0).into(), (after.1 - before.1).into()],
                    );
                }
            }
        }
    }
}

/// As [`Accounts`]'s: a delete takes the row.
impl RecallOf<Account> for PgAccounts {
    fn recall(stream: &StreamId, _through: u64, what: &Recalled<'_>, sql: &mut Sql) {
        if *what == Recalled::Delete {
            sql.exec("DELETE FROM pg_accounts WHERE id = $1", [stream.id.as_str().into()]);
        }
    }
}

fn postgres(bank: ModelBuilder, enabled: bool) -> ModelBuilder {
    if enabled {
        bank.projection::<PgAccounts>(|p| {
            p.of::<Account>().rewrites::<Account>().recalls::<Account>()
        })
    } else {
        bank
    }
}
// ANCHOR_END: pg-accounts

// ---------------------------------------------------------------------------------------------
// The whole bank at one key
// ---------------------------------------------------------------------------------------------

// ANCHOR: bank-totals
/// The accounts open and the money they hold, over the whole bank: one key, `bank`, that every
/// account's events reach.
#[cfg(feature = "totals")]
pub struct BankTotals;

#[cfg(feature = "totals")]
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct BankTotal {
    pub accounts: u64,
    pub held: u64,
}

#[cfg(feature = "totals")]
impl View for BankTotals {
    const NAME: &'static str = "BankTotals";
    type State = BankTotal;

    fn initial(_: &str) -> BankTotal {
        BankTotal::default()
    }
}

#[cfg(feature = "totals")]
impl ViewOf<Account> for BankTotals {
    fn keys(_: &Envelope<AccountEvent>) -> Keys {
        Keys::one("bank")
    }

    fn evolve(total: &mut BankTotal, envelope: &Envelope<AccountEvent>) {
        match &envelope.event {
            AccountEvent::Opened { .. }
            | AccountEvent::BroughtForward { owner: Some(_), erased: false, .. } => {
                total.accounts += 1;
            }
            // An erased account is open no longer; what it holds, it holds.
            AccountEvent::Erased => total.accounts = total.accounts.saturating_sub(1),
            _ => {}
        }
        total.held = total.held.saturating_add_signed(moved(&envelope.event).0);
    }
}
// ANCHOR_END: bank-totals

// ANCHOR: bank-totals-combine
/// Each partition holds the total of its own accounts: the key's is their sum.
#[cfg(feature = "totals")]
impl gesta_core::Combine for BankTotals {
    fn combine(_: &str, parts: &[BankTotal]) -> BankTotal {
        BankTotal {
            accounts: parts.iter().map(|part| part.accounts).sum(),
            held: parts.iter().fold(0, |held, part| held.saturating_add(part.held)),
        }
    }
}
// ANCHOR_END: bank-totals-combine

// ANCHOR: register-totals
/// A bank with [`BankTotals`] (the `totals` feature), or the bank as it is.
pub fn totals(bank: ModelBuilder) -> ModelBuilder {
    #[cfg(feature = "totals")]
    let bank = bank.view::<BankTotals>(|v| v.of::<Account>().unordered().split(4).relays(2));
    bank
}
// ANCHOR_END: register-totals

// ---------------------------------------------------------------------------------------------
// Payment saga
// ---------------------------------------------------------------------------------------------

// ANCHOR: payment-timers
/// How long a payment may take to reach its payee before the payer is refunded.
pub const PAYMENT_TIMEOUT: Millis = 20_000;

/// How long a payment waits before crediting again a payee that refused (not open yet). Not a
/// divisor of [`PAYMENT_TIMEOUT`], so a retry never falls due at the deadline's instant.
pub const PAYMENT_RETRY: Millis = 6_000;

/// The [`Payment`] saga's timers.
pub const DEADLINE: &str = "deadline";
pub const RETRY: &str = "retry";
// ANCHOR_END: payment-timers

// ANCHOR: payment-state
/// Moves money between two accounts in steps: debit the payer, credit the payee (again every
/// [`PAYMENT_RETRY`] while its account is not open), and refund the payer if the payee has not
/// taken the money by [`PAYMENT_TIMEOUT`]. Keyed by payment id.
pub struct Payment;

/// Where a payment stands.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Phase {
    Debiting,
    Crediting,
    /// The payee refused; a retry is scheduled.
    Waiting,
    Refunding,
    /// Finished: the payee has the money.
    Paid,
    /// Finished: the payer could not pay.
    Failed,
    /// Finished: the payer has the money back.
    Refunded,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PaymentState {
    pub payment: String,
    pub from: String,
    pub to: String,
    pub amount: u64,
    pub phase: Phase,
    /// The deadline passed: a refused credit is refunded, not retried.
    pub expired: bool,
    /// Credits sent, retries included.
    pub credits: u32,
    /// The payer's memo, carried to the payee as the box it is.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub memo: Option<Sealed<String>>,
}

impl PaymentState {
    fn credit(&mut self, steps: &mut Steps) {
        let credit = Credit {
            payment: self.payment.clone(),
            from: self.from.clone(),
            amount: self.amount,
            memo: self.memo.clone(),
        };
        steps.send::<Account, Credit>(&self.to, credit);
        self.credits += 1;
        self.phase = Phase::Crediting;
    }

    fn refund(&mut self, steps: &mut Steps) {
        let refund = Refund { payment: self.payment.clone(), amount: self.amount };
        steps.send::<Account, Refund>(&self.from, refund);
        self.phase = Phase::Refunding;
    }
}
// ANCHOR_END: payment-state

// ANCHOR: payment
#[saga(state = PaymentState)]
impl Payment {
    #[keys(Account)]
    fn key(e: &Envelope<AccountEvent>) -> Keys {
        match &e.event {
            AccountEvent::PaymentRequested { payment, .. } => Keys::one(payment),
            _ => Keys::none(),
        }
    }

    #[start(Account)]
    fn requested(e: &Envelope<AccountEvent>, steps: &mut Steps) -> Option<PaymentState> {
        let AccountEvent::PaymentRequested { payment, to, amount, memo } = &e.event else {
            return None;
        };
        let debit = Debit { payment: payment.clone(), amount: *amount };
        steps.send::<Account, Debit>(&e.stream.id, debit);
        steps.schedule(DEADLINE, When::After(PAYMENT_TIMEOUT));
        Some(PaymentState {
            payment: payment.clone(),
            from: e.stream.id.clone(),
            to: to.clone(),
            amount: *amount,
            phase: Phase::Debiting,
            expired: false,
            credits: 0,
            memo: memo.clone(),
        })
    }

    #[reply(Account)]
    fn debited(state: &mut PaymentState, _: &Debit, _: &Balance, steps: &mut Steps) {
        state.credit(steps);
    }

    #[rejected(Account)]
    fn debit_refused(state: &mut PaymentState, _: &Debit, _: &Rejection, steps: &mut Steps) {
        state.phase = Phase::Failed;
        steps.cancel(DEADLINE);
        steps.finish();
    }

    #[reply(Account)]
    fn credited(state: &mut PaymentState, _: &Credit, _: &Balance, steps: &mut Steps) {
        state.phase = Phase::Paid;
        steps.cancel(DEADLINE);
        steps.finish();
    }

    #[rejected(Account)]
    fn credit_refused(state: &mut PaymentState, _: &Credit, _: &Rejection, steps: &mut Steps) {
        if state.expired {
            state.refund(steps);
        } else {
            state.phase = Phase::Waiting;
            steps.schedule(RETRY, When::After(PAYMENT_RETRY));
        }
    }

    #[reply(Account)]
    fn refunded(state: &mut PaymentState, _: &Refund, _: &Balance, steps: &mut Steps) {
        state.phase = Phase::Refunded;
        steps.finish();
    }

    #[timeout]
    fn timer(state: &mut PaymentState, key: &str, steps: &mut Steps) {
        match (key, state.phase) {
            (RETRY, Phase::Waiting) => state.credit(steps),
            (DEADLINE, Phase::Waiting) => {
                steps.cancel(RETRY);
                state.refund(steps);
            }
            // A debit or credit is in flight: its outcome decides, now as expired.
            (DEADLINE, _) => state.expired = true,
            _ => {}
        }
    }
}
// ANCHOR_END: payment

// ---------------------------------------------------------------------------------------------
// Payments view
// ---------------------------------------------------------------------------------------------

// ANCHOR: payments
/// One payment's timeline: its events from both accounts, in causal order. The money leaves the
/// payer before it reaches the payee, so `Debited` always comes before `Credited`. Keyed by
/// payment id.
pub struct Payments;

impl View for Payments {
    const NAME: &'static str = "Payments";
    type State = Vec<Line>;

    fn initial(_: &str) -> Vec<Line> {
        Vec::new()
    }
}

impl ViewOf<Account> for Payments {
    fn keys(envelope: &Envelope<AccountEvent>) -> Keys {
        match &envelope.event {
            AccountEvent::PaymentRequested { payment, .. }
            | AccountEvent::Debited { payment, .. }
            | AccountEvent::Credited { payment, .. }
            | AccountEvent::Refunded { payment, .. } => Keys::one(payment),
            _ => Keys::none(),
        }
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
// ANCHOR_END: payments

// ---------------------------------------------------------------------------------------------
// Model
// ---------------------------------------------------------------------------------------------

// ANCHOR: archive-binding
/// Where accounts' old events and views' old inboxes go once there are enough of them: the
/// bank's whole history stays readable while each object keeps only a recent tail.
pub const ARCHIVE: Binding<BlobStore> = Binding::new("ARCHIVE");
// ANCHOR_END: archive-binding

// ANCHOR: access-key-binding
/// The key every request to a deployed bank carries. `bank-infra` binds it as a Worker secret,
/// or from the account's Secrets Store; `bank-worker` reads it either way.
pub const ACCESS_KEY: Binding<Secret> = Binding::new("BANK_ACCESS_KEY");
// ANCHOR_END: access-key-binding

// ANCHOR: vault-root
/// The vault's root key: 32 bytes of base64url, from a Worker secret or Secrets Store. It wraps
/// the data key of every owner and account that seals a value.
pub const VAULT_ROOT: Binding<Secret> = Binding::new("BANK_VAULT_ROOT");
/// The other root during the two deployments that switch the active key.
#[cfg(feature = "vault-overlap")]
pub const VAULT_OLDER: Binding<Secret> = Binding::new("BANK_VAULT_OLDER");

fn vault() -> Vault {
    let vault = Vault::root(VAULT_ROOT);
    #[cfg(feature = "vault-overlap")]
    let vault = vault.older([VAULT_OLDER]);
    vault
}
// ANCHOR_END: vault-root

// ANCHOR: model
/// The bank's model definition, with every definition error. Hosts load this.
pub fn definition() -> Result<Model, Vec<DefinitionError>> {
    let bank = Model::builder("Bank")
        .archive(ARCHIVE)
        // ANCHOR: vault
        .vault(vault())
        // ANCHOR_END: vault
        // ANCHOR: deletable
        .aggregate::<Account>(|a| Account::handles_all(a).deletable())
        // ANCHOR_END: deletable
        .view::<AccountSummary>(|v| v.of::<Account>().keyed_by_source())
        .policy::<WelcomeBonus>(|p| p.of::<Account>().sends::<Account, Deposit>())
        .policy::<Transfers>(|p| p.of::<Account>().sends::<Account, ReceiveTransfer>())
        .policy::<LargeWithdrawals>(|p| p.of::<Account>().enqueues(ALERTS))
        // ANCHOR: projection-rewrites
        .projection::<Accounts>(|p| p.of::<Account>().rewrites::<Account>().recalls::<Account>())
        // ANCHOR_END: projection-rewrites
        .saga::<Payment>(Payment::wire)
        .view::<Payments>(|v| v.of::<Account>())
        // ANCHOR: register-move
        .decision::<Move>(|d| d.reads::<Account>())
        .view::<OwnerBalance>(|v| v.of::<Account>())
        // ANCHOR_END: register-move
        // ANCHOR: register-feed
        .handler::<Feed>(|h| h.of::<Account>().rewrites::<Account>().batch(FEED_BATCH))
        // ANCHOR_END: register-feed
        // ANCHOR: register-compaction
        .compaction::<BringForward>(compact_after);
    // ANCHOR_END: register-compaction
    totals(postgres(rewrites(bank), cfg!(feature = "postgres"))).build()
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
        .projection::<Movements>(|p| p.of::<Account>().rewrites::<Account>().recalls::<Account>())
        .handler::<Audit>(|h| h.of::<Account>().rewrites::<Account>().batch(FEED_BATCH))
}
// ANCHOR_END: late-consumers

/// The bank ([`definition`]) with its [`late_consumers`]: what `bank-worker` deploys when built
/// with its `late-consumers` feature, and what stories add to a bank with history.
pub fn definition_with_late_consumers() -> Result<Model, Vec<DefinitionError>> {
    late_consumers(builder()).build()
}

/// [`definition`]'s builder, to extend: the stories check that the two build the same model.
pub fn builder() -> ModelBuilder {
    builder_with_postgres(cfg!(feature = "postgres"))
}

/// The infra program chooses the Worker's features at run time, independently of its own build.
pub fn builder_with_postgres(enabled: bool) -> ModelBuilder {
    let bank = Model::builder("Bank")
        .archive(ARCHIVE)
        .vault(vault())
        .aggregate::<Account>(|a| Account::handles_all(a).deletable())
        .view::<AccountSummary>(|v| v.of::<Account>().keyed_by_source())
        .policy::<WelcomeBonus>(|p| p.of::<Account>().sends::<Account, Deposit>())
        .policy::<Transfers>(|p| p.of::<Account>().sends::<Account, ReceiveTransfer>())
        .policy::<LargeWithdrawals>(|p| p.of::<Account>().enqueues(ALERTS))
        .projection::<Accounts>(|p| p.of::<Account>().rewrites::<Account>().recalls::<Account>())
        .saga::<Payment>(Payment::wire)
        .view::<Payments>(|v| v.of::<Account>())
        .decision::<Move>(|d| d.reads::<Account>())
        .view::<OwnerBalance>(|v| v.of::<Account>())
        .handler::<Feed>(|h| h.of::<Account>().rewrites::<Account>().batch(FEED_BATCH))
        .compaction::<BringForward>(compact_after);
    totals(postgres(rewrites(bank), enabled))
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
    /// Each line holds its event, so the `sealed-notes` build, whose deposits hold boxes, cannot
    /// read lines the base build folded: it refolds them from the inbox.
    const REV: u32 = if cfg!(feature = "sealed-notes") { 2 } else { 1 };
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
#[serde(default)]
pub struct Totals {
    pub deposited: u64,
    pub withdrawn: u64,
    pub transferred_in: u64,
    pub transferred_out: u64,
    pub paid: u64,
    pub received: u64,
    pub refunded: u64,
    /// What a compacted account held before the events counted above.
    pub brought_forward: u64,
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
            AccountEvent::Opened { .. } | AccountEvent::Erased => {}
            AccountEvent::Deposited { amount, .. } => totals.deposited += amount,
            AccountEvent::Withdrew { amount } => totals.withdrawn += amount,
            AccountEvent::TransferredIn { amount, .. } => totals.transferred_in += amount,
            AccountEvent::TransferredOut { amount, .. } => totals.transferred_out += amount,
            AccountEvent::PaymentRequested { .. } => {}
            AccountEvent::Debited { amount, .. } => totals.paid += amount,
            AccountEvent::Credited { amount, .. } => totals.received += amount,
            AccountEvent::Refunded { amount, .. } => totals.refunded += amount,
            AccountEvent::BroughtForward { balance, .. } => totals.brought_forward += balance,
        }
    }
}

/// Every movement of money, one row each, in the ledger's `movements` table.
pub struct Movements;

impl Projection for Movements {
    const NAME: &'static str = "Movements";
    type Database = Sqlite;
    const DATABASE: Binding<Sqlite> = LEDGER;
}

impl ProjectionOf<Account> for Movements {
    fn project(e: &Envelope<AccountEvent>, sql: &mut Sql) {
        let (amount, counterparty) = match &e.event {
            AccountEvent::Opened { .. }
            | AccountEvent::PaymentRequested { .. }
            | AccountEvent::Erased => return,
            AccountEvent::Deposited { amount, .. }
            | AccountEvent::Withdrew { amount }
            | AccountEvent::Debited { amount, .. }
            | AccountEvent::Refunded { amount, .. }
            | AccountEvent::BroughtForward { balance: amount, .. } => (*amount, None),
            AccountEvent::TransferredOut { to: other, amount, .. }
            | AccountEvent::TransferredIn { from: other, amount }
            | AccountEvent::Credited { from: other, amount, .. } => (*amount, Some(other.as_str())),
        };
        sql.exec(
            "INSERT INTO movements (account, seq, kind, amount, counterparty, at, note)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
            [
                e.stream.id.as_str().into(),
                e.seq.into(),
                e.event.kind().into(),
                amount.into(),
                counterparty.map_or(SqlArg::Null, SqlArg::from),
                e.at.into(),
                note_column(&e.event),
            ],
        );
    }
}

// ANCHOR: movements-rewrite
/// A rewritten event's row is the row `project` makes of its new version; a deleted or dropped
/// event's row goes.
impl RewriteOf<Account> for Movements {
    fn rewrite(old: &Envelope<AccountEvent>, new: Option<&Envelope<AccountEvent>>, sql: &mut Sql) {
        sql.exec(
            "DELETE FROM movements WHERE account = ?1 AND seq = ?2",
            [old.stream.id.as_str().into(), old.seq.into()],
        );
        if let Some(new) = new {
            Self::project(new, sql);
        }
    }
}
// ANCHOR_END: movements-rewrite

// ANCHOR: movements-recall
/// A rewrite or a delete of an account whose history was compacted, for the rows of the events it
/// removed. A delete takes them. A rewrite cannot be run on a row, which is not the event: any
/// rewrite blanks their notes, so no note it would have sealed stays plain.
impl RecallOf<Account> for Movements {
    fn recall(stream: &StreamId, through: u64, what: &Recalled<'_>, sql: &mut Sql) {
        let statement = match what {
            Recalled::Delete => "DELETE FROM movements WHERE account = ?1 AND seq <= ?2",
            Recalled::Rewrite { .. } => {
                "UPDATE movements SET note = NULL WHERE account = ?1 AND seq <= ?2"
            }
        };
        sql.exec(statement, [stream.id.as_str().into(), through.into()]);
    }
}
// ANCHOR_END: movements-recall

/// A deposit's note as the ledger keeps it, as stored: the text in the base build, the box as
/// JSON in the `sealed-notes` build. `NULL` without one.
fn note_column(event: &AccountEvent) -> SqlArg {
    let AccountEvent::Deposited { note: Some(note), .. } = event else {
        return SqlArg::Null;
    };
    #[cfg(not(feature = "sealed-notes"))]
    let column = SqlArg::from(note.as_str());
    #[cfg(feature = "sealed-notes")]
    let column = boxed(&Some(note.clone()));
    column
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
