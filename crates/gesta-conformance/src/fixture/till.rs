//! Tills that ring up sales, compacted, and two views under load.
//!
//! [`CashUp`] rolls a till's sales up into one [`Tilled::Carried`] and hands the sales it removes
//! to [`Drawer`], a keeper that posts them to the recorder. [`Takings`] is one till's sales, read
//! through relays. [`Shop`] is every till's of an id prefix, split into partitions, with relays.
//! [`Desk`] is the same view unsplit, of the prefixes that end `~desk`, to measure one against
//! the other.
//!
//! Each view adds up whatever it hears, a roll-up included: one that hears both a sale and the
//! roll-up that stands for it holds too much, and one that hears neither too little.

use std::collections::BTreeMap;

use gesta_core::{
    Aggregate, Combine, Command, Compaction, Cx, Envelope, Event, Handles, Keys, Recalled, Rewrite,
    Rewritten, RollUp, Stored, StreamId, View, ViewOf,
};
use gesta_host::{
    compaction::{KeepError, Keeper, Recall, Removed},
    fetch::{Fetch, HttpRequest},
};
use serde::{Deserialize, Serialize};
use serde_json::{Value as Json, json};

use super::{RECORDER_URL, prefix_of};

/// [`Shop`]'s partitions.
pub const PARTS: u32 = 8;
/// The relays of each key of [`Shop`] and [`Takings`].
pub const RELAYS: u32 = 4;
/// The most [`CashUp`] carries: a till over it cannot be rolled up without loss.
pub const MOST_CARRIED: u64 = 1_000_000;

pub struct Till;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type")]
pub enum Tilled {
    Sold {
        amount: u64,
        /// Who bought it: what [`Anonymize`] blanks.
        buyer: String,
    },
    /// What a till had taken when it was compacted.
    Carried { sales: u64, total: u64 },
}

impl Event for Tilled {
    fn kind(&self) -> &'static str {
        match self {
            Tilled::Sold { .. } => "Sold",
            Tilled::Carried { .. } => "Carried",
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct Taken {
    pub sales: u64,
    pub total: u64,
}

impl Taken {
    fn add(&mut self, event: &Tilled) {
        let (sales, total) = match event {
            Tilled::Sold { amount, .. } => (1, *amount),
            Tilled::Carried { sales, total } => (*sales, *total),
        };
        self.sales = self.sales.saturating_add(sales);
        self.total = self.total.saturating_add(total);
    }
}

impl Aggregate for Till {
    const NAME: &'static str = "Till";
    type State = Taken;
    type Event = Tilled;

    fn initial() -> Taken {
        Taken::default()
    }

    fn evolve(taken: &mut Taken, event: &Tilled) {
        taken.add(event);
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Sell {
    pub amount: u64,
    pub buyer: String,
}

impl Command for Sell {
    const NAME: &'static str = "Sell";
    type Reply = Taken;
    type Rejection = String;
}

impl Handles<Sell> for Till {
    fn decide(_: &Taken, sell: &Sell, _: &Cx<'_>) -> Result<Vec<Tilled>, String> {
        Ok(vec![Tilled::Sold { amount: sell.amount, buyer: sell.buyer.clone() }])
    }

    fn reply(taken: &Taken, _: &[Tilled]) -> Taken {
        taken.clone()
    }
}

/// One event that carries what a till has taken.
pub struct CashUp;

impl Compaction for CashUp {
    const NAME: &'static str = "CashUp";
    type Of = Till;

    fn roll_up(taken: &Taken, _: &RollUp<'_>) -> Vec<Tilled> {
        if *taken == Taken::default() {
            return Vec::new();
        }
        vec![Tilled::Carried { sales: taken.sales, total: taken.total.min(MOST_CARRIED) }]
    }
}

/// Blanks who bought each sale to `buyer`.
pub struct Anonymize;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Buyer {
    pub buyer: String,
}

impl Rewrite for Anonymize {
    const NAME: &'static str = "Anonymize";
    type Of = Till;
    type Input = Buyer;

    fn rewrite(event: &Stored<'_, Till>, input: &Buyer) -> Rewritten<Tilled> {
        match event.event() {
            Ok(Tilled::Sold { amount, buyer }) if *buyer == input.buyer => {
                Rewritten::Replace(Tilled::Sold { amount: *amount, buyer: String::new() })
            }
            _ => Rewritten::Keep,
        }
    }
}

/// What a view holds of some tills: their sales and totals, and how much each buyer spent.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct Sales {
    pub taken: Taken,
    pub buyers: BTreeMap<String, u64>,
}

impl Sales {
    fn add(&mut self, event: &Tilled) {
        self.taken.add(event);
        if let Tilled::Sold { amount, buyer } = event {
            let spent = self.buyers.entry(buyer.clone()).or_default();
            *spent = spent.saturating_add(*amount);
        }
    }
}

/// One till's sales, at the till's own key, watched through relays.
pub struct Takings;

impl View for Takings {
    const NAME: &'static str = "Takings";
    type State = Sales;

    fn initial(_: &str) -> Sales {
        Sales::default()
    }
}

impl ViewOf<Till> for Takings {
    fn evolve(sales: &mut Sales, e: &Envelope<Tilled>) {
        sales.add(&e.event);
    }
}

/// The sales of every till of an id prefix, split into [`PARTS`].
pub struct Shop;

impl View for Shop {
    const NAME: &'static str = "Shop";
    type State = Sales;

    fn initial(_: &str) -> Sales {
        Sales::default()
    }
}

/// The prefix of `id`, if its sales go to [`Desk`] (`desk`), or to [`Shop`].
fn key_of(id: &str, desk: bool) -> Keys {
    let prefix = prefix_of(id);
    if prefix.ends_with("~desk") == desk { Keys::one(prefix) } else { Keys::none() }
}

impl ViewOf<Till> for Shop {
    fn keys(e: &Envelope<Tilled>) -> Keys {
        key_of(&e.stream.id, false)
    }

    fn evolve(sales: &mut Sales, e: &Envelope<Tilled>) {
        sales.add(&e.event);
    }
}

/// [`Shop`], unsplit.
pub struct Desk;

impl View for Desk {
    const NAME: &'static str = "Desk";
    type State = Sales;

    fn initial(_: &str) -> Sales {
        Sales::default()
    }
}

impl ViewOf<Till> for Desk {
    fn keys(e: &Envelope<Tilled>) -> Keys {
        key_of(&e.stream.id, true)
    }

    fn evolve(sales: &mut Sales, e: &Envelope<Tilled>) {
        sales.add(&e.event);
    }
}

impl Combine for Shop {
    fn combine(_: &str, parts: &[Sales]) -> Sales {
        let mut all = Sales::default();
        for part in parts {
            all.taken.sales = all.taken.sales.saturating_add(part.taken.sales);
            all.taken.total = all.taken.total.saturating_add(part.taken.total);
            for (buyer, amount) in &part.buyers {
                let spent = all.buyers.entry(buyer.clone()).or_default();
                *spent = spent.saturating_add(*amount);
            }
        }
        all
    }
}

/// The recorder's stream of what [`Drawer`] keeps of till `id`: an entry a removed sale, by its
/// position.
pub fn kept_of(id: &str) -> StreamId {
    StreamId::new("Till~kept", id)
}

/// The recorder's stream of what [`Drawer`] was recalled for till `id`: an entry a rewrite, its
/// `seq` the position it goes through.
pub fn recalled_of(id: &str) -> StreamId {
    StreamId::new("Till~recalled", id)
}

/// Keeps what [`CashUp`] removes at the recorder, each sale once by its position. A delete drops
/// what it kept of the till.
pub struct Drawer<F>(pub F);

impl<F: Fetch> Drawer<F> {
    async fn post(&self, body: &Json) -> Result<(), KeepError> {
        let request =
            HttpRequest { url: RECORDER_URL.into(), headers: Vec::new(), body: body.to_string() };
        match self.0.post(request).await?.status {
            200..=299 => Ok(()),
            status => Err(format!("the recorder answered {status}").into()),
        }
    }
}

fn kept_key(stream: &StreamId, seq: u64) -> String {
    format!("{}/{stream}/{seq}", CashUp::NAME)
}

impl<F: Fetch> Keeper<CashUp> for Drawer<F> {
    async fn keep(&self, page: &Removed<'_, Till>) -> Result<(), KeepError> {
        let kept = kept_of(&page.stream().id).to_string();
        let entries: Vec<Json> = page
            .stored()
            .iter()
            .map(|event| {
                let key = kept_key(page.stream(), event.seq);
                json!({ "key": key, "stream": kept, "seq": event.seq })
            })
            .collect();
        self.post(&json!({ "entries": entries })).await
    }

    async fn recall(&self, recall: &Recall<'_>) -> Result<(), KeepError> {
        let key = format!("{}/{}/recall/{}", CashUp::NAME, recall.stream, recall.rewrite);
        let recalled = recalled_of(&recall.stream.id).to_string();
        let entry = json!({ "key": key, "stream": recalled, "seq": recall.through });
        let dropped: Vec<Json> = match recall.what {
            Recalled::Delete => (1..=recall.through)
                .map(|seq| json!({ "key": kept_key(recall.stream, seq), "new": null }))
                .collect(),
            Recalled::Rewrite { .. } => Vec::new(),
        };
        self.post(&json!({ "entries": [entry], "rewrites": dropped })).await
    }
}
