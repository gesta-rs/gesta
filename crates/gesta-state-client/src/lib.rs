//! Native client for the `gesta-state` protocol. Register [`UrlStore`] with
//! [`gesta_iac::Runner::backend`] to open explicit URLs and run `state list`.
//! Named backends can discover an endpoint and pass it to [`open_url`].

#![cfg_attr(
    not(test),
    deny(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)
)]

use gesta_iac::secrets::Secrets;
use gesta_iac::{
    BoxFuture, DynStore, Error, StageAddress, StoreBackend, StoreChoice, StoreError, StoreOpener,
};
use gesta_state::PROTOCOL;
use gesta_state::wire::Summary;

pub mod registry;
mod state;
pub use state::{Connect, DEFAULT_TTL, DurableStateStore, HttpTransport, StateTransport};

/// The stage secret used to authenticate requests after the protocol probe.
pub const STATE_TOKEN: &str = "GESTA_STATE_TOKEN";

/// A backend for explicit state service URLs. URL parsing and transport restrictions
/// belong to the engine's [`StoreChoice`].
pub struct UrlStore;

impl UrlStore {
    async fn store(choice: &StoreChoice, secrets: &Secrets) -> Result<DurableStateStore, Error> {
        let StoreChoice::Url(url) = choice else {
            return Err(Error::Choice("expected a state service URL".into()));
        };
        open_url(url, secrets, choice).await
    }
}

impl StoreOpener for UrlStore {
    fn open<'a>(
        &'a self,
        choice: &'a StoreChoice,
        secrets: &'a Secrets,
    ) -> BoxFuture<'a, Result<Box<dyn DynStore>, Error>> {
        Box::pin(
            async move { Ok(Box::new(Self::store(choice, secrets).await?) as Box<dyn DynStore>) },
        )
    }
}

impl StoreBackend for UrlStore {
    fn scheme(&self) -> &'static str {
        "url"
    }

    fn validate(&self, choice: &StoreChoice) -> Result<(), String> {
        match choice {
            StoreChoice::Url(_) => Ok(()),
            _ => Err("expected a state service URL".into()),
        }
    }

    fn commands(&self) -> &'static [&'static str] {
        &["list"]
    }

    fn command<'a>(
        &'a self,
        choice: &'a StoreChoice,
        secrets: &'a Secrets,
        args: &'a [String],
    ) -> BoxFuture<'a, Result<(), String>> {
        Box::pin(async move {
            if !matches!(args, [command] if command == "list") {
                return Err(
                    "usage: <program> state list [--state URL] [--stage STAGE] [--color WHEN]"
                        .into(),
                );
            }
            let store = Self::store(choice, secrets).await.map_err(|e| e.to_string())?;
            list(&store).await
        })
    }
}

/// Open a resolved endpoint with the stage's [`STATE_TOKEN`] and check its protocol.
pub async fn open_url(
    url: &str,
    secrets: &Secrets,
    choice: &StoreChoice,
) -> Result<DurableStateStore, Error> {
    let token = secrets.secret(STATE_TOKEN)?.reveal()?;
    let store = DurableStateStore::http(url, token);
    probe(&store, choice).await?;
    Ok(store)
}

/// Check the service's public version endpoint before sending authenticated requests.
/// A missing service is a choice error so a named backend can explain how to deploy it.
pub async fn probe(store: &DurableStateStore, choice: &StoreChoice) -> Result<(), Error> {
    match store.version().await? {
        Some(PROTOCOL) => Ok(()),
        Some(theirs) => Err(StoreError::Protocol { ours: PROTOCOL, theirs: Some(theirs) }.into()),
        None => Err(Error::Choice(match choice {
            StoreChoice::Url(_) => "no state service answers at the selected URL".into(),
            _ => "no state service answers at the selected endpoint".into(),
        })),
    }
}

/// Every stage the store has seen, in name order, with what each holds.
pub async fn stage_summaries(
    store: &DurableStateStore,
) -> Result<Vec<(StageAddress, Summary)>, StoreError> {
    let mut summaries = Vec::new();
    let mut after = None;
    loop {
        let (stages, next) = store.stages(after.as_deref(), 1_000).await?;
        for stage in stages {
            let summary = store.summary(&stage).await?;
            summaries.push((stage, summary));
        }
        match next {
            Some(next) => after = Some(next),
            None => return Ok(summaries),
        }
    }
}

/// Print `state list` only after the entire inventory has been read successfully.
pub async fn list(store: &DurableStateStore) -> Result<(), String> {
    let summaries = stage_summaries(store).await.map_err(|e| e.to_string())?;
    if summaries.is_empty() {
        println!("No stage has used this store.");
    }
    for (stage, summary) in summaries {
        let unit = if summary.rows == 1 { "row" } else { "rows" };
        let mut line = format!("{stage}: {} {unit}", summary.rows);
        if let Some(holder) = summary.holder {
            line.push_str(&format!(", locked by {holder}"));
        }
        if let Some(to) = summary.moved {
            line.push_str(&format!(", moved to {to}"));
        }
        println!("{line}");
    }
    Ok(())
}
