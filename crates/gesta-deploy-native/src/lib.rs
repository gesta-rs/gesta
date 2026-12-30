//! Check and activate a single-node Gesta deployment. [`Application::open`] returns a recovered
//! host. Start its scheduler and supervise it together with the listeners on a Tokio `LocalSet`.
#![cfg_attr(
    not(test),
    deny(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)
)]

mod control;
mod deployment;
#[cfg(test)]
mod tests;

use std::{net::SocketAddr, path::Path, rc::Rc, sync::Arc};

use gesta_core::{BindingKind, Manifest, Model};
use gesta_deploy::requirements::{self, Capability, TOKEN_KEY, TOKEN_OLDER};
use gesta_host::{
    Limits, TokenKeys,
    handlers::Handlers,
    vault::{Entropy, RootKey, Roots, Unlocked},
    watch::MAX_AGE_RANGE,
};
use gesta_native::{Config, Native, Stage, resources::Plan};
use zeroize::Zeroizing;

pub use control::{admin, control};
use deployment::{Deployment, Ring};

/// The exact model, implementations, resources and settings the application will serve.
pub struct Application {
    model: Arc<Model>,
    handlers: Handlers,
    resources: Plan,
    secrets: Vec<(String, Zeroizing<String>)>,
    listeners: Vec<SocketAddr>,
    limits: Limits,
    read_wait: u64,
    watch_age: Option<u64>,
    #[cfg(feature = "telemetry")]
    meter: Option<opentelemetry::metrics::Meter>,
}

impl Application {
    pub fn new(model: Arc<Model>, handlers: Handlers, resources: Plan) -> Self {
        Self {
            model,
            handlers,
            resources,
            secrets: Vec::new(),
            listeners: Vec::new(),
            limits: Limits::default(),
            read_wait: 5_000,
            watch_age: None,
            #[cfg(feature = "telemetry")]
            meter: None,
        }
    }

    /// Bind a direct secret. Supply `GESTA_TOKEN_KEY` and optionally a comma-separated
    /// `GESTA_TOKEN_OLDER`. Bind roots under the names in the model's vault declaration.
    pub fn secret(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.secrets.push((name.into(), Zeroizing::new(value.into())));
        self
    }

    /// Check each planned listener, including any application-owned recorder.
    pub fn listen(mut self, addr: SocketAddr) -> Self {
        self.listeners.push(addr);
        self
    }

    pub fn limits(mut self, limits: Limits) -> Self {
        self.limits = limits;
        self
    }

    /// Maximum causal read wait in milliseconds.
    pub fn read_wait(mut self, ms: u64) -> Self {
        self.read_wait = ms;
        self
    }

    /// Maximum watch age in milliseconds, overriding the age in the supplied limits.
    pub fn watch_age(mut self, ms: u64) -> Self {
        self.watch_age = Some(ms);
        self
    }

    /// Record metrics through the application's meter. `open` captures the tracing dispatch,
    /// not the current span. Closing this stage never shuts down the application's SDK.
    #[cfg(feature = "telemetry")]
    pub fn with_meter(mut self, meter: opentelemetry::metrics::Meter) -> Self {
        self.meter = Some(meter);
        self
    }

    /// Check declarations and resolved values without creating a stage or binding a listener.
    pub fn check(&self) -> Result<(), String> {
        self.resolve().map(drop)
    }

    /// Lock the directory, recover any interrupted provisioning of this plan and activate
    /// it only after the host has opened its files and recovered the wake index.
    pub fn open(self, dir: &Path) -> Result<Native, String> {
        let Resolved { manifest, tokens, signing, vault, limits, identities } = self.resolve()?;
        let stage = Stage::lock(dir, &self.model).map_err(message)?;
        let plan = Deployment::prepare(
            &stage,
            &self.model,
            manifest,
            identities,
            signing,
            vault.as_deref(),
        )?;
        gesta_native::barrier("deploy-pending");
        let resources = self.resources.open(&stage).map_err(message)?;
        gesta_native::barrier("deploy-provisioned");
        let config = Config {
            model: self.model,
            tokens,
            vault,
            limits,
            read_wait: self.read_wait,
            watch_age: limits.watch_max_age,
            handlers: self.handlers,
            resources,
        };
        #[cfg(feature = "telemetry")]
        let host = match self.meter {
            Some(meter) => stage.open_with_meter(config, meter),
            None => stage.open(config),
        };
        #[cfg(not(feature = "telemetry"))]
        let host = stage.open(config);
        let host = host.map_err(message)?;
        plan.activate(&host)?;
        Ok(host)
    }

    fn resolve(&self) -> Result<Resolved, String> {
        let manifest = self.model.manifest();
        let resources = self.resources.declarations();
        let identities = self.resources.identity();
        let extras = identities
            .as_object()
            .into_iter()
            .flat_map(|m| m.keys())
            .filter(|name| !resources.iter().any(|(resource, _)| resource == *name))
            .map(|name| (name.as_str(), Capability::Other));
        let supplied = resources
            .iter()
            .map(|(name, kind)| (name.as_str(), Capability::Direct(*kind)))
            .chain(extras)
            .chain(
                self.secrets
                    .iter()
                    .map(|(name, _)| (name.as_str(), Capability::Direct(BindingKind::Secret))),
            );
        let issues = requirements::validate(
            &manifest,
            supplied,
            [
                manifest.binding.as_str(),
                "GESTA_ADMIN",
                "GESTA_VAULT_NAMESPACE",
                "GESTA_VAULT_FRESH",
            ],
        );
        if !issues.is_empty() {
            return Err(issues
                .iter()
                .map(|issue| {
                    let mut text = format!("{}: {:?}", issue.name, issue.problem);
                    if let Some(kind) = issue.expected {
                        text.push_str(&format!(", expected {kind}"));
                    }
                    if !issue.used_by.is_empty() {
                        text.push_str(&format!(" (used by {})", issue.used_by.join(", ")));
                    }
                    text
                })
                .collect::<Vec<_>>()
                .join("; "));
        }
        self.resources.validate().map_err(message)?;
        self.handlers.check(&self.model)?;
        let mut seen = std::collections::BTreeSet::new();
        for addr in &self.listeners {
            if !addr.ip().is_loopback() {
                return Err("native listeners must use loopback".into());
            }
            if addr.port() != 0 && !seen.insert(addr) {
                return Err(format!("duplicate listener {addr}"));
            }
        }
        let mut limits = self.limits;
        if let Some(ms) = self.watch_age {
            limits.watch_max_age = ms;
        }
        check_limits(&limits, self.read_wait)?;
        for (name, value) in &self.secrets {
            if value.trim().is_empty() {
                return Err(format!("empty secret {name}"));
            }
        }
        let find =
            |name: &str| self.secrets.iter().find(|(n, _)| n == name).map(|(_, v)| v.as_str());
        let active = find(TOKEN_KEY).ok_or("missing signing key")?;
        let older: Vec<_> = find(TOKEN_OLDER).into_iter().flat_map(|s| s.split(',')).collect();
        let tokens = TokenKeys::new(active, &older).map_err(message)?;
        // Compare key material using the same fingerprint for both roles. In particular a
        // padded vault spelling of an unpadded signing key must still compare equal.
        let id = |text: &str| RootKey::parse(text).map(|key| key.id().to_owned()).map_err(message);
        let signing = Ring {
            active: id(active)?,
            older: older.into_iter().map(id).collect::<Result<_, _>>()?,
        };
        let vault = if let Some(names) = &manifest.vault {
            let mut roots = std::collections::BTreeSet::new();
            let mut parse = |name: &str| {
                let root =
                    RootKey::parse(find(name).ok_or("missing vault secret")?).map_err(message)?;
                if signing.contains(root.id()) {
                    return Err("signing and vault keys must be independent".to_owned());
                }
                if !roots.insert(root.id().to_owned()) {
                    return Err("duplicate vault root".into());
                }
                Ok(root)
            };
            let active = parse(&names.root)?;
            let older = names.older.iter().map(|name| parse(name)).collect::<Result<_, _>>()?;
            Some(Rc::new(Unlocked::new(Roots::new(active, older), Box::new(OsEntropy))))
        } else {
            None
        };
        Ok(Resolved { manifest, tokens, signing, vault, limits, identities })
    }
}

struct Resolved {
    identities: serde_json::Value,
    manifest: Manifest,
    tokens: TokenKeys,
    signing: Ring,
    vault: Option<Rc<Unlocked>>,
    limits: Limits,
}

struct OsEntropy;

impl Entropy for OsEntropy {
    fn fill(&self, _: &str, out: &mut [u8]) -> Result<(), String> {
        getrandom::fill(out).map_err(message)
    }
}

fn message(error: impl std::fmt::Display) -> String {
    error.to_string()
}

fn check_limits(l: &Limits, wait: u64) -> Result<(), String> {
    let pages = [
        l.lanes,
        l.rows_per_lane,
        l.max_value_bytes,
        l.max_message_bytes,
        l.lane_bytes,
        l.segment_bytes,
        l.refold_pages,
        l.discover_rows,
        l.feed_page,
        l.merge_rows,
        l.max_subjects,
        l.max_participants,
        l.watch_max_sockets,
        l.watch_page_rows,
        l.watch_page_bytes,
    ];
    if pages.contains(&0)
        || [
            l.segment_rows,
            l.compact_rows,
            l.storage_budget,
            l.max_commit_bytes,
            l.hold_timeout,
            l.base_backoff,
        ]
        .contains(&0)
        || [l.max_attempts, l.breaker_dead, l.decide_attempts].contains(&0)
        || l.max_backoff < l.base_backoff
        || !MAX_AGE_RANGE.contains(&l.watch_max_age)
        || wait > 86_400_000
        || l.directory != Limits::default().directory
    {
        return Err("invalid native limits: use positive batch sizes and retry limits, the standard directory shape, watch age 1s to 24h and read wait at most 24h".into());
    }
    Ok(())
}
