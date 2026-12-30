//! The Worker owns observability. A version's metadata is not evidence of its settings.

use std::collections::BTreeSet;

use gesta_iac::{Detail, ProviderError};
use serde::{Deserialize, Serialize, Serializer};
use serde_json::{Number, Value as Json, json};

use super::{WorkerScript, WorkerScriptAttrs};
use crate::api::set;

/// Workers Logs settings. Omitted fields are unmanaged.
pub type WorkerLogs = WorkerSignal<true>;
/// Workers Traces settings. Omitted fields are unmanaged.
pub type WorkerTraces = WorkerSignal<false>;

/// One signal declaration. Use [`WorkerLogs`] or [`WorkerTraces`].
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct WorkerSignal<const LOGS: bool> {
    pub enabled: bool,
    #[serde(default, skip_serializing_if = "Option::is_none", serialize_with = "serialize_rate")]
    pub head_sampling_rate: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub persist: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub destinations: Option<BTreeSet<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    invocation_logs: Option<bool>,
}

// JSON otherwise turns non-finite numbers into null, relinquishing ownership before preflight.
fn serialize_rate<S: Serializer>(rate: &Option<f64>, serializer: S) -> Result<S::Ok, S::Error> {
    if rate.is_some_and(|r| !r.is_finite()) {
        return Err(serde::ser::Error::custom("Worker sampling rate must be finite"));
    }
    rate.serialize(serializer)
}

impl<const LOGS: bool> WorkerSignal<LOGS> {
    /// Manage just the switch. Disabling does not clear destinations.
    pub fn new(enabled: bool) -> Self {
        Self {
            enabled,
            head_sampling_rate: None,
            persist: None,
            destinations: None,
            invocation_logs: None,
        }
    }

    /// Fraction of invocations to sample, from zero through one.
    #[must_use]
    pub fn sampling_rate(mut self, rate: f64) -> Self {
        self.head_sampling_rate = Some(rate);
        self
    }

    /// Whether Cloudflare keeps a copy.
    #[must_use]
    pub fn persist(mut self, persist: bool) -> Self {
        self.persist = Some(persist);
        self
    }

    /// Replace the whole list of account destination names. An empty list clears it.
    #[must_use]
    pub fn destinations(mut self, names: impl IntoIterator<Item = impl Into<String>>) -> Self {
        self.destinations = Some(names.into_iter().map(Into::into).collect());
        self
    }

    fn validate(&self, parent: bool, name: &str) -> Result<(), String> {
        if !parent && self.enabled {
            return Err(format!("Worker {name} requires observability enabled"));
        }
        if self.head_sampling_rate.is_some_and(|rate| !(0.0..=1.0).contains(&rate)) {
            return Err(format!("Worker {name} sampling rate must be between 0 and 1"));
        }
        if !LOGS && self.invocation_logs.is_some() {
            return Err("Worker traces do not support invocation logs".into());
        }
        if self.destinations.iter().flatten().any(|d| !valid_name(d)) {
            return Err(format!("Worker {name} destinations must be account destination names"));
        }
        Ok(())
    }
}

impl WorkerLogs {
    /// Include the platform's record of each invocation.
    #[must_use]
    pub fn invocation_logs(mut self, enabled: bool) -> Self {
        self.invocation_logs = Some(enabled);
        self
    }
}

fn valid_name(name: &str) -> bool {
    !name.is_empty() && name.bytes().all(|c| c.is_ascii_alphanumeric() || b"-_.".contains(&c))
}

/// A normalized observation. State records only fields the declaration manages.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct WorkerSignalAttrs {
    pub enabled: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub head_sampling_rate: Option<Number>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub persist: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub destinations: Option<BTreeSet<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub invocation_logs: Option<bool>,
}

impl WorkerSignalAttrs {
    fn managed<const LOGS: bool>(&self, declaration: &WorkerSignal<LOGS>) -> Self {
        Self {
            enabled: self.enabled,
            head_sampling_rate: declaration.head_sampling_rate.and(self.head_sampling_rate.clone()),
            persist: declaration.persist.and(self.persist),
            destinations: declaration.destinations.as_ref().and_then(|_| self.destinations.clone()),
            invocation_logs: declaration.invocation_logs.and(self.invocation_logs),
        }
    }
}

/// Worker-level evidence for a guard. `None` on a required companion field means unreadable.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct WorkerSettings {
    pub enabled: bool,
    pub logs: WorkerSignalAttrs,
    pub traces: WorkerSignalAttrs,
    pub issues: bool,
    pub logpush: Option<bool>,
    pub tail_consumers: Option<bool>,
}

fn flag(value: &Json, key: &str, default: bool) -> Option<bool> {
    value.get(key).map_or(Some(default), Json::as_bool)
}

fn rate(value: &Json, default: f64) -> Option<f64> {
    value
        .get("head_sampling_rate")
        .map_or(Some(default), Json::as_f64)
        .filter(|r| (0.0..=1.0).contains(r))
}

fn signal(value: &Json, logs: bool, enabled: bool, sampling: f64) -> Option<WorkerSignalAttrs> {
    let field = value.get(if logs { "logs" } else { "traces" });
    if field.is_some_and(|v| !v.is_object()) {
        return None;
    }
    let field = field.unwrap_or(&Json::Null);
    let mut destinations = BTreeSet::new();
    if let Some(names) = field.get("destinations") {
        for name in names.as_array()? {
            let name = name.as_str().filter(|name| valid_name(name))?;
            destinations.insert(name.to_owned());
        }
    }
    Some(WorkerSignalAttrs {
        enabled: flag(field, "enabled", enabled)?,
        head_sampling_rate: Number::from_f64(rate(field, sampling)?),
        persist: Some(flag(field, "persist", true)?),
        destinations: Some(destinations),
        invocation_logs: if logs { Some(flag(field, "invocation_logs", true)?) } else { None },
    })
}

impl WorkerSettings {
    pub(super) fn read(worker: &Json) -> Result<Self, ProviderError> {
        let value = worker.get("observability").filter(|v| v.is_object()).ok_or_else(incomplete)?;
        let enabled = flag(value, "enabled", false).ok_or_else(incomplete)?;
        let sampling = rate(value, 1.0).ok_or_else(incomplete)?;
        let issues = match value.get("issues") {
            Some(v) if v.is_object() => flag(v, "enabled", false).ok_or_else(incomplete)?,
            None | Some(Json::Null) => false,
            _ => return Err(incomplete()),
        };
        // The legacy switch and sampling rate are shorthand for logs, never for traces.
        Ok(Self {
            enabled,
            logs: signal(value, true, enabled, sampling).ok_or_else(incomplete)?,
            traces: signal(value, false, false, 1.0).ok_or_else(incomplete)?,
            issues,
            logpush: worker.get("logpush").and_then(Json::as_bool),
            tail_consumers: worker
                .get("tail_consumers")
                .and_then(Json::as_array)
                .map(|v| !v.is_empty()),
        })
    }

    pub(super) fn managed(
        &self,
        script: &WorkerScript,
    ) -> (Option<WorkerSignalAttrs>, Option<WorkerSignalAttrs>) {
        (
            script.logs.as_ref().map(|s| self.logs.managed(s)),
            script.traces.as_ref().map(|s| self.traces.managed(s)),
        )
    }
}

fn incomplete() -> ProviderError {
    ProviderError::new(
        "missing or malformed Worker observability settings; verify logs and traces before deploying",
    )
}

impl WorkerScript {
    pub(super) fn validate_signals(&self) -> Result<(), String> {
        if let Some(logs) = &self.logs {
            logs.validate(self.observability, "logs")?;
        }
        if let Some(traces) = &self.traces {
            traces.validate(self.observability, "traces")?;
        }
        Ok(())
    }

    pub(super) fn settings(&self, raw: &mut Json) -> Result<(), ProviderError> {
        set(raw, "enabled", self.observability.into());
        if let Some(logs) = &self.logs {
            merge(raw, "logs", logs)?;
        }
        if let Some(traces) = &self.traces {
            merge(raw, "traces", traces)?;
        }
        Ok(())
    }

    pub(super) fn effective(
        &self,
        worker: &mut Json,
        observed: &WorkerSettings,
    ) -> Result<WorkerSettings, ProviderError> {
        self.settings(worker.get_mut("observability").ok_or_else(incomplete)?)?;
        let next = WorkerSettings::read(worker)?;
        for (name, before, after, owned) in [
            (
                "logs",
                &observed.logs,
                &next.logs,
                self.logs.as_ref().is_some_and(|s| s.destinations.is_some()),
            ),
            (
                "traces",
                &observed.traces,
                &next.traces,
                self.traces.as_ref().is_some_and(|s| s.destinations.is_some()),
            ),
        ] {
            let sampled = |s: &WorkerSignalAttrs| {
                s.head_sampling_rate.as_ref().and_then(Number::as_f64) != Some(0.0)
            };
            let starting = !before.enabled
                || (!sampled(before) && sampled(after))
                || (before.invocation_logs == Some(false) && after.invocation_logs == Some(true));
            if !owned
                && starting
                && after.enabled
                && after.destinations.as_ref().is_some_and(|d| !d.is_empty())
            {
                return Err(ProviderError::new(format!(
                    "declare Worker {name} destinations explicitly before enabling export"
                )));
            }
        }
        Ok(next)
    }

    pub(super) fn signal_details(
        &self,
        attrs: Option<&WorkerScriptAttrs>,
        details: &mut Vec<Detail>,
    ) {
        for (name, wanted, before) in [
            (
                "logs",
                self.logs.as_ref().and_then(|s| s.destinations.as_ref()),
                attrs.and_then(|a| a.logs.as_ref()),
            ),
            (
                "traces",
                self.traces.as_ref().and_then(|s| s.destinations.as_ref()),
                attrs.and_then(|a| a.traces.as_ref()),
            ),
        ] {
            let Some(wanted) = wanted else { continue };
            let previous = before.and_then(|s| s.destinations.as_ref());
            if let Some(previous) = previous {
                for removed in previous.difference(wanted) {
                    details
                        .push(Detail::new(format!("Worker {name}: remove destination {removed}")));
                }
            } else {
                details.push(Detail::new(format!("Worker {name}: replace the whole destination list; remove any unlisted destinations")));
            }
            for added in wanted.iter().filter(|d| previous.is_none_or(|p| !p.contains(*d))) {
                details.push(Detail::new(format!("Worker {name}: add destination {added}")));
            }
        }
    }
}

fn merge(raw: &mut Json, key: &str, declaration: &impl Serialize) -> Result<(), ProviderError> {
    let fields =
        raw.as_object_mut().ok_or_else(incomplete)?.entry(key).or_insert_with(|| json!({}));
    let Json::Object(values) = serde_json::to_value(declaration).map_err(|_| incomplete())? else {
        return Err(incomplete());
    };
    fields.as_object_mut().ok_or_else(incomplete)?.extend(values);
    Ok(())
}
