use std::{env, net::SocketAddr};

use opentelemetry::KeyValue;
use opentelemetry_sdk::{Resource, trace::Sampler};

pub(super) struct Config {
    pub endpoint: String,
    pub resource: Resource,
    pub sampler: Sampler,
    pub rate: f64,
}

fn setting(key: &str) -> Result<Option<String>, String> {
    env::var_os(key)
        .map(|value| value.into_string().map_err(|_| format!("invalid {key}")))
        .transpose()
}

pub(super) fn read() -> Result<Option<Config>, String> {
    match setting("BANK_TELEMETRY")?.as_deref() {
        None | Some("0") => return Ok(None),
        Some("1") => {}
        _ => return Err("BANK_TELEMETRY must be 0 or 1".into()),
    }
    if env::var_os("GESTA_ROW_LOG").is_some() {
        return Err("disable GESTA_ROW_LOG before enabling export".into());
    }
    if let Some(value) = setting("OTEL_SDK_DISABLED")?
        && !value.eq_ignore_ascii_case("false")
    {
        return Err("unset OTEL_SDK_DISABLED before enabling export".into());
    }
    // This example accepts one local collector, not independent per-signal routes,
    // credentials or transport overrides inherited from another application.
    for (key, _) in env::vars_os() {
        if let Some(name) = key.to_str()
            && name.starts_with("OTEL_EXPORTER_OTLP_")
            && !matches!(name, "OTEL_EXPORTER_OTLP_ENDPOINT" | "OTEL_EXPORTER_OTLP_PROTOCOL")
        {
            return Err(
                "unsupported OTLP override: configure only the local endpoint and protocol".into(),
            );
        }
    }
    if setting("OTEL_EXPORTER_OTLP_PROTOCOL")?.is_some_and(|p| p != "http/protobuf") {
        return Err("OTEL_EXPORTER_OTLP_PROTOCOL must be http/protobuf".into());
    }
    let endpoint = endpoint(&setting("OTEL_EXPORTER_OTLP_ENDPOINT")?.unwrap_or_default())?;
    let service = setting("OTEL_SERVICE_NAME")?.unwrap_or_default();
    let resource = resource(service, setting("OTEL_RESOURCE_ATTRIBUTES")?.as_deref())?;
    let (sampler, rate) = sampler(
        setting("OTEL_TRACES_SAMPLER")?.as_deref(),
        setting("OTEL_TRACES_SAMPLER_ARG")?.as_deref(),
    )?;
    Ok(Some(Config { endpoint, resource, sampler, rate }))
}

fn endpoint(value: &str) -> Result<String, String> {
    let addr = value
        .strip_prefix("http://")
        .and_then(|s| s.strip_suffix('/').unwrap_or(s).parse::<SocketAddr>().ok())
        .filter(|addr| addr.ip().is_loopback() && addr.port() != 0)
        .ok_or("OTEL_EXPORTER_OTLP_ENDPOINT must be http://<loopback IP>:<port>")?;
    Ok(format!("http://{addr}"))
}

fn label(value: &str) -> bool {
    (1..=128).contains(&value.len())
        && value.bytes().all(|b| b.is_ascii_alphanumeric() || b"._-+".contains(&b))
}

fn resource(service: String, attributes: Option<&str>) -> Result<Resource, String> {
    if !label(&service) {
        return Err("set OTEL_SERVICE_NAME to a short service name".into());
    }
    let mut environment = None;
    let mut version = None;
    if let Some(attributes) = attributes {
        for pair in attributes.split(',') {
            match pair.trim().split_once('=') {
                Some(("deployment.environment.name", v)) if label(v) && environment.is_none() => {
                    environment = Some(v);
                }
                Some(("service.version", v)) if label(v) && version.is_none() => version = Some(v),
                _ => return Err("invalid or unsupported OTEL_RESOURCE_ATTRIBUTES".into()),
            }
        }
    }
    Ok(Resource::builder_empty()
        .with_service_name(service)
        .with_attributes([
            KeyValue::new(
                "service.version",
                version.unwrap_or(env!("CARGO_PKG_VERSION")).to_owned(),
            ),
            KeyValue::new("deployment.environment.name", environment.unwrap_or("local").to_owned()),
        ])
        .build())
}

fn sampler(name: Option<&str>, arg: Option<&str>) -> Result<(Sampler, f64), String> {
    let name = name.unwrap_or("parentbased_traceidratio");
    let (root, rate) = match name.strip_prefix("parentbased_").unwrap_or(name) {
        "always_on" if arg.is_none() => (Sampler::AlwaysOn, 1.0),
        "always_off" if arg.is_none() => (Sampler::AlwaysOff, 0.0),
        "traceidratio" => {
            let rate = arg
                .unwrap_or("0.01")
                .parse::<f64>()
                .ok()
                .filter(|rate| (0.0..=1.0).contains(rate))
                .ok_or("OTEL_TRACES_SAMPLER_ARG must be a probability")?;
            (Sampler::TraceIdRatioBased(rate), rate)
        }
        _ => return Err("invalid OTEL_TRACES_SAMPLER or OTEL_TRACES_SAMPLER_ARG".into()),
    };
    let sampler =
        if name.starts_with("parentbased_") { Sampler::ParentBased(Box::new(root)) } else { root };
    Ok((sampler, rate))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn collector_is_an_explicit_loopback_origin() {
        for invalid in [
            "http://localhost:4318",
            "http://192.0.2.1:4318",
            "http://127.0.0.1:4318/v1/logs",
            "http://127.0.0.1:4318?query",
            "http://user@127.0.0.1:4318",
            "http://127.0.0.1:0",
        ] {
            assert!(endpoint(invalid).is_err());
        }
        assert_eq!(endpoint("http://[::1]:4318/").unwrap(), "http://[::1]:4318");
    }

    #[test]
    fn invalid_sampling_does_not_fall_back_to_full_export() {
        assert_eq!(sampler(None, None).unwrap().1, 0.01);
        for invalid in ["NaN", "inf", "-1", "1.01", ""] {
            assert!(sampler(Some("traceidratio"), Some(invalid)).is_err());
        }
        assert!(sampler(Some("unknown"), None).is_err());
    }
}
