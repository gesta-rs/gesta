//! The account's zones: the domains a [`Route`](crate::Route) or a
//! [`CustomDomain`](crate::CustomDomain) lives in. A zone is found by its name; its id never
//! appears in a message.

use gesta_iac::ProviderError;
use serde_json::Value as Json;

use crate::api::{Api, ApiError, Request};

/// The most zones a page of the listing holds.
const ZONES_PER_PAGE: u32 = 50;

/// A zone of the account.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Zone {
    pub id: String,
    /// The domain, lowercase: `example.com`.
    pub name: String,
}

impl Api {
    /// The account's zones, as the token can read them (it needs Zone Read). Listed once per
    /// `Api`, since a run asks for every route and custom domain it declares.
    pub async fn zones(&self) -> Result<Vec<Zone>, ApiError> {
        if let Some(zones) = self.listed_zones().borrow().clone() {
            return Ok(zones);
        }
        let request = Request::get("/zones").query("per_page", ZONES_PER_PAGE).zoned();
        let text = |zone: &Json, key: &str| {
            zone.get(key).and_then(Json::as_str).filter(|s| !s.is_empty()).map(str::to_owned)
        };
        let zones: Vec<Zone> = self
            .list(&request)
            .await?
            .iter()
            .filter_map(|zone| {
                Some(Zone { id: text(zone, "id")?, name: text(zone, "name")?.to_ascii_lowercase() })
            })
            .collect();
        *self.listed_zones().borrow_mut() = Some(zones.clone());
        Ok(zones)
    }

    /// The zone `host` is in ([`pick`]).
    pub(crate) async fn zone_for(
        &self,
        host: &str,
        pinned: Option<&str>,
    ) -> Result<Zone, ProviderError> {
        let zones = self.zones().await?;
        pick(&zones, host, pinned).cloned().map_err(ProviderError::new)
    }
}

/// The zone named `pinned`, or else the zone `host` is in: the one whose name is `host`, or the
/// longest one `host` ends with at a `.`. A leading `*` or `*.` of `host` (a route's wildcard)
/// is left out first. The error names no zone the caller did not.
pub(crate) fn pick<'a>(
    zones: &'a [Zone],
    host: &str,
    pinned: Option<&str>,
) -> Result<&'a Zone, String> {
    if let Some(name) = pinned {
        let name = name.to_ascii_lowercase();
        return zones.iter().find(|zone| zone.name == name).ok_or_else(|| {
            format!("no zone {name} on this account, or the token cannot read it (Zone Read)")
        });
    }
    let host = host.to_ascii_lowercase();
    let bare = host.strip_prefix("*.").or_else(|| host.strip_prefix('*')).unwrap_or(&host);
    zones
        .iter()
        .filter(|zone| holds(&zone.name, bare))
        .max_by_key(|zone| zone.name.len())
        .ok_or_else(|| {
            format!("no zone on this account holds {bare}, or the token cannot read it (Zone Read)")
        })
}

/// Whether `host` is `zone` or a name under it.
pub(crate) fn holds(zone: &str, host: &str) -> bool {
    host == zone || host.strip_suffix(zone).is_some_and(|head| head.ends_with('.'))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn zones(names: &[&str]) -> Vec<Zone> {
        names
            .iter()
            .map(|name| Zone { id: format!("id-{name}"), name: (*name).to_owned() })
            .collect()
    }

    #[test]
    fn a_host_is_in_the_zone_it_names_or_ends_with_at_a_dot() {
        let all = zones(&["example.com", "example.org"]);
        let named = |host| pick(&all, host, None).map(|zone| zone.name.as_str());
        assert_eq!(named("example.com"), Ok("example.com"));
        assert_eq!(named("api.example.com"), Ok("example.com"));
        assert_eq!(named("a.b.Example.ORG"), Ok("example.org"));
        // A name that only ends with the zone's text is another domain.
        assert!(named("notexample.com").is_err());
        assert!(named("example.com.evil.net").is_err());
        assert!(named("com").is_err());
    }

    #[test]
    fn the_longest_zone_wins_when_one_zones_name_ends_another() {
        let all = zones(&["example.com", "eu.example.com", "u.example.com"]);
        let named = |host| pick(&all, host, None).map(|zone| zone.name.as_str());
        assert_eq!(named("api.eu.example.com"), Ok("eu.example.com"));
        assert_eq!(named("eu.example.com"), Ok("eu.example.com"));
        assert_eq!(named("api.example.com"), Ok("example.com"));
        // `eu.example.com` ends with `u.example.com`, but not at a dot.
        assert_eq!(named("x.u.example.com"), Ok("u.example.com"));
    }

    #[test]
    fn a_wildcard_host_is_placed_by_what_follows_the_star() {
        let all = zones(&["example.com"]);
        let named = |host| pick(&all, host, None).map(|zone| zone.name.as_str());
        assert_eq!(named("*.example.com"), Ok("example.com"));
        assert_eq!(named("*example.com"), Ok("example.com"));
        assert_eq!(named("*.api.example.com"), Ok("example.com"));
        assert!(named("*.example.org").is_err());
    }

    #[test]
    fn a_pinned_zone_is_taken_by_name_and_a_miss_names_only_it() {
        let all = zones(&["example.com", "example.org"]);
        assert_eq!(pick(&all, "api.example.com", Some("Example.org")).unwrap().name, "example.org");
        let error = pick(&all, "api.example.com", Some("example.net")).unwrap_err();
        assert!(error.contains("no zone example.net"), "{error}");
        assert!(!error.contains("example.com") && !error.contains("example.org"), "{error}");
        // Nor does an inferred miss list the account's zones, or any id.
        let error = pick(&all, "api.example.net", None).unwrap_err();
        assert!(error.contains("api.example.net"), "{error}");
        assert!(!error.contains("example.com") && !error.contains("id-"), "{error}");
    }
}
