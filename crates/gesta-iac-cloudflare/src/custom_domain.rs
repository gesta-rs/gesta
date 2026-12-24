//! Custom domains: hostnames a Worker is the origin of.

use std::time::Duration;

use gesta_iac::{
    Cx, Diff, Evidence, Handle, Input, Listed, Nuking, Observed, Owner, Prior, Provider,
    ProviderError, Resource, Scope,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value as Json, json};

use crate::api::{Api, ApiError, Request, set};
use crate::route::{VISIBILITY_ATTEMPTS, owner_by_record, owner_by_worker, worker_not_visible};
use crate::worker::{WorkerScript, tagged_scripts};
use crate::zones::holds;

/// Workers: "domain not found".
const DOMAIN_NOT_FOUND: u32 = 100_114;
/// Workers: the hostname is attached to another Worker (or was, a moment ago).
const HOSTNAME_IN_USE: u32 = 100_116;
/// Workers: the hostname has DNS records of its own.
const DNS_RECORD_EXISTS: u32 = 100_117;
/// How often an attach waits for a hostname just detached to be free, 2 s apart.
const DETACH_ATTEMPTS: u32 = 8;

/// A custom domain: `hostname` served by a Worker. Cloudflare makes the hostname's DNS record
/// and issues its certificate.
///
/// The hostname is a zone's apex or a name under it, never a wildcard, and has no DNS record
/// of its own: for a host that has one, use a [`Route`](crate::Route). Its zone is the one
/// named with [`CustomDomain::zone`], or else the zone the hostname is in.
///
/// A new Worker moves the hostname in place. A custom domain carries no marker: one found
/// under the hostname is this stage's only if it already points at the Worker named here, and
/// taking over any other needs `--adopt`. Deleting it keeps the certificate.
///
/// ```ignore
/// let domain = stack.add("api-domain", CustomDomain::new("api.example.com", &api));
/// stack.output("url", domain.output::<String>("url"));
/// ```
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct CustomDomain {
    /// `api.example.com`: lowercase, no scheme, path or wildcard.
    pub hostname: String,
    /// The Worker's name.
    pub service: Input<String>,
    /// The zone's name, when the hostname does not say which.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub zone: Option<String>,
}

impl CustomDomain {
    pub fn new(hostname: impl Into<String>, worker: &Handle<WorkerScript>) -> Self {
        Self { hostname: hostname.into(), service: worker.output("name"), zone: None }
    }

    /// Attach the hostname in the zone named `name` (`example.com`).
    #[must_use]
    pub fn zone(mut self, name: impl Into<String>) -> Self {
        self.zone = Some(name.into());
        self
    }
}

/// A custom domain as the account reports it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CustomDomainAttrs {
    /// The attachment's id. Moving the hostname to another Worker may change it.
    pub id: String,
    pub hostname: String,
    /// The Worker's name.
    pub service: String,
    pub zone_id: String,
    pub zone_name: String,
    /// `https://{hostname}`.
    pub url: String,
}

impl Resource for CustomDomain {
    const TYPE: &'static str = "Cloudflare.CustomDomain";
    type Attrs = CustomDomainAttrs;
}

/// Attaches, moves and detaches [`CustomDomain`]s.
#[derive(Clone, Debug)]
pub struct CustomDomains {
    pub api: Api,
}

/// Why Cloudflare would refuse `hostname`, checked before any request.
pub(crate) fn check_hostname(hostname: &str) -> Result<(), String> {
    let bad = |why: &str| Err(format!("custom domain {hostname:?} {why}"));
    if hostname.is_empty() {
        return bad("names no host");
    }
    if hostname.contains("://") {
        return bad("has a scheme; give the hostname alone");
    }
    if hostname.contains(['/', '?', '#']) {
        return bad(
            "has a path; a custom domain serves the whole hostname (use a Route for a path)",
        );
    }
    if hostname.contains('*') {
        return bad("has a wildcard; a custom domain is one hostname (use a Route for a wildcard)");
    }
    if hostname.contains(char::is_whitespace) {
        return bad("has a space in it");
    }
    if hostname.chars().any(|c| c.is_ascii_uppercase()) {
        return bad("has uppercase letters; write it in lowercase, as Cloudflare stores it");
    }
    if !hostname.contains('.') || hostname.starts_with('.') || hostname.ends_with('.') {
        return bad("is not a full hostname");
    }
    Ok(())
}

fn gone(error: &ApiError) -> bool {
    error.is_not_found() || error.has_code(DOMAIN_NOT_FOUND)
}

/// The domain a get, list or attach answer describes.
fn attrs_of(json: &Json) -> Option<CustomDomainAttrs> {
    let text = |key: &str| json.get(key).and_then(Json::as_str).filter(|s| !s.is_empty());
    let hostname = text("hostname")?;
    Some(CustomDomainAttrs {
        id: text("id")?.to_owned(),
        hostname: hostname.to_owned(),
        service: text("service").unwrap_or_default().to_owned(),
        zone_id: text("zone_id").unwrap_or_default().to_owned(),
        zone_name: text("zone_name").unwrap_or_default().to_owned(),
        url: format!("https://{hostname}"),
    })
}

impl CustomDomains {
    async fn by_id(&self, id: &str) -> Result<Option<CustomDomainAttrs>, ApiError> {
        match self.api.call(&Request::get(format!("/workers/domains/{id}"))).await {
            Ok(found) => Ok(attrs_of(&found)),
            Err(e) if gone(&e) => Ok(None),
            Err(e) => Err(e),
        }
    }

    async fn by_hostname(&self, hostname: &str) -> Result<Option<CustomDomainAttrs>, ApiError> {
        let request = Request::get("/workers/domains").query("hostname", hostname);
        let found = self.api.list(&request).await?;
        Ok(found.iter().filter_map(attrs_of).find(|d| d.hostname == hostname))
    }

    /// The domain by its recorded id, else the one under the hostname.
    async fn observe(
        &self,
        props: &CustomDomain,
        attrs: Option<&CustomDomainAttrs>,
    ) -> Result<Observed<CustomDomainAttrs>, ProviderError> {
        check_hostname(&props.hostname).map_err(ProviderError::new)?;
        let named = props.service.get().ok().map(String::as_str);
        if let Some(attrs) = attrs
            && let Some(found) = self.by_id(&attrs.id).await?
            && found.hostname == props.hostname
        {
            let owner = owner_by_record(&found.service, named, &attrs.service);
            return Ok(Observed::Found { attrs: found, owner });
        }
        // Before a create, a hostname outside the account's zones fails the plan, as a route's
        // pattern does, instead of the attach.
        if attrs.is_none() {
            self.api.zone_for(&props.hostname, props.zone.as_deref()).await?;
        }
        Ok(match self.by_hostname(&props.hostname).await? {
            Some(found) => {
                let owner =
                    owner_by_worker(&found.service, named, attrs.map(|a| a.service.as_str()));
                Observed::Found { attrs: found, owner }
            }
            None => Observed::Gone,
        })
    }

    /// Attach the hostname as `body` says, waiting while the Worker is not visible yet or, when
    /// `detached` (nothing held the hostname when it was read), while Cloudflare still counts
    /// the hostname as in use after a detach.
    async fn attach(&self, body: &Json, detached: bool) -> Result<Json, ApiError> {
        let request = Request::put("/workers/domains", body.clone());
        let (mut invisible, mut in_use) = (0, 0);
        loop {
            match self.api.call(&request).await {
                Err(e) if worker_not_visible(&e) && invisible < VISIBILITY_ATTEMPTS => {
                    invisible += 1;
                }
                Err(e) if detached && e.has_code(HOSTNAME_IN_USE) && in_use < DETACH_ATTEMPTS => {
                    in_use += 1;
                }
                other => return other,
            }
            self.api.pause(Duration::from_secs(2)).await;
        }
    }
}

/// Whether what `news` declares is outside the zone named `recorded`.
fn leaves_zone(news: &CustomDomain, recorded: &str) -> bool {
    match &news.zone {
        Some(pinned) => !pinned.eq_ignore_ascii_case(recorded),
        None => !holds(recorded, &news.hostname),
    }
}

impl Provider<CustomDomain> for CustomDomains {
    const STABLE_ATTRS: &'static [&'static str] = &["hostname", "zone_id", "zone_name", "url"];
    /// Before the Worker it points at.
    const NUKE_RANK: Option<u8> = Some(0);

    /// A custom domain has no `name` for its line, so the note gives its hostname.
    async fn nuking(
        &self,
        _scope: &Scope<'_>,
        props: CustomDomain,
        attrs: &CustomDomainAttrs,
    ) -> Result<Nuking<CustomDomain>, ProviderError> {
        Ok(Nuking::delete(props).note(attrs.hostname.clone()))
    }

    /// Custom domains whose Worker is one of the stage's (by tags).
    async fn list(&self, scope: &Scope<'_>) -> Result<Vec<Listed<CustomDomain>>, ProviderError> {
        let scripts: Vec<String> = tagged_scripts(&self.api, scope)
            .await?
            .iter()
            .filter_map(|s| Some(s.get("id")?.as_str()?.to_owned()))
            .collect();
        if scripts.is_empty() {
            return Ok(Vec::new());
        }
        let domains = self.api.list(&Request::get("/workers/domains")).await?;
        Ok(domains
            .iter()
            .filter_map(attrs_of)
            .filter(|domain| scripts.contains(&domain.service))
            .map(|domain| {
                let props = CustomDomain {
                    hostname: domain.hostname.clone(),
                    service: Input::Value(domain.service.clone()),
                    zone: Some(domain.zone_name.clone()).filter(|name| !name.is_empty()),
                };
                Listed::new(props, domain, Evidence::Tags)
            })
            .collect())
    }

    /// A domain is this stage's if it points at the Worker the props name or the one state
    /// recorded, and someone else's if it points at another, also when it is found by its
    /// recorded id: Cloudflare keeps the id when a hostname moves to another Worker.
    async fn read(
        &self,
        _cx: &Cx,
        props: &CustomDomain,
        attrs: Option<&CustomDomainAttrs>,
    ) -> Result<Observed<CustomDomainAttrs>, ProviderError> {
        self.observe(props, attrs).await
    }

    /// A new Worker is an update, also while its name is not known yet. A new hostname is
    /// another domain: a replace, the new one attached first. The same hostname in another
    /// zone is detached first, since a hostname is attached once.
    fn diff(
        &self,
        news: &CustomDomain,
        olds: &CustomDomain,
        attrs: Option<&CustomDomainAttrs>,
    ) -> Diff {
        if news == olds {
            return Diff::Noop;
        }
        if news.hostname != olds.hostname {
            return Diff::Replace { delete_first: false };
        }
        let moves = match attrs {
            Some(attrs) => leaves_zone(news, &attrs.zone_name),
            None => news.zone != olds.zone,
        };
        if moves { Diff::Replace { delete_first: true } } else { Diff::Update }
    }

    async fn reconcile(
        &self,
        cx: &Cx,
        news: &CustomDomain,
        prior: Option<Prior<'_, CustomDomain>>,
    ) -> Result<CustomDomainAttrs, ProviderError> {
        check_hostname(&news.hostname).map_err(ProviderError::new)?;
        let service = news.service.get()?.clone();
        let what = format!("custom domain {}", news.hostname);
        let zone = self.api.zone_for(&news.hostname, news.zone.as_deref()).await?;
        let mut body = json!({ "hostname": news.hostname, "service": service, "zone_id": zone.id });
        let answered = |answer: &Json| {
            let mut attrs = attrs_of(answer)
                .ok_or_else(|| ProviderError::new(format!("{what}: the answer has no id")))?;
            // An answer that leaves the zone out is still about this zone.
            if attrs.zone_id.is_empty() {
                attrs.zone_id = zone.id.clone();
            }
            if attrs.zone_name.is_empty() {
                attrs.zone_name = zone.name.clone();
            }
            Ok::<_, ProviderError>(attrs)
        };

        let recorded = prior.as_ref().map(|p| p.attrs);
        let found = self.observe(news, recorded).await?;
        if let Observed::Found { attrs, owner } = &found {
            cx.claim(&what, owner)?;
            if attrs.zone_id != zone.id {
                return Err(ProviderError::new(format!(
                    "{what} is attached in zone {}, and now belongs to zone {}; a custom domain \
                     cannot move between zones: name the zone with `.zone({:?})`, which plans a \
                     replace",
                    attrs.zone_name, zone.name, zone.name
                )));
            }
            if attrs.service == service {
                return Ok(attrs.clone());
            }
            // The claim allowed taking the hostname from the Worker that holds it: this stage's
            // earlier Worker, or one the step adopts from.
            set(&mut body, "override_existing_origin", json!(true));
        }
        let detached = found == Observed::Gone;
        let error = match self.attach(&body, detached).await {
            Ok(answer) => return answered(&answer),
            Err(error) => error,
        };
        if error.has_code(DNS_RECORD_EXISTS) {
            return Err(ProviderError::new(format!(
                "{what}: the hostname has DNS records of its own, and a custom domain makes its \
                 own; delete them first, or serve the hostname with a Route instead ({error})"
            )));
        }
        // An earlier attempt may have attached it after all (its answer lost), or someone
        // attached the hostname since the read: the account says which, and whose it is.
        let Some(now) = self.by_hostname(&news.hostname).await? else {
            return Err(error.into());
        };
        if now.service == service {
            return Ok(now);
        }
        if detached {
            cx.claim(&what, &owner_by_worker(&now.service, Some(&service), None))?;
        }
        Err(error.into())
    }

    /// Detaches the hostname. Cloudflare keeps its certificate.
    async fn delete(
        &self,
        _cx: &Cx,
        props: &CustomDomain,
        attrs: Option<&CustomDomainAttrs>,
    ) -> Result<(), ProviderError> {
        // The attachment under the recorded id, else the one under the hostname (no id was
        // recorded, or the hostname was attached again): detached only if it still points at
        // this stage's Worker. Cloudflare keeps the id when a hostname moves to another Worker.
        let named = props.service.get().ok().map(String::as_str);
        let recorded = attrs.map(|a| a.service.as_str());
        let by_id = match attrs {
            Some(attrs) => self.by_id(&attrs.id).await?.filter(|d| d.hostname == props.hostname),
            None => None,
        };
        let found = match by_id {
            Some(found) => found,
            None => match self.by_hostname(&props.hostname).await? {
                Some(found) => found,
                None => return Ok(()),
            },
        };
        if owner_by_worker(&found.service, named, recorded) != Owner::Ours {
            return Ok(());
        }
        match self.api.call(&Request::delete(format!("/workers/domains/{}", found.id))).await {
            Ok(_) => Ok(()),
            Err(e) if gone(&e) => Ok(()),
            Err(e) => Err(e.into()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_hostname_is_checked_before_any_request() {
        assert!(check_hostname("api.example.com").is_ok());
        assert!(check_hostname("example.com").is_ok());
        for (hostname, why) in [
            ("https://api.example.com", "scheme"),
            ("api.example.com/v1", "path"),
            ("*.example.com", "wildcard"),
            ("API.example.com", "lowercase"),
            ("localhost", "full hostname"),
            ("example.com.", "full hostname"),
            ("", "no host"),
            ("api example.com", "space"),
        ] {
            let error = check_hostname(hostname).unwrap_err();
            assert!(error.contains(why), "{hostname}: {error}");
        }
    }

    fn domain(hostname: &str, service: &str, zone: Option<&str>) -> CustomDomain {
        CustomDomain {
            hostname: hostname.into(),
            service: Input::Value(service.into()),
            zone: zone.map(str::to_owned),
        }
    }

    #[test]
    fn a_new_worker_updates_and_a_new_hostname_or_zone_replaces() {
        let provider = CustomDomains { api: Api::new(crate::api::Http::new(None, None)) };
        let attrs = CustomDomainAttrs {
            id: "d1".into(),
            hostname: "api.example.com".into(),
            service: "api".into(),
            zone_id: "z1".into(),
            zone_name: "example.com".into(),
            url: "https://api.example.com".into(),
        };
        let olds = domain("api.example.com", "api", None);
        let diff = |news: &CustomDomain| provider.diff(news, &olds, Some(&attrs));
        assert_eq!(diff(&olds), Diff::Noop);
        assert_eq!(diff(&domain("api.example.com", "api-2", None)), Diff::Update);
        assert_eq!(diff(&domain("api.example.com", "api", Some("example.com"))), Diff::Update);
        assert_eq!(
            diff(&domain("www.example.com", "api", None)),
            Diff::Replace { delete_first: false }
        );
        assert_eq!(
            diff(&domain("api.example.com", "api", Some("api.example.com"))),
            Diff::Replace { delete_first: true }
        );
    }
}
