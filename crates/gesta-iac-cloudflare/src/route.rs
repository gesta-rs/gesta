//! Routes: patterns in a zone (`api.example.com/*`) whose requests a Worker serves.

use std::time::Duration;

use gesta_iac::{
    Cx, Diff, Evidence, Handle, Input, Listed, Nuking, Observed, Owner, Prior, Provider,
    ProviderError, Resource, Scope,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value as Json, json};

use crate::api::{Api, ApiError, Request};
use crate::worker::{WorkerScript, tagged_scripts};
use crate::zones::{Zone, holds, pick};

/// Workers: "route not found".
const ROUTE_NOT_FOUND: u32 = 10009;
/// Workers: a route's script does not exist (yet, right after its upload).
const ROUTE_SCRIPT_NOT_FOUND: u32 = 10019;
/// Workers: "script not found".
pub(crate) const SCRIPT_NOT_FOUND: u32 = 10007;
/// How often a write waits for a Worker just uploaded to become visible, 2 s apart.
pub(crate) const VISIBILITY_ATTEMPTS: u32 = 10;

/// A route: requests matching `pattern` go to a Worker.
///
/// The route lives in a zone of the account: the one named with [`Route::zone`], or else the
/// zone the pattern's host is in. The host needs a proxied DNS record to receive requests; a
/// route makes none ([`CustomDomain`](crate::CustomDomain) does).
///
/// A new pattern or Worker updates the route in place. A route carries no marker: one found
/// under the pattern is this stage's only if it already points at the Worker named here, and
/// taking over any other needs `--adopt`.
///
/// ```ignore
/// stack.add("api-route", Route::new("api.example.com/*", &api));
/// stack.add("all", Route::new("*.example.org/v1/*", &api).zone("example.org"));
/// ```
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Route {
    /// A host and a path: `api.example.com/*`. `*` only starts the host or ends the path.
    pub pattern: String,
    /// The Worker's name.
    pub script: Input<String>,
    /// The zone's name, when the pattern's host does not say which.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub zone: Option<String>,
}

impl Route {
    pub fn new(pattern: impl Into<String>, script: &Handle<WorkerScript>) -> Self {
        Self { pattern: pattern.into(), script: script.output("name"), zone: None }
    }

    /// Put the route in the zone named `name` (`example.com`), whatever the pattern's host.
    #[must_use]
    pub fn zone(mut self, name: impl Into<String>) -> Self {
        self.zone = Some(name.into());
        self
    }
}

/// A route as its zone reports it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RouteAttrs {
    pub id: String,
    pub zone_id: String,
    pub zone_name: String,
    pub pattern: String,
    /// The Worker's name: empty for a route that serves none.
    #[serde(default)]
    pub script: String,
}

impl Resource for Route {
    const TYPE: &'static str = "Cloudflare.Route";
    type Attrs = RouteAttrs;
}

/// Creates, updates and deletes [`Route`]s.
#[derive(Clone, Debug)]
pub struct Routes {
    pub api: Api,
}

/// The host of `pattern`, or why Cloudflare would refuse the pattern. Checked before any request.
pub(crate) fn check_pattern(pattern: &str) -> Result<&str, String> {
    let bad = |why: &str| Err(format!("route pattern {pattern:?} {why}"));
    let bare = pattern
        .strip_prefix("https://")
        .or_else(|| pattern.strip_prefix("http://"))
        .unwrap_or(pattern);
    if bare.contains("://") {
        return bad("has a scheme other than http or https");
    }
    if bare.contains(['?', '#']) {
        return bad("has a query or a fragment; a route matches on host and path only");
    }
    if bare.contains(char::is_whitespace) {
        return bad("has a space in it");
    }
    let (host, path) = match bare.find('/') {
        Some(at) => bare.split_at(at),
        None => (bare, ""),
    };
    if host.is_empty() || host == "*" || host == "*." {
        return bad("names no host");
    }
    if host.chars().any(|c| c.is_ascii_uppercase()) {
        return bad("has an uppercase host; write it in lowercase, as Cloudflare stores it");
    }
    if host.chars().skip(1).any(|c| c == '*') {
        return bad("has a `*` inside its host; a wildcard only starts a host");
    }
    if path.chars().rev().skip(1).any(|c| c == '*') {
        return bad("has a `*` inside its path; a wildcard only ends a path");
    }
    Ok(host)
}

/// Whose a route or custom domain found under its pattern or hostname is, by the Worker it
/// points at: the stage's if that is the Worker its props or its recorded attributes name.
pub(crate) fn owner_by_worker(found: &str, named: Option<&str>, recorded: Option<&str>) -> Owner {
    if found.is_empty() {
        Owner::Unmarked
    } else if named == Some(found) || recorded == Some(found) {
        Owner::Ours
    } else {
        Owner::Other(format!("Worker {found}"))
    }
}

/// Whose a route or custom domain found by its recorded id is. Cloudflare keeps the id when
/// someone points it at another Worker, so the id alone does not make it this stage's. One
/// that points at no Worker takes nothing from anyone, and stays the stage's.
pub(crate) fn owner_by_record(found: &str, named: Option<&str>, recorded: &str) -> Owner {
    if found.is_empty() { Owner::Ours } else { owner_by_worker(found, named, Some(recorded)) }
}

/// Whether a write failed because a Worker just uploaded is not visible yet.
pub(crate) fn worker_not_visible(error: &ApiError) -> bool {
    error.has_code(ROUTE_SCRIPT_NOT_FOUND) || error.has_code(SCRIPT_NOT_FOUND)
}

fn gone(error: &ApiError) -> bool {
    error.is_not_found() || error.has_code(ROUTE_NOT_FOUND)
}

/// The route a get, list, create or update answer describes in `zone`.
fn attrs_of(zone: &Zone, json: &Json) -> Option<RouteAttrs> {
    let text = |key: &str| json.get(key).and_then(Json::as_str).filter(|s| !s.is_empty());
    Some(RouteAttrs {
        id: text("id")?.to_owned(),
        zone_id: zone.id.clone(),
        zone_name: zone.name.clone(),
        pattern: text("pattern")?.to_owned(),
        script: text("script").unwrap_or_default().to_owned(),
    })
}

/// The zone-wide change a route in `recorded` would need to hold what `news` declares.
fn leaves_zone(news: &Route, recorded: &str) -> bool {
    match &news.zone {
        Some(pinned) => !pinned.eq_ignore_ascii_case(recorded),
        None => check_pattern(&news.pattern).is_ok_and(|host| {
            let bare = host.strip_prefix("*.").or_else(|| host.strip_prefix('*')).unwrap_or(host);
            !holds(recorded, bare)
        }),
    }
}

impl Routes {
    fn routes(zone_id: &str) -> String {
        format!("/zones/{zone_id}/workers/routes")
    }

    async fn by_id(&self, zone: &Zone, id: &str) -> Result<Option<RouteAttrs>, ApiError> {
        let request = Request::get(format!("{}/{id}", Self::routes(&zone.id))).zoned();
        match self.api.call(&request).await {
            Ok(found) => Ok(attrs_of(zone, &found)),
            Err(e) if gone(&e) => Ok(None),
            Err(e) => Err(e),
        }
    }

    async fn listed(&self, zone: &Zone) -> Result<Vec<RouteAttrs>, ApiError> {
        let found = self.api.list(&Request::get(Self::routes(&zone.id)).zoned()).await?;
        Ok(found.iter().filter_map(|route| attrs_of(zone, route)).collect())
    }

    async fn by_pattern(&self, zone: &Zone, pattern: &str) -> Result<Option<RouteAttrs>, ApiError> {
        Ok(self.listed(zone).await?.into_iter().find(|route| route.pattern == pattern))
    }

    /// The route by its recorded id, else the one under the pattern in the zone the props name.
    async fn observe(
        &self,
        props: &Route,
        attrs: Option<&RouteAttrs>,
    ) -> Result<Observed<RouteAttrs>, ProviderError> {
        let host = check_pattern(&props.pattern).map_err(ProviderError::new)?;
        let named = props.script.get().ok().map(String::as_str);
        if let Some(attrs) = attrs {
            let zone = Zone { id: attrs.zone_id.clone(), name: attrs.zone_name.clone() };
            if let Some(found) = self.by_id(&zone, &attrs.id).await? {
                let owner = owner_by_record(&found.script, named, &attrs.script);
                return Ok(Observed::Found { attrs: found, owner });
            }
        }
        let zone = self.api.zone_for(host, props.zone.as_deref()).await?;
        Ok(match self.by_pattern(&zone, &props.pattern).await? {
            Some(found) => {
                let owner = owner_by_worker(&found.script, named, attrs.map(|a| a.script.as_str()));
                Observed::Found { attrs: found, owner }
            }
            None => Observed::Gone,
        })
    }

    /// Send `request` (a route's create or update), waiting while the Worker it names is not
    /// visible yet.
    async fn write(&self, request: &Request) -> Result<Json, ApiError> {
        let mut attempt = 0;
        loop {
            match self.api.call(request).await {
                Err(e) if worker_not_visible(&e) && attempt < VISIBILITY_ATTEMPTS => {
                    attempt += 1;
                    self.api.pause(Duration::from_secs(2)).await;
                }
                other => return other,
            }
        }
    }
}

impl Provider<Route> for Routes {
    const STABLE_ATTRS: &'static [&'static str] = &["id", "zone_id", "zone_name"];
    /// Before the Worker it points at.
    const NUKE_RANK: Option<u8> = Some(0);

    /// A route has no `name` for its line, so the note gives its pattern and zone.
    async fn nuking(
        &self,
        _scope: &Scope<'_>,
        props: Route,
        attrs: &RouteAttrs,
    ) -> Result<Nuking<Route>, ProviderError> {
        Ok(Nuking::delete(props).note(format!("{} in {}", attrs.pattern, attrs.zone_name)))
    }

    /// Routes, in every zone of the account, whose script is one of the stage's Workers (by
    /// tags). A zone the token cannot read lists none.
    async fn list(&self, scope: &Scope<'_>) -> Result<Vec<Listed<Route>>, ProviderError> {
        let scripts: Vec<String> = tagged_scripts(&self.api, scope)
            .await?
            .iter()
            .filter_map(|s| Some(s.get("id")?.as_str()?.to_owned()))
            .collect();
        if scripts.is_empty() {
            return Ok(Vec::new());
        }
        let zones = match self.api.zones().await {
            Ok(zones) => zones,
            Err(e) if e.status == 403 => return Ok(Vec::new()),
            Err(e) => return Err(e.into()),
        };
        let mut found = Vec::new();
        for zone in &zones {
            let routes = match self.listed(zone).await {
                Ok(routes) => routes,
                Err(e) if e.status == 403 => continue,
                Err(e) => return Err(e.into()),
            };
            for route in routes.into_iter().filter(|route| scripts.contains(&route.script)) {
                let props = Route {
                    pattern: route.pattern.clone(),
                    script: Input::Value(route.script.clone()),
                    zone: Some(zone.name.clone()),
                };
                found.push(Listed::new(props, route, Evidence::Tags));
            }
        }
        Ok(found)
    }

    /// A route is this stage's if it points at the Worker the props name or the one state
    /// recorded, and someone else's if it points at another, also when it is found by its
    /// recorded id: Cloudflare keeps the id when a route is pointed elsewhere. One that points
    /// at no Worker is this stage's by its recorded id, and [`Owner::Unmarked`] by its pattern.
    async fn read(
        &self,
        _cx: &Cx,
        props: &Route,
        attrs: Option<&RouteAttrs>,
    ) -> Result<Observed<RouteAttrs>, ProviderError> {
        self.observe(props, attrs).await
    }

    /// A new pattern or Worker is an update, also while the Worker's name is not known yet. A
    /// route cannot move between zones: another zone is a replace, the new route made first.
    fn diff(&self, news: &Route, olds: &Route, attrs: Option<&RouteAttrs>) -> Diff {
        if news == olds {
            return Diff::Noop;
        }
        let moves = match attrs {
            Some(attrs) => leaves_zone(news, &attrs.zone_name),
            None => news.zone != olds.zone,
        };
        if moves { Diff::Replace { delete_first: false } } else { Diff::Update }
    }

    async fn reconcile(
        &self,
        cx: &Cx,
        news: &Route,
        prior: Option<Prior<'_, Route>>,
    ) -> Result<RouteAttrs, ProviderError> {
        let host = check_pattern(&news.pattern).map_err(ProviderError::new)?;
        let script = news.script.get()?.clone();
        let what = format!("route {}", news.pattern);
        let zone = self.api.zone_for(host, news.zone.as_deref()).await?;
        let body = json!({ "pattern": news.pattern, "script": script });
        let answered = |answer: &Json| {
            attrs_of(&zone, answer)
                .ok_or_else(|| ProviderError::new(format!("{what}: the answer has no id")))
        };

        let recorded = prior.as_ref().map(|p| p.attrs);
        if let Observed::Found { attrs, owner } = self.observe(news, recorded).await? {
            cx.claim(&what, &owner)?;
            if attrs.zone_id != zone.id {
                return Err(ProviderError::new(format!(
                    "{what} is in zone {}, and its pattern now belongs to zone {}; a route cannot \
                     move between zones: name the zone with `.zone({:?})`, which plans a replace",
                    attrs.zone_name, zone.name, zone.name
                )));
            }
            if attrs.pattern == news.pattern && attrs.script == script {
                return Ok(attrs);
            }
            let path = format!("{}/{}", Self::routes(&zone.id), attrs.id);
            match self.write(&Request::put(path, body.clone()).zoned()).await {
                Ok(answer) => return answered(&answer),
                // Gone since it was read: create it again below.
                Err(e) if gone(&e) => {}
                Err(e) => return Err(e.into()),
            }
        }
        let error = match self.write(&Request::post(Self::routes(&zone.id), body).zoned()).await {
            Ok(created) => return answered(&created),
            Err(error) => error,
        };
        // An earlier attempt may have created it after all (its answer lost), or someone made a
        // route under the pattern since the read: the zone says which, and whose it is.
        let Some(found) = self.by_pattern(&zone, &news.pattern).await? else {
            return Err(error.into());
        };
        cx.claim(&what, &owner_by_worker(&found.script, Some(&script), None))?;
        if found.script == script {
            return Ok(found);
        }
        // Adopted: point it at this Worker.
        let path = format!("{}/{}", Self::routes(&zone.id), found.id);
        let body = json!({ "pattern": news.pattern, "script": script });
        answered(&self.write(&Request::put(path, body).zoned()).await?)
    }

    async fn delete(
        &self,
        _cx: &Cx,
        props: &Route,
        attrs: Option<&RouteAttrs>,
    ) -> Result<(), ProviderError> {
        let (zone_id, id) = match attrs {
            // The recorded route, unless someone has pointed it at another Worker since.
            Some(attrs) => {
                let zone = Zone { id: attrs.zone_id.clone(), name: attrs.zone_name.clone() };
                let named = props.script.get().ok().map(String::as_str);
                match self.by_id(&zone, &attrs.id).await? {
                    Some(found)
                        if owner_by_record(&found.script, named, &attrs.script) == Owner::Ours =>
                    {
                        (attrs.zone_id.clone(), attrs.id.clone())
                    }
                    _ => return Ok(()),
                }
            }
            // A create that never recorded its route: the one under the pattern, if it points
            // at this Worker. A zone the account no longer has holds nothing of this stage's.
            None => {
                let host = check_pattern(&props.pattern).map_err(ProviderError::new)?;
                let zones = self.api.zones().await?;
                let Ok(zone) = pick(&zones, host, props.zone.as_deref()) else { return Ok(()) };
                let script = props.script.get().ok();
                match self.by_pattern(zone, &props.pattern).await? {
                    Some(found) if Some(&found.script) == script => (zone.id.clone(), found.id),
                    _ => return Ok(()),
                }
            }
        };
        let request = Request::delete(format!("{}/{id}", Self::routes(&zone_id))).zoned();
        match self.api.call(&request).await {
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
    fn a_pattern_is_checked_before_any_request() {
        assert_eq!(check_pattern("api.example.com/*"), Ok("api.example.com"));
        assert_eq!(check_pattern("*.example.com/v1/*"), Ok("*.example.com"));
        assert_eq!(check_pattern("*example.com/"), Ok("*example.com"));
        assert_eq!(check_pattern("https://example.com/a/b"), Ok("example.com"));
        assert_eq!(check_pattern("example.com"), Ok("example.com"));
        for (pattern, why) in [
            ("api.*.example.com/*", "inside its host"),
            ("example.com/*/users", "inside its path"),
            ("example.com/a*b", "inside its path"),
            ("example.com/a?b=1", "query"),
            ("example.com/a#top", "fragment"),
            ("ftp://example.com/*", "scheme"),
            ("/only/a/path", "no host"),
            ("*/x", "no host"),
            ("API.example.com/*", "lowercase"),
            ("example.com/a b", "space"),
        ] {
            let error = check_pattern(pattern).unwrap_err();
            assert!(error.contains(why), "{pattern}: {error}");
        }
    }

    #[test]
    fn a_route_found_by_pattern_is_the_stages_only_through_its_worker() {
        assert_eq!(owner_by_worker("api", Some("api"), None), Owner::Ours);
        assert_eq!(owner_by_worker("old", Some("api"), Some("old")), Owner::Ours);
        assert_eq!(
            owner_by_worker("theirs", Some("api"), None),
            Owner::Other("Worker theirs".into())
        );
        // While the Worker is being created its name is unknown: nothing found is the stage's.
        assert_eq!(owner_by_worker("api", None, None), Owner::Other("Worker api".into()));
        assert_eq!(owner_by_worker("", Some("api"), None), Owner::Unmarked);
    }

    fn route(pattern: &str, script: &str, zone: Option<&str>) -> Route {
        Route {
            pattern: pattern.into(),
            script: Input::Value(script.into()),
            zone: zone.map(str::to_owned),
        }
    }

    #[test]
    fn only_another_zone_replaces_a_route() {
        let provider = Routes { api: Api::new(crate::api::Http::new(None, None)) };
        let attrs = RouteAttrs {
            id: "r1".into(),
            zone_id: "z1".into(),
            zone_name: "example.com".into(),
            pattern: "api.example.com/*".into(),
            script: "api".into(),
        };
        let olds = route("api.example.com/*", "api", None);
        let diff = |news: &Route| provider.diff(news, &olds, Some(&attrs));
        assert_eq!(diff(&olds), Diff::Noop);
        assert_eq!(diff(&route("api.example.com/v2/*", "api", None)), Diff::Update);
        assert_eq!(diff(&route("api.example.com/*", "api-2", None)), Diff::Update);
        assert_eq!(diff(&route("*.example.com/*", "api", None)), Diff::Update);
        // Naming the zone it is already in changes nothing in the account.
        assert_eq!(diff(&route("api.example.com/*", "api", Some("example.com"))), Diff::Update);
        let replace = Diff::Replace { delete_first: false };
        assert_eq!(diff(&route("api.example.org/*", "api", None)), replace);
        assert_eq!(diff(&route("api.example.com/*", "api", Some("example.org"))), replace);
        // A Worker not known yet is an update.
        let mut pending = olds.clone();
        pending.script = Input::Ref(gesta_iac::Reference {
            fqn: "api".into(),
            path: vec!["name".into()],
            secret: false,
            recorded: false,
        });
        assert_eq!(diff(&pending), Diff::Update);
    }
}
