//! Hyperdrive configs: a Worker's pooled connection to a Postgres database.

use gesta_iac::{
    Cx, Diff, DiscoveryScope, Evidence, Listed, Observed, Owner, Prior, Provider, ProviderError,
    Resource, Secret,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value as Json, json};

use crate::api::{Api, ApiError, Request};

/// The longest config name gesta derives.
pub const MAX_CONFIG_NAME: usize = 63;

/// How long Hyperdrive caches a read when caching is on and `max_age` is left out (seconds).
pub const DEFAULT_MAX_AGE: u32 = 60;

/// How long a stale cached read may be served while it is refreshed, when caching is on and
/// `stale_while_revalidate` is left out (seconds).
pub const DEFAULT_STALE_WHILE_REVALIDATE: u32 = 15;

const CONFIGS: &str = "/hyperdrive/configs";

/// A Hyperdrive config in front of a Postgres database. A Worker binds it with
/// [`WorkerScript::hyperdrive`](crate::WorkerScript::hyperdrive), and a projection on a
/// `Binding<Postgres>` reaches the database through it.
///
/// Its name is derived (with an instance suffix) unless fixed with [`Hyperdrive::named`].
/// Cloudflare connects to the origin when it makes or updates a config, so wrong credentials
/// fail the step and nothing is made. The password is a [`Secret`]: state and plans hold its
/// hash, and a new password is an update in place. The API never returns it.
///
/// **Caching is off by default.** Hyperdrive would otherwise cache reads for 60 s, and an app
/// that reads its projection through the config could read rows older than a `caught_up` it
/// was just given.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Hyperdrive {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    pub origin: Origin,
    #[serde(default)]
    pub caching: Caching,
    /// For `dev` only: the connection string `wrangler dev` uses in its place, passed in its
    /// environment. A deploy ignores it, and changing it changes nothing.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub local: Option<Secret>,
}

/// Where a config connects: a Postgres database on a public host.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Origin {
    /// `postgres` or `postgresql`.
    pub scheme: String,
    pub host: String,
    pub port: u16,
    pub database: String,
    pub user: String,
    pub password: Secret,
}

/// Whether Hyperdrive caches reads, and for how long.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Caching {
    pub disabled: bool,
    /// Seconds a read is cached ([`DEFAULT_MAX_AGE`] when left out).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_age: Option<u32>,
    /// Seconds a stale read may be served while it is refreshed
    /// ([`DEFAULT_STALE_WHILE_REVALIDATE`] when left out).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stale_while_revalidate: Option<u32>,
}

impl Default for Caching {
    fn default() -> Self {
        Self::off()
    }
}

impl Caching {
    /// No caching: every query reaches the database.
    pub fn off() -> Self {
        Self { disabled: true, max_age: None, stale_while_revalidate: None }
    }

    /// Caching, with Cloudflare's defaults unless set.
    pub fn on() -> Self {
        Self { disabled: false, max_age: None, stale_while_revalidate: None }
    }

    #[must_use]
    pub fn max_age(mut self, seconds: u32) -> Self {
        self.max_age = Some(seconds);
        self
    }

    #[must_use]
    pub fn stale_while_revalidate(mut self, seconds: u32) -> Self {
        self.stale_while_revalidate = Some(seconds);
        self
    }

    /// As Cloudflare holds it: off carries nothing, on carries every value, defaults included.
    fn held(self) -> Self {
        if self.disabled {
            return Self::off();
        }
        Self {
            disabled: false,
            max_age: Some(self.max_age.unwrap_or(DEFAULT_MAX_AGE)),
            stale_while_revalidate: Some(
                self.stale_while_revalidate.unwrap_or(DEFAULT_STALE_WHILE_REVALIDATE),
            ),
        }
    }

    fn of(json: &Json) -> Self {
        let number =
            |key: &str| json.get(key).and_then(Json::as_u64).and_then(|n| n.try_into().ok());
        let disabled = json.get("disabled").and_then(Json::as_bool).unwrap_or(false);
        Self {
            disabled,
            max_age: number("max_age"),
            stale_while_revalidate: number("stale_while_revalidate"),
        }
        .held()
    }

    fn to_api(self) -> Json {
        let held = self.held();
        if held.disabled {
            return json!({ "disabled": true });
        }
        json!({
            "disabled": false,
            "max_age": held.max_age,
            "stale_while_revalidate": held.stale_while_revalidate,
        })
    }
}

impl Origin {
    /// An origin on `host`, port 5432.
    pub fn new(
        host: impl Into<String>,
        database: impl Into<String>,
        user: impl Into<String>,
        password: Secret,
    ) -> Self {
        Self {
            scheme: "postgres".into(),
            host: host.into(),
            port: 5432,
            database: database.into(),
            user: user.into(),
            password,
        }
    }

    #[must_use]
    pub fn port(mut self, port: u16) -> Self {
        self.port = port;
        self
    }

    /// The origin a connection string held by `url` names
    /// (`postgres://user:password@host:port/database?…`). The password becomes a secret of
    /// its own, named after `url`'s. Query parameters are ignored: Hyperdrive connects over TLS.
    /// Errors name the secret, never its value.
    pub fn from_url(url: &Secret) -> Result<Self, String> {
        let name = url.name();
        let text = url.reveal().map_err(|e| e.to_string())?;
        let bad = |what: &str| format!("{name} is not a Postgres connection string: {what}");
        let (scheme, rest) = text.split_once("://").ok_or_else(|| bad("no scheme"))?;
        if scheme != "postgres" && scheme != "postgresql" {
            return Err(bad("the scheme is not postgres or postgresql"));
        }
        let rest = rest.split(['?', '#']).next().unwrap_or_default();
        let (authority, path) = rest.split_once('/').ok_or_else(|| bad("no database"))?;
        let (credentials, address) = authority.rsplit_once('@').ok_or_else(|| bad("no user"))?;
        let (user, password) = credentials.split_once(':').ok_or_else(|| bad("no password"))?;
        let (host, port) = match address.strip_prefix('[') {
            Some(v6) => {
                let (host, after) = v6.split_once(']').ok_or_else(|| bad("an unclosed '['"))?;
                (host, after.strip_prefix(':'))
            }
            None => match address.rsplit_once(':') {
                Some((host, port)) => (host, Some(port)),
                None => (address, None),
            },
        };
        let port = match port {
            Some(port) => port.parse().map_err(|_| bad("the port is not a number"))?,
            None => 5432,
        };
        let decode = |part: &str, what: &str| {
            percent_decode(part).ok_or_else(|| bad(&format!("the {what} is badly escaped")))
        };
        let (user, database) = (decode(user, "user")?, decode(path, "database")?);
        let password = decode(password, "password")?;
        if user.is_empty() || password.is_empty() || database.is_empty() || host.is_empty() {
            return Err(bad("the user, password, host and database are all needed"));
        }
        Ok(Self {
            scheme: scheme.to_owned(),
            host: host.to_owned(),
            port,
            database,
            user,
            password: Secret::new(format!("{name} password"), password),
        })
    }

    fn to_api(&self) -> Result<Json, ProviderError> {
        let password = self.password.reveal().map_err(|e| ProviderError::new(e.to_string()))?;
        Ok(json!({
            "scheme": self.scheme,
            "host": self.host,
            "port": self.port,
            "database": self.database,
            "user": self.user,
            "password": password,
        }))
    }
}

/// `%XX` escapes decoded, as UTF-8.
fn percent_decode(text: &str) -> Option<String> {
    let bytes = text.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while let Some(&byte) = bytes.get(i) {
        if byte == b'%' {
            let hex = std::str::from_utf8(bytes.get(i + 1..i + 3)?).ok()?;
            out.push(u8::from_str_radix(hex, 16).ok()?);
            i += 3;
        } else {
            out.push(byte);
            i += 1;
        }
    }
    String::from_utf8(out).ok()
}

impl Hyperdrive {
    pub fn new(origin: Origin) -> Self {
        Self { name: None, origin, caching: Caching::off(), local: None }
    }

    /// A config for the connection string `url` holds ([`Origin::from_url`]).
    pub fn from_url(url: &Secret) -> Result<Self, String> {
        Origin::from_url(url).map(Self::new)
    }

    /// A fixed name, instead of a derived one. Names are unique per account.
    #[must_use]
    pub fn named(mut self, name: impl Into<String>) -> Self {
        self.name = Some(name.into());
        self
    }

    #[must_use]
    pub fn caching(mut self, caching: Caching) -> Self {
        self.caching = caching;
        self
    }

    /// The connection string `dev` gives `wrangler dev` for this config's bindings.
    #[must_use]
    pub fn local(mut self, url: Secret) -> Self {
        self.local = Some(url);
        self
    }

    /// Everything a deploy sends: the props without `local`.
    fn deployed(&self) -> Self {
        Self { local: None, ..self.clone() }
    }
}

/// A config's origin as the API reports it: without the password.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct OriginAttrs {
    pub scheme: String,
    pub host: String,
    pub port: u16,
    pub database: String,
    pub user: String,
}

/// A Hyperdrive config as the account reports it. The password is never read back, so its hash
/// is the one this stage last sent ([`HyperdriveConfigs`]'s `UNOBSERVED`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct HyperdriveAttrs {
    /// What Worker bindings name.
    pub id: String,
    pub name: String,
    pub origin: OriginAttrs,
    /// As Cloudflare holds it: off carries nothing, on carries every value.
    pub caching: Caching,
    /// The hash of the password last sent ([`Secret::sha256`]).
    #[serde(default)]
    pub password_sha256: String,
}

impl Resource for Hyperdrive {
    const TYPE: &'static str = "Cloudflare.Hyperdrive";
    type Attrs = HyperdriveAttrs;
}

/// The config a get, list, create or update answer describes, with no password hash.
fn attrs_of(json: &Json) -> Option<HyperdriveAttrs> {
    let text = |json: &Json, key: &str| json.get(key).and_then(Json::as_str).map(str::to_owned);
    let origin = json.get("origin").unwrap_or(&Json::Null);
    Some(HyperdriveAttrs {
        id: text(json, "id")?,
        name: text(json, "name")?,
        origin: OriginAttrs {
            scheme: text(origin, "scheme").unwrap_or_default(),
            host: text(origin, "host").unwrap_or_default(),
            port: origin
                .get("port")
                .and_then(Json::as_u64)
                .and_then(|p| p.try_into().ok())
                .unwrap_or_default(),
            database: text(origin, "database").unwrap_or_default(),
            user: text(origin, "user").unwrap_or_default(),
        },
        caching: Caching::of(json.get("caching").unwrap_or(&Json::Null)),
        password_sha256: String::new(),
    })
}

/// `postgresql` and `postgres` are one scheme.
fn scheme(scheme: &str) -> &str {
    if scheme == "postgresql" { "postgres" } else { scheme }
}

/// Whether `observed` already holds everything `news` would send, its password included (as
/// far as the recorded hash tells). Every update opens a new pool to the origin and leaves the
/// old one until it idles out, so a config in sync is left alone.
fn in_sync(observed: &HyperdriveAttrs, news: &Hyperdrive) -> bool {
    let (seen, wanted) = (&observed.origin, &news.origin);
    scheme(&seen.scheme) == scheme(&wanted.scheme)
        && seen.host == wanted.host
        && seen.port == wanted.port
        && seen.database == wanted.database
        && seen.user == wanted.user
        && observed.caching == news.caching.held()
        && observed.password_sha256 == wanted.password.sha256()
}

/// What Hyperdrive's test connection refused, by its documented codes: the step fails with
/// Cloudflare's message and this hint, and nothing was made or changed.
fn refused_origin(error: &ApiError) -> Option<&'static str> {
    const HINTS: [(u32, &str); 9] = [
        (2008, "the origin's host name does not resolve"),
        (2009, "the origin's host is not a public address"),
        (2010, "nothing answers at the origin's host and port"),
        (2011, "the origin refused the connection (a firewall or allow list?)"),
        (2012, "the origin does not support TLS"),
        (2013, "the origin refused the user and password"),
        (2014, "the origin has no database of that name"),
        (2015, "the origin failed in a way Cloudflare does not name"),
        (2016, "the user cannot read and write the database"),
    ];
    HINTS.iter().find(|(code, _)| error.has_code(*code)).map(|(_, hint)| *hint)
}

/// Creates, updates and deletes [`Hyperdrive`] configs. Everything but the name changes in
/// place; a new fixed name is a new config.
#[derive(Clone, Debug)]
pub struct HyperdriveConfigs {
    pub api: Api,
}

impl HyperdriveConfigs {
    async fn by_id(&self, id: &str) -> Result<Option<HyperdriveAttrs>, ApiError> {
        match self.api.call(&Request::get(format!("{CONFIGS}/{id}"))).await {
            Ok(found) => Ok(attrs_of(&found)),
            Err(e) if e.is_not_found() => Ok(None),
            Err(e) => Err(e),
        }
    }

    async fn by_name(&self, name: &str) -> Result<Option<HyperdriveAttrs>, ApiError> {
        let found = self.api.list(&Request::get(CONFIGS)).await?;
        Ok(found.iter().filter_map(attrs_of).find(|c| c.name == name))
    }

    fn name_of(cx: &Cx, props: &Hyperdrive) -> String {
        props.name.clone().unwrap_or_else(|| cx.physical_name(MAX_CONFIG_NAME))
    }

    /// The config by its recorded id, else by its name, with the recorded password hash.
    async fn observe(
        &self,
        cx: &Cx,
        props: &Hyperdrive,
        attrs: Option<&HyperdriveAttrs>,
    ) -> Result<Observed<HyperdriveAttrs>, ApiError> {
        let derived = props.name.is_none();
        if attrs.is_none() && derived && cx.fresh() {
            return Ok(Observed::Gone);
        }
        let mut found = None;
        if let Some(attrs) = attrs {
            found = self.by_id(&attrs.id).await?.map(|c| (c, Owner::Ours));
        }
        if found.is_none() {
            let owner = if derived { Owner::Ours } else { Owner::Unmarked };
            found = self.by_name(&Self::name_of(cx, props)).await?.map(|c| (c, owner));
        }
        let Some((mut config, owner)) = found else { return Ok(Observed::Gone) };
        config.password_sha256 = attrs.map(|a| a.password_sha256.clone()).unwrap_or_default();
        Ok(Observed::Found { attrs: config, owner })
    }

    /// The config a create or update of `news` answered, with the password's hash.
    fn answered(
        json: &Json,
        news: &Hyperdrive,
        what: &str,
    ) -> Result<HyperdriveAttrs, ProviderError> {
        let mut attrs = attrs_of(json)
            .ok_or_else(|| ProviderError::new(format!("{what}: the answer holds no config")))?;
        attrs.password_sha256 = news.origin.password.sha256().to_owned();
        Ok(attrs)
    }

    fn body(news: &Hyperdrive, name: &str) -> Result<Json, ProviderError> {
        Ok(
            json!({ "name": name, "origin": news.origin.to_api()?, "caching": news.caching.to_api() }),
        )
    }
}

fn failed(what: &str, error: ApiError) -> ProviderError {
    match refused_origin(&error) {
        Some(hint) => ProviderError::new(format!("{what}: {hint}: {error}")),
        None => error.into(),
    }
}

impl Provider<Hyperdrive> for HyperdriveConfigs {
    const STABLE_ATTRS: &'static [&'static str] = &["id", "name"];
    const UNOBSERVED: &'static [&'static str] = &["password_sha256"];

    /// Configs under a name of the stage's shape: Hyperdrive keeps no marker. After the Workers
    /// that bind them.
    async fn list(
        &self,
        scope: &DiscoveryScope<'_>,
    ) -> Result<Vec<Listed<Hyperdrive>>, ProviderError> {
        let found = self.api.list(&Request::get(CONFIGS)).await?;
        Ok(found
            .iter()
            .filter_map(attrs_of)
            .filter(|c| scope.derived(&c.name))
            .map(|c| {
                let origin = Origin {
                    scheme: c.origin.scheme.clone(),
                    host: c.origin.host.clone(),
                    port: c.origin.port,
                    database: c.origin.database.clone(),
                    user: c.origin.user.clone(),
                    // Never read back, and never needed to delete it.
                    password: Secret::new(&c.name, ""),
                };
                let props = Hyperdrive::new(origin).named(&c.name).caching(c.caching);
                Listed::new(props, c, Evidence::Name)
            })
            .collect())
    }

    fn diff(&self, news: &Hyperdrive, olds: &Hyperdrive, _attrs: Option<&HyperdriveAttrs>) -> Diff {
        if news.deployed() == olds.deployed() {
            return Diff::Noop;
        }
        if news.name == olds.name {
            return Diff::Update;
        }
        // A new name: the new config first, so the Workers binding the old one move over.
        Diff::Replace { delete_first: false }
    }

    /// Found by its recorded id or by a name derived from its instance id, the config is this
    /// stage's. One under a fixed name carries no marker, so without a record it is
    /// [`Owner::Unmarked`].
    async fn read(
        &self,
        cx: &Cx,
        props: &Hyperdrive,
        attrs: Option<&HyperdriveAttrs>,
    ) -> Result<Observed<HyperdriveAttrs>, ProviderError> {
        Ok(self.observe(cx, props, attrs).await?)
    }

    async fn reconcile(
        &self,
        cx: &Cx,
        news: &Hyperdrive,
        prior: Option<Prior<'_, Hyperdrive>>,
    ) -> Result<HyperdriveAttrs, ProviderError> {
        let name = Self::name_of(cx, news);
        let what = format!("Hyperdrive config {name}");
        let body = Self::body(news, &name)?;
        let id = match self.observe(cx, news, prior.as_ref().map(|p| p.attrs)).await? {
            Observed::Found { attrs, owner } => {
                cx.claim(&what, &owner)?;
                if in_sync(&attrs, news) {
                    return Ok(attrs);
                }
                attrs.id
            }
            Observed::Gone => {
                let create = Request::post(CONFIGS, body.clone());
                let error = match self.api.call(&create).await {
                    Ok(created) => return Self::answered(&created, news, &what),
                    Err(error) => error,
                };
                if refused_origin(&error).is_some() {
                    return Err(failed(&what, error));
                }
                // The create may have succeeded (its answer lost), or met a config someone
                // else just made: the listing says which is there.
                let Some(found) = self.by_name(&name).await? else { return Err(error.into()) };
                let owner = if error.may_have_taken_effect() || news.name.is_none() {
                    Owner::Ours
                } else {
                    Owner::Unmarked
                };
                cx.claim(&what, &owner)?;
                found.id
            }
        };
        let update = Request::put(format!("{CONFIGS}/{id}"), body);
        match self.api.call(&update).await {
            Ok(updated) => Self::answered(&updated, news, &what),
            Err(error) => Err(failed(&what, error)),
        }
    }

    async fn delete(
        &self,
        cx: &Cx,
        props: &Hyperdrive,
        attrs: Option<&HyperdriveAttrs>,
    ) -> Result<(), ProviderError> {
        let id = match attrs {
            Some(attrs) => attrs.id.clone(),
            None => match self.by_name(&Self::name_of(cx, props)).await? {
                Some(found) => found.id,
                None => return Ok(()),
            },
        };
        match self.api.call(&Request::delete(format!("{CONFIGS}/{id}"))).await {
            Ok(_) => Ok(()),
            Err(e) if e.is_not_found() => Ok(()),
            Err(e) => Err(e.into()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn origin(url: &str) -> Result<Origin, String> {
        Origin::from_url(&Secret::new("PG_URL", url))
    }

    #[test]
    fn a_connection_string_splits_into_an_origin_whose_password_stays_a_secret() {
        let parsed = origin(
            "postgresql://app%40ops:p%40ss%2Fw0rd@ep-x.example.com:6543/led%20ger?sslmode=require",
        )
        .unwrap();
        assert_eq!(parsed.scheme, "postgresql");
        assert_eq!((parsed.host.as_str(), parsed.port), ("ep-x.example.com", 6543));
        assert_eq!((parsed.user.as_str(), parsed.database.as_str()), ("app@ops", "led ger"));
        assert_eq!(parsed.password.name(), "PG_URL password");
        assert_eq!(parsed.password.reveal().unwrap(), "p@ss/w0rd");
        // Serialized, as state holds it: the password's hash, never the password.
        let json = serde_json::to_string(&parsed).unwrap();
        assert!(!json.contains("p@ss") && !json.contains("p%40ss"), "{json}");

        let v6 = origin("postgres://u:p@[::1]/db").unwrap();
        assert_eq!((v6.host.as_str(), v6.port), ("::1", 5432));
    }

    #[test]
    fn a_bad_connection_string_is_refused_without_showing_it() {
        for url in [
            "mysql://u:secret-1@h/db",
            "postgres://u@h/db",
            "postgres://u:secret-1@h",
            "postgres://u:secret-1@h:port/db",
            "postgres://u:secret-1@h/",
            "postgres://u:secret-1@h/%zz",
        ] {
            let error = origin(url).unwrap_err();
            assert!(error.starts_with("PG_URL is not a Postgres connection string"), "{error}");
            assert!(!error.contains("secret-1"), "{error}");
        }
    }

    #[test]
    fn caching_is_held_as_cloudflare_holds_it() {
        assert_eq!(Caching::off().to_api(), json!({ "disabled": true }));
        assert_eq!(Caching::off().max_age(10).held(), Caching::off());
        assert_eq!(
            Caching::on().max_age(30).to_api(),
            json!({ "disabled": false, "max_age": 30, "stale_while_revalidate": 15 })
        );
        assert_eq!(Caching::of(&json!({ "disabled": false })), Caching::on().held());
    }

    #[test]
    fn only_a_new_name_replaces_and_a_local_string_changes_nothing() {
        let configs = HyperdriveConfigs { api: Api::new(crate::Http::new(None, None)) };
        let old = Hyperdrive::new(origin("postgres://u:one@h/db").unwrap());
        let local = old.clone().local(Secret::new("LOCAL", "postgres://u:p@localhost/db"));
        assert_eq!(configs.diff(&local, &old, None), Diff::Noop);
        let password = Hyperdrive::new(origin("postgres://u:two@h/db").unwrap());
        assert_eq!(configs.diff(&password, &old, None), Diff::Update);
        let caching = old.clone().caching(Caching::on());
        assert_eq!(configs.diff(&caching, &old, None), Diff::Update);
        assert_eq!(
            configs.diff(&old.clone().named("ledger"), &old, None),
            Diff::Replace { delete_first: false }
        );
    }
}
