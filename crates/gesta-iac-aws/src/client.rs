//! Requests to AWS's JSON services: the region, the address, credentials and signatures.

use std::cell::OnceCell;
use std::time::{SystemTime, UNIX_EPOCH};

use gesta_iac::http::{Answer, Http, Request, SignIn, url};
use gesta_iac::oidc::{Oidc, Wanted};
use gesta_iac::secrets::{hide, setting};
use serde_json::Value;

use crate::sigv4::{Keys, Signed, sign};
use crate::sts::{self, Role};

/// Looks a variable up in the run's secret sources.
pub(crate) type Lookup<'a> = dyn Fn(&str) -> Option<String> + 'a;

/// A service that takes and answers JSON.
pub(crate) struct Service {
    /// Its name in a signature and in its address.
    pub id: &'static str,
    /// What `X-Amz-Target` calls it.
    pub target: &'static str,
    /// The variable that replaces its address.
    pub endpoint: &'static str,
}

/// What the program and the variables say about the AWS to call.
pub(crate) struct Aws {
    service: Service,
    /// The region the program names, itself or in an ARN.
    pub region: Option<String>,
    default_region: Option<String>,
    endpoint: Option<String>,
    credentials: Option<Credentials>,
    /// `AWS_ROLE_ARN` is set, but no OIDC token was found.
    role_without_token: bool,
    http: OnceCell<Http>,
    signed_in: SignIn<Keys>,
}

enum Credentials {
    /// Keys given to the run, which cannot get others.
    Keys(Keys),
    Role(Role),
}

impl Aws {
    pub fn new(service: Service) -> Self {
        Self {
            service,
            region: None,
            default_region: None,
            endpoint: None,
            credentials: None,
            role_without_token: false,
            http: OnceCell::new(),
            signed_in: SignIn::default(),
        }
    }

    /// Read the variables, and nothing else.
    pub fn read(&mut self, secrets: &Lookup<'_>) {
        let get = |name| setting(secrets, name);
        self.default_region = get("AWS_REGION").or_else(|| get("AWS_DEFAULT_REGION"));
        self.endpoint = get(self.service.endpoint).or_else(|| get("AWS_ENDPOINT_URL"));
        self.credentials = Self::credentials(secrets);
        self.role_without_token = self.credentials.is_none() && get("AWS_ROLE_ARN").is_some();
    }

    fn credentials(secrets: &Lookup<'_>) -> Option<Credentials> {
        let keys = (secrets("AWS_ACCESS_KEY_ID"), secrets("AWS_SECRET_ACCESS_KEY"));
        if let (Some(access_key_id), Some(secret_access_key)) = keys {
            let session_token = secrets("AWS_SESSION_TOKEN");
            hide(&secret_access_key);
            session_token.iter().for_each(|token| hide(token));
            return Some(Credentials::Keys(Keys {
                access_key_id,
                secret_access_key,
                session_token,
            }));
        }
        let get = |name| setting(secrets, name);
        let arn = get("AWS_ROLE_ARN")?;
        let wanted = Wanted {
            token: "AWS_WEB_IDENTITY_TOKEN",
            file: Some("AWS_WEB_IDENTITY_TOKEN_FILE"),
            audience: Some("sts.amazonaws.com".into()),
        };
        Some(Credentials::Role(Role {
            arn,
            session: get("AWS_ROLE_SESSION_NAME").unwrap_or_else(|| "gesta".into()),
            endpoint: get("AWS_ENDPOINT_URL_STS").or_else(|| get("AWS_ENDPOINT_URL")),
            oidc: Oidc::find(secrets, &wanted)?,
        }))
    }

    pub fn region(&self) -> Result<&str, String> {
        let region = self.region.as_deref().or(self.default_region.as_deref());
        let region = region.ok_or("no region: set AWS_REGION, or name one in the program")?;
        // It becomes part of a host name.
        match region.bytes().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-') {
            true => Ok(region),
            false => Err(format!("{region:?} is not a region")),
        }
    }

    /// Ask the service for `action`, signed.
    pub async fn call(&self, action: &str, body: &Value) -> Result<Answer, String> {
        let region = self.region()?;
        let http = self.http()?;
        let call = async |keys: &Keys| {
            let request = self.request(region, action, &body.to_string(), keys)?;
            http.send(&request, transient).await
        };
        match &self.credentials {
            None if self.role_without_token => Err("AWS_ROLE_ARN is set, but there is no OIDC \
                token to assume the role with: set AWS_WEB_IDENTITY_TOKEN or \
                AWS_WEB_IDENTITY_TOKEN_FILE, or give a GitHub Actions job \
                permissions: id-token: write"
                .into()),
            None => Err("no credentials: set AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY (and \
                AWS_SESSION_TOKEN if they are temporary), or AWS_ROLE_ARN with an OIDC token"
                .into()),
            Some(Credentials::Keys(keys)) => {
                let answer = call(keys).await?;
                match refused(&answer) {
                    true => Err(format!(
                        "the key in AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY and \
                         AWS_SESSION_TOKEN was refused: {}",
                        error(&answer)
                    )),
                    false => Ok(answer),
                }
            }
            Some(Credentials::Role(role)) => {
                let assume = async || sts::assume(http, region, role).await;
                self.signed_in.call(assume, call, refused).await
            }
        }
    }

    fn request(
        &self,
        region: &str,
        action: &str,
        body: &str,
        keys: &Keys,
    ) -> Result<Request, String> {
        let Service { id, target, .. } = self.service;
        let url = endpoint(self.endpoint.as_deref(), id, region)?;
        let (host, path) = host_and_path(&url);
        let target = format!("{target}.{action}");
        let headers =
            vec![("content-type", CONTENT_TYPE), ("host", host), ("x-amz-target", &target)];
        let signed = Signed { method: "POST", path, headers, body: body.as_bytes() };
        let now = SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| d.as_secs());
        let mut request = Request::post(url.clone(), body)
            .named(format!("{id}:{action}"))
            .header("content-type", CONTENT_TYPE)
            .header("x-amz-target", &target);
        for (name, value) in sign(keys, region, id, now, &signed) {
            request = request.header(name, &value);
        }
        Ok(request)
    }

    fn http(&self) -> Result<&Http, String> {
        if let Some(http) = self.http.get() {
            return Ok(http);
        }
        let http = Http::new()?;
        Ok(self.http.get_or_init(|| http))
    }
}

const CONTENT_TYPE: &str = "application/x-amz-json-1.1";

/// A service's address: `given`, or AWS's for the region.
pub(crate) fn endpoint(given: Option<&str>, id: &str, region: &str) -> Result<String, String> {
    let own = format!("https://{id}.{region}.amazonaws.com");
    url(given.unwrap_or(&own), &[], &[]).map_err(|e| format!("AWS_ENDPOINT_URL: {e}"))
}

/// The `Host` header and the path a request to `url` is sent with.
fn host_and_path(url: &str) -> (&str, &str) {
    let rest = url.split_once("://").map_or(url, |(_, rest)| rest);
    let (host, path) = rest.split_at(rest.find('/').unwrap_or(rest.len()));
    (host.rsplit('@').next().unwrap_or(host), path)
}

/// What went wrong, as the service names it: `IncorrectKeyException`. Its status does not say: KMS
/// answers a missing key and throttling with 400 alike.
pub(crate) fn kind(answer: &Answer) -> String {
    let body: Value = answer.json().unwrap_or_default();
    let named = ["__type", "code"].iter().find_map(|field| body.get(field)?.as_str());
    let kind = named.or_else(|| answer.header("x-amzn-errortype")).unwrap_or_default();
    // `com.amazonaws.kms#NotFoundException`, or `NotFoundException:http://…`.
    let kind = kind.rsplit('#').next().unwrap_or(kind);
    kind.split(':').next().unwrap_or(kind).to_owned()
}

/// An error for `answer`: what the service calls it, and what it says.
pub(crate) fn error(answer: &Answer) -> String {
    let body: Value = answer.json().unwrap_or_default();
    let message = ["message", "Message"].iter().find_map(|field| body.get(field)?.as_str());
    let (kind, message) = (kind(answer), message.unwrap_or_default());
    answer.error(format!("{kind}: {message}").trim_matches([':', ' ']))
}

fn transient(answer: &Answer) -> bool {
    let busy = ["ThrottlingException", "RequestTimeoutException"];
    answer.status() >= 500 || (!answer.is_success() && busy.contains(&kind(answer).as_str()))
}

/// Whether AWS refused the key itself, rather than what it may do.
fn refused(answer: &Answer) -> bool {
    let kinds = [
        "ExpiredTokenException",
        "UnrecognizedClientException",
        "InvalidClientTokenId",
        "InvalidSignatureException",
    ];
    !answer.is_success() && kinds.contains(&kind(answer).as_str())
}
