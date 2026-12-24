//! `AssumeRoleWithWebIdentity`: an OIDC token for a temporary key.

use gesta_iac::http::{Answer, Http, Request, form};
use gesta_iac::oidc::Oidc;
use gesta_iac::secrets::hide;

use crate::client::endpoint;
use crate::sigv4::Keys;

/// A role to assume.
pub(crate) struct Role {
    pub arn: String,
    pub session: String,
    pub endpoint: Option<String>,
    pub oidc: Oidc,
}

pub(crate) async fn assume(http: &Http, region: &str, role: &Role) -> Result<Keys, String> {
    let token = role.oidc.token(http).await?;
    let body = form(&[
        ("Action", "AssumeRoleWithWebIdentity"),
        ("Version", "2011-06-15"),
        ("RoleArn", &role.arn),
        ("RoleSessionName", &role.session),
        ("WebIdentityToken", &token),
    ]);
    // The token is the proof: this request carries no signature.
    let request = Request::post(endpoint(role.endpoint.as_deref(), "sts", region)?, body)
        .named("sts:AssumeRoleWithWebIdentity")
        .header("content-type", "application/x-www-form-urlencoded");
    let answer = http.send(&request, transient).await?;
    let xml = String::from_utf8_lossy(answer.body());
    if !answer.is_success() {
        let text = |name| element(&xml, name).unwrap_or_default();
        return Err(answer.error(&format!("{}: {}", text("Code"), text("Message"))));
    }
    let missing = || "sts:AssumeRoleWithWebIdentity answered no credentials".to_owned();
    let credentials = element(&xml, "Credentials").ok_or_else(missing)?;
    let text = |name| element(credentials, name).map(str::to_owned).ok_or_else(missing);
    let secret_access_key = text("SecretAccessKey")?;
    let session_token = text("SessionToken")?;
    hide(&secret_access_key);
    hide(&session_token);
    let access_key_id = text("AccessKeyId")?;
    Ok(Keys { access_key_id, secret_access_key, session_token: Some(session_token) })
}

fn transient(answer: &Answer) -> bool {
    let xml = String::from_utf8_lossy(answer.body());
    let code = element(&xml, "Code");
    let busy = code.is_some_and(|c| matches!(c, "IDPCommunicationError" | "Throttling"));
    answer.status() >= 500 || (!answer.is_success() && busy)
}

/// What the first element called `name` holds. STS answers only XML, and what is read of it (a
/// key's three parts, an error) has no attributes, and no escapes that matter.
fn element<'a>(xml: &'a str, name: &str) -> Option<&'a str> {
    let (_, rest) = xml.split_once(&format!("<{name}>"))?;
    let (text, _) = rest.split_once(&format!("</{name}>"))?;
    Some(text.trim())
}
