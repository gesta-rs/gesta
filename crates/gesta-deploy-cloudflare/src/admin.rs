//! Discover a deployed application and enumerate its stored objects. The account API
//! never receives the bearer credential used for application requests.

use std::collections::BTreeSet;
use std::process::ExitCode;

use futures_util::stream::{self, StreamExt as _};
pub(crate) use gesta_deploy::admin::handles;
use gesta_deploy::admin::{self, Endpoint, Enumeration, Listing, Page, Pages, Selection};
use gesta_iac::{Resource, ResourceState, StageAddress, Status};
use gesta_iac_cloudflare::{Api, Request, Runner, WorkerScript, WorkerScriptAttrs, serving};
use serde_json::Value as Json;

use crate::vault::{WorkerPolicy, WorkerPolicyAttrs, namespace};

pub(crate) async fn run(runner: &Runner, args: &[String], admin_key: Option<&str>) -> ExitCode {
    admin::run_with(args, |selection| resolve(runner, selection, admin_key)).await
}

async fn resolve(
    runner: &Runner,
    selection: Selection,
    admin_key: Option<&str>,
) -> Result<Endpoint, String> {
    let (stage, secrets) = runner.stage(selection.stage.as_deref()).await?;
    let key = match admin_key {
        Some(name) => secrets.get(name).map_err(|e| e.to_string())?,
        None => None,
    };
    if let Some(url) = selection.url {
        return Ok(Endpoint { url, key, listing: None });
    }
    let api = Api::from_env();
    let rows = runner.read_state(&stage, &secrets, &api, selection.store.as_deref()).await?;
    let fqn = selection.worker.as_deref().or_else(|| runner.default_worker());
    let (script, mut attrs) = worker(rows, fqn, &stage)?;
    let url =
        attrs.url.take().ok_or_else(|| format!("the Worker of {stage} has no workers.dev URL"))?;
    let listing = match selection.enumeration {
        None => None,
        Some(Enumeration::Directory) => {
            let names = namespaces(&api, &attrs).await?;
            Some(Listing::Directory(objects(api, names)))
        }
        Some(Enumeration::Vault) => {
            let policy = WorkerPolicyAttrs::read(&attrs)?;
            let model = policy.vault_model.ok_or("no vault model in state")?;
            let physical = policy.vault_namespace.ok_or("no vault namespace in state")?;
            let provisioned = attrs
                .bindings
                .iter()
                .find(|b| b.name == PROVISIONED && b.kind == "plain_text")
                .and_then(|b| b.target.as_deref())
                .filter(|id| !id.is_empty())
                .ok_or("no vault provisioning id in state")?;
            let (_, version) = serving(&api, &attrs.name)
                .await
                .ok()
                .flatten()
                .ok_or("cannot verify the deployed vault namespace")?;
            verify_namespace(&script, &version, &physical, provisioned)?;
            Some(Listing::Vault {
                model,
                namespace: provisioned.to_owned(),
                pages: objects(api, vec![physical]),
            })
        }
    };
    Ok(Endpoint { url, key, listing })
}

/// Policy belongs to the applied props. A Durable Object class alone is never
/// evidence that a Worker speaks the application protocol. Do not mix props of
/// an interrupted deployment with attributes from an earlier deployment.
fn worker(
    rows: Vec<ResourceState>,
    fqn: Option<&str>,
    stage: &StageAddress,
) -> Result<(WorkerScript, WorkerScriptAttrs), String> {
    let mut chosen = None;
    for row in rows {
        if row.resource_type != WorkerScript::TYPE || fqn.is_some_and(|id| id != row.fqn) {
            continue;
        }
        if row.props.get("signed_tokens") != Some(&Json::Bool(true)) {
            continue;
        }
        let invalid = "cannot identify a signed application in the deployed state";
        if !matches!(row.status, Status::Created | Status::Updated | Status::Replaced) {
            return Err(
                "finish the interrupted Worker deployment before running admin commands".into()
            );
        }
        let script: WorkerScript = serde_json::from_value(row.props).map_err(|_| invalid)?;
        let attrs: WorkerScriptAttrs =
            serde_json::from_value(row.attrs.ok_or(invalid)?).map_err(|_| invalid)?;
        let policy = WorkerPolicy::read(&script).map_err(|_| invalid)?;
        let deployed = WorkerPolicyAttrs::read(&attrs).map_err(|_| invalid)?;
        if !policy.signed_tokens
            || policy.vault_model != deployed.vault_model
            || script.durable_object_classes.is_empty()
            || !script
                .durable_object_classes
                .iter()
                .all(|class| attrs.durable_object_classes.contains(class))
            || !attrs.secrets.iter().any(|name| name == "GESTA_TOKEN_KEY")
        {
            return Err(invalid.into());
        }
        if chosen.is_some() {
            return Err(format!("{stage} has several model Workers: pass --worker"));
        }
        chosen = Some((script, attrs));
    }
    chosen.ok_or_else(|| format!("{stage} has no matching deployed model Worker"))
}

const PROVISIONED: &str = "GESTA_VAULT_NAMESPACE";

fn verify_namespace(
    script: &WorkerScript,
    version: &Json,
    physical: &str,
    provisioned: &str,
) -> Result<(), String> {
    let matches = version.get("bindings").and_then(Json::as_array).is_some_and(|bindings| {
        bindings.iter().any(|b| {
            b.get("type").and_then(Json::as_str) == Some("plain_text")
                && b.get("name").and_then(Json::as_str) == Some(PROVISIONED)
                && b.get("text").and_then(Json::as_str) == Some(provisioned)
        })
    });
    if !matches || namespace(version, script).as_deref() != Some(physical) {
        return Err("the deployed vault namespace changed; re-establish coverage".into());
    }
    Ok(())
}

/// Every class must have exactly one local namespace. A truncated namespace list
/// cannot turn a partial seed into a success.
async fn namespaces(api: &Api, worker: &WorkerScriptAttrs) -> Result<Vec<String>, String> {
    let namespaces = api
        .list(&Request::get("/workers/durable_objects/namespaces"))
        .await
        .map_err(|_| "cannot list Durable Object namespaces")?;
    let mut ours = Vec::new();
    for class in &worker.durable_object_classes {
        let mut matching = namespaces.iter().filter(|ns| {
            ns.get("script").and_then(Json::as_str) == Some(&worker.name)
                && ns.get("class").and_then(Json::as_str) == Some(class)
        });
        let id = matching
            .next()
            .and_then(|ns| ns.get("id"))
            .and_then(Json::as_str)
            .filter(|id| !id.is_empty())
            .ok_or("the account has no Durable Object namespace for a deployed class")?;
        if matching.next().is_some() || ours.iter().any(|other| other == id) {
            return Err("ambiguous Durable Object namespace".into());
        }
        ours.push(id.to_owned());
    }
    Ok(ours)
}

fn objects(api: Api, names: Vec<String>) -> Pages {
    stream::iter(names)
        .flat_map(move |namespace| {
            let api = api.clone();
            stream::try_unfold(Cursor::default(), move |mut cursor| {
                let result = cursor.request(&namespace);
                let api = api.clone();
                async move {
                    let Some(request) = result else { return Ok(None) };
                    let page =
                        api.send(&request).await.map_err(|_| "could not list the namespace")?;
                    Ok(Some((cursor.accept(page)?, cursor)))
                }
            })
        })
        .boxed_local()
}

/// The page size asked of the Durable Object listing (the API's largest).
const LIST_LIMIT: u32 = 10_000;
fn object_id(id: &str) -> bool {
    id.len() == 64 && id.bytes().all(|c| c.is_ascii_hexdigit())
}

/// A truncated or looping listing must never look like a successful inventory.
#[derive(Default)]
struct Cursor {
    cursor: Option<String>,
    seen: BTreeSet<String>,
    done: bool,
}

impl Cursor {
    fn request(&self, namespace: &str) -> Option<Request> {
        if self.done {
            return None;
        }
        let mut request =
            Request::get(format!("/workers/durable_objects/namespaces/{namespace}/objects"))
                .query("limit", LIST_LIMIT);
        if let Some(cursor) = &self.cursor {
            request = request.query("cursor", cursor);
        }
        Some(request)
    }

    fn accept(&mut self, body: Json) -> Result<Page, String> {
        let malformed = "malformed Durable Object listing";
        let listed = body.get("result").and_then(Json::as_array).ok_or(malformed)?;
        let info = body.get("result_info").and_then(Json::as_object).ok_or(malformed)?;
        if info.get("count").and_then(Json::as_u64) != Some(listed.len() as u64) {
            return Err(malformed.into());
        }
        let mut ids = Vec::new();
        let mut empty = 0;
        for object in listed {
            let id = object.get("id").and_then(Json::as_str).ok_or(malformed)?;
            match object.get("hasStoredData").and_then(Json::as_bool) {
                Some(false) => empty += 1,
                Some(true) if object_id(id) => ids.push(id.to_owned()),
                _ => return Err(malformed.into()),
            }
        }
        match info.get("cursor") {
            Some(Json::String(next)) if !next.is_empty() => {
                if listed.is_empty() || !self.seen.insert(next.clone()) {
                    return Err("empty page or repeated Durable Object cursor".into());
                }
                self.cursor = Some(next.clone());
            }
            Some(Json::Null | Json::String(_)) => self.done = true,
            _ => return Err(malformed.into()),
        }
        Ok(Page { ids, empty })
    }
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;
    use std::rc::Rc;
    use std::time::Duration;

    use futures_util::future::LocalBoxFuture;
    use gesta_iac_cloudflare::{Response, Transport};
    use serde_json::json;

    use super::*;

    fn row(fqn: &str, signed: bool) -> ResourceState {
        serde_json::from_value(json!({
            "format": 1, "fqn": fqn, "resource_type": WorkerScript::TYPE, "instance_id": "i",
            "status": "created",
            "props": {
                "main_module": "index.js", "modules": [], "compatibility_date": "2026-01-01",
                "durable_object_classes": ["BankDomain"], "signed_tokens": signed,
            },
            "attrs": {
                "name": fqn, "url": "https://app.example.org",
                "durable_object_classes": ["BankDomain"], "secrets": ["GESTA_TOKEN_KEY"],
            },
        }))
        .unwrap()
    }

    #[test]
    fn only_a_signed_application_can_receive_an_admin_key() {
        let stage = StageAddress::in_default("bank", "m8").unwrap();
        let counter = row("counter", false);
        let mut recorder = row("recorder", false);
        recorder.props["durable_object_classes"] = json!([]);
        let mut rows = vec![row("api", true), counter, recorder];
        assert_eq!(worker(rows.clone(), None, &stage).unwrap().1.name, "api");
        for id in ["counter", "recorder", "missing"] {
            assert!(worker(rows.clone(), Some(id), &stage).is_err());
        }
        rows.push(row("second", true));
        assert!(worker(rows.clone(), None, &stage).unwrap_err().contains("--worker"));
        assert_eq!(worker(rows, Some("second"), &stage).unwrap().1.name, "second");
        assert!(worker(Vec::new(), None, &stage).is_err());
    }

    #[test]
    fn admin_requires_the_exact_worker_type_and_legacy_name() {
        let stage = StageAddress::in_default("bank", "dev").unwrap();
        let mut queue = row("api/worker", true);
        queue.resource_type = gesta_iac_cloudflare::Queue::TYPE.into();
        let rows = vec![queue, row("worker", true)];
        assert!(worker(rows, Some("api/worker"), &stage).is_err());
        let rows = vec![row("worker", true), row("api/worker", true)];
        let (_, attrs) = worker(rows, Some("api/worker"), &stage).unwrap();
        assert_eq!(attrs.name, "api/worker");
    }

    #[test]
    fn neither_a_downgrade_nor_an_interrupted_upgrade_is_a_deployed_application() {
        let stage = StageAddress::in_default("bank", "dev").unwrap();
        let mut downgraded = row("api", true);
        downgraded.props.as_object_mut().unwrap().remove("signed_tokens");
        let mut unsigned = row("api", true);
        unsigned.attrs.as_mut().unwrap()["secrets"] = json!([]);
        let mut pending = row("api", true);
        pending.status = Status::Updating;
        let mut unknown = row("api", true);
        unknown.props["future_policy"] = json!(true);
        for invalid in [downgraded, unsigned, pending, unknown] {
            assert!(worker(vec![invalid], Some("api"), &stage).is_err());
        }
    }

    #[test]
    fn restored_or_reprovisioned_objects_cannot_use_an_old_inventory() {
        let script = WorkerScript::new(
            gesta_iac_cloudflare::Module::text("index.js", "export class BankDomain {}"),
            "2026-01-01",
        )
        .durable_object("DOMAIN", "BankDomain");
        let version = json!({ "bindings": [
            { "type": "durable_object_namespace", "name": "DOMAIN", "class_name": "BankDomain", "namespace_id": "live" },
            { "type": "plain_text", "name": PROVISIONED, "text": "current" },
        ] });
        assert!(verify_namespace(&script, &version, "restored", "current").is_err());
        assert!(verify_namespace(&script, &version, "live", "previous").is_err());
        assert!(verify_namespace(&script, &version, "live", "current").is_ok());
    }

    /// The account's listing: one namespace of ours with 250 stored objects over two pages, an
    /// object that stored nothing, and a namespace of another script.
    struct Listing {
        seen: Rc<RefCell<Vec<Request>>>,
    }

    impl Transport for Listing {
        fn send<'a>(&'a self, r: &'a Request) -> LocalBoxFuture<'a, Result<Response, String>> {
            self.seen.borrow_mut().push(r.clone());
            let cursor = r.query.iter().find(|(k, _)| k == "cursor").map(|(_, v)| v.as_str());
            let objects = |from: u32, to: u32| {
                (from..to).map(|i| json!({ "id": format!("{i:064x}"), "hasStoredData": true }))
            };
            let body = match (r.path.as_str(), cursor) {
                ("/workers/durable_objects/namespaces", _) => json!({
                    "success": true,
                    "result": [
                        { "id": "ns-other", "script": "someone-else", "class": "BankDomain" },
                        { "id": "ns-ours", "script": "bank-m8-api-i", "class": "BankDomain" },
                    ],
                    "result_info": { "page": 1, "total_pages": 1 },
                }),
                ("/workers/durable_objects/namespaces/ns-ours/objects", None) => json!({
                    "success": true,
                    "result": objects(0, 150).chain([json!({ "id": "e", "hasStoredData": false })])
                        .collect::<Vec<_>>(),
                    "result_info": { "count": 151, "cursor": "c1" },
                }),
                ("/workers/durable_objects/namespaces/ns-ours/objects", Some("c1")) => json!({
                    "success": true,
                    "result": objects(150, 250).collect::<Vec<_>>(),
                    "result_info": { "count": 100, "cursor": "" },
                }),
                (path, _) => panic!("unexpected request to {path}"),
            };
            Box::pin(async move { Ok(Response { status: 200, body, retry_after: None }) })
        }
        fn sleep(&self, _: Duration) -> LocalBoxFuture<'static, ()> {
            Box::pin(async {})
        }
    }

    #[test]
    fn lists_only_stored_objects_of_the_selected_worker_across_pages() {
        let seen = Rc::new(RefCell::new(Vec::new()));
        let api = Api::new(Listing { seen: seen.clone() });
        let attrs = serde_json::from_value(row("bank-m8-api-i", true).attrs.unwrap()).unwrap();
        pollster::block_on(async {
            let names = namespaces(&api, &attrs).await.unwrap();
            let mut pages = objects(api, names);
            let first = pages.next().await.unwrap().unwrap();
            let second = pages.next().await.unwrap().unwrap();
            assert!(pages.next().await.is_none());
            assert_eq!((first.empty, second.empty), (1, 0));
            let ids = first.ids.into_iter().chain(second.ids);
            assert!(ids.eq((0..250).map(|id| format!("{id:064x}"))));
        });
        assert!(seen.borrow().iter().all(|r| !r.path.contains("ns-other")));
    }

    #[test]
    fn an_omitted_page_or_repeated_cursor_blocks_inventory() {
        struct Broken(Json);
        impl Transport for Broken {
            fn send<'a>(
                &'a self,
                request: &'a Request,
            ) -> LocalBoxFuture<'a, Result<Response, String>> {
                let page = json!({
                    "result": [{"id": "a".repeat(64), "hasStoredData": true}],
                    "result_info": {"cursor": "again", "count": 1},
                });
                let later = request.query.iter().any(|(name, _)| name == "cursor");
                let body = if later && !self.0.is_null() { self.0.clone() } else { page };
                Box::pin(async move { Ok(Response { status: 200, body, retry_after: None }) })
            }

            fn sleep(&self, _: Duration) -> LocalBoxFuture<'static, ()> {
                Box::pin(async {})
            }
        }
        for second in [
            Json::Null,
            json!({"result_info":{"cursor":""}}),
            json!({"result":[], "result_info":{"cursor":""}}),
            json!({"result":[],"result_info":{"cursor":"","count":1}}),
            json!({"result":[{"id":"unknown"}],"result_info":{"cursor":""}}),
        ] {
            let api = Api::new(Broken(second));
            pollster::block_on(async {
                let mut pages = objects(api, vec!["ns".into()]);
                assert!(pages.next().await.unwrap().is_ok());
                assert!(pages.next().await.unwrap().is_err());
            });
        }
    }

    #[test]
    fn seed_refuses_a_worker_with_no_namespace() {
        let api = Api::new(Listing { seen: Rc::default() });
        let attrs: WorkerScriptAttrs = serde_json::from_value(
            json!({ "name": "bank-m8-gone-i", "durable_object_classes": ["BankDomain"] }),
        )
        .unwrap();
        let result = pollster::block_on(namespaces(&api, &attrs));
        assert!(result.unwrap_err().contains("no Durable Object namespace"));
    }
}
