//! The account's state Worker: what `state init` deploys, how `cloudflare[:NAME]` finds it, and
//! what `state list` and `state destroy` read, against the fake account and an in-process store.

#[path = "../../gesta-iac-cloudflare/tests/support/mod.rs"]
mod support;

use std::sync::{Arc, Mutex};

use futures_util::future::LocalBoxFuture;
use gesta_iac::secrets::Secrets;
use gesta_iac::{Secret, StateStore, StoreBackend, StoreChoice, StoreError, StoreOpener};
use gesta_iac_cloudflare::{Bundle, Module};
use gesta_state::http::{Request, Response};
use gesta_state::server::Server;
use gesta_state_client::{
    Connect, DurableStateStore, STATE_TOKEN, StateTransport, probe, stage_summaries,
};
use gesta_state_cloudflare::{
    Opener, deploy_state_worker, destroy_refusal, state_url, state_worker,
};
use pollster::FutureExt as _;
use serde_json::json;
use support::*;

const TOKEN: &str = "remote-test-token";

/// What worker-build makes of `gesta-state-worker`, as far as a deploy can tell.
fn bundle(exports: &[&str]) -> Bundle {
    Bundle {
        main_module: "index.js".into(),
        modules: vec![
            Module::text("index.js", "export class StateStage {} export class StateIndex {}"),
            Module::text("index_bg.wasm", "\0asm"),
        ],
        exports: exports.iter().map(|e| (*e).to_owned()).collect(),
    }
}

#[test]
fn init_deploys_the_named_state_worker_and_a_second_init_upgrades_it_in_place() {
    let world = World::default();
    let api = world.api();
    let token = Secret::new(STATE_TOKEN, "s3cret-token");
    let script = state_worker(bundle(&["StateStage", "StateIndex"]), Some("team"), &token, 30);
    deploy_state_worker(&api, script.unwrap()).block_on().unwrap();
    let scripts = world.cloud.scripts.borrow().clone();
    assert_eq!(scripts.keys().collect::<Vec<_>>(), ["gesta-state-team"]);
    let deployed = &scripts["gesta-state-team"];
    let classes = world.cloud.classes_of("gesta-state-team");
    let classes: Vec<&str> = classes.iter().map(String::as_str).collect();
    assert_eq!(classes, ["StateIndex", "StateStage"]);
    let secrets: Vec<&str> = deployed.secrets.iter().map(String::as_str).collect();
    assert_eq!(secrets, [STATE_TOKEN]);
    assert!(deployed.workers_dev);
    let var = json!({ "type": "plain_text", "name": "GESTA_STATE_HISTORY_DAYS", "text": "30" });
    assert!(deployed.bindings.contains(&var), "{:?}", deployed.bindings);
    for (binding, class) in [("STATE_STAGE", "StateStage"), ("STATE_INDEX", "StateIndex")] {
        let namespace =
            json!({ "type": "durable_object_namespace", "name": binding, "class_name": class });
        assert!(deployed.bindings.contains(&namespace), "{:?}", deployed.bindings);
    }

    // Any machine can upgrade it: nothing is kept between inits.
    let script = state_worker(bundle(&["StateStage", "StateIndex"]), Some("team"), &token, 90);
    deploy_state_worker(&api, script.unwrap()).block_on().unwrap();
    let scripts = world.cloud.scripts.borrow().clone();
    assert_eq!(scripts.len(), 1);
    let var = json!({ "type": "plain_text", "name": "GESTA_STATE_HISTORY_DAYS", "text": "90" });
    assert!(scripts["gesta-state-team"].bindings.contains(&var));

    let unnamed = state_worker(bundle(&["StateStage", "StateIndex"]), None, &token, 30).unwrap();
    assert_eq!(unnamed.name.as_deref(), Some("gesta-state"));
    let missing = state_worker(bundle(&["StateStage"]), None, &token, 30).unwrap_err();
    assert_eq!(missing, "the state Worker's build does not export StateIndex");
    let short = state_worker(bundle(&["StateStage", "StateIndex"]), None, &token, 0).unwrap_err();
    assert_eq!(short, "--history-days is 1 to 3650; got 0");
}

#[test]
fn init_takes_over_a_state_worker_deployed_before_fqn_tags_and_refuses_one_gesta_did_not_make() {
    let world = World::default();
    let token = Secret::new(STATE_TOKEN, "s3cret-token");
    let init = |name| {
        let script = state_worker(bundle(&["StateStage", "StateIndex"]), Some(name), &token, 30);
        deploy_state_worker(&world.api(), script.unwrap()).block_on()
    };

    // Before M11, uploads carried three tags and no fqn: still this stage's Worker.
    let old = Script::outside(&["gesta", "gesta:stack:gesta", "gesta:stage:state"]);
    world.cloud.scripts.borrow_mut().insert("gesta-state-team".into(), old);
    world.cloud.add_namespace("gesta-state-team", "StateIndex");
    world.cloud.add_namespace("gesta-state-team", "StateStage");
    init("team").unwrap();
    let tags = world.cloud.scripts.borrow()["gesta-state-team"].tags.clone();
    assert_eq!(&tags[..4], ["gesta", "gesta:stack:gesta", "gesta:stage:state", "gesta:fqn:worker"]);
    assert!(tags[4].starts_with("gesta:instance:"), "{tags:?}");

    // A script under the name with no markers is someone else's: init leaves it alone.
    world.cloud.scripts.borrow_mut().insert("gesta-state-theirs".into(), Script::outside(&[]));
    let error = init("theirs").unwrap_err();
    assert_eq!(
        error,
        "the Worker gesta-state-theirs was not deployed by state init (it has no gesta \
         markers); leave it alone and name another store: --state cloudflare:NAME"
    );
    let script = &world.cloud.scripts.borrow()["gesta-state-theirs"];
    assert_eq!(script.etag, "etag-outside");
}

#[test]
fn a_named_store_is_its_script_on_the_accounts_subdomain() {
    let world = World::default();
    let api = world.api();
    assert_eq!(state_url(&api, None).block_on().unwrap(), "https://gesta-state.acme.workers.dev");
    assert_eq!(
        state_url(&api, Some("team")).block_on().unwrap(),
        "https://gesta-state-team.acme.workers.dev"
    );
}

/// Carries requests to an in-process store, or answers every one with `status`.
#[derive(Clone)]
struct InProcess {
    server: Arc<Mutex<Server>>,
    status: Option<u16>,
}

impl StateTransport for InProcess {
    fn send<'a>(&'a self, request: &'a Request) -> LocalBoxFuture<'a, Result<Response, String>> {
        Box::pin(async move {
            Ok(match self.status {
                Some(status) => Response {
                    status,
                    content_type: "text/html".into(),
                    body: b"<html>not here</html>".to_vec(),
                },
                None => self.server.lock().unwrap().serve(request),
            })
        })
    }

    fn sleep(&self, _: std::time::Duration) -> LocalBoxFuture<'static, ()> {
        Box::pin(async {})
    }
}

fn store(server: &Arc<Mutex<Server>>, status: Option<u16>) -> DurableStateStore {
    let transport = InProcess { server: server.clone(), status };
    let connect: Connect = {
        let transport = transport.clone();
        Arc::new(move || Box::new(transport.clone()))
    };
    DurableStateStore::new(transport, connect, TOKEN)
}

#[test]
fn opening_probes_the_store_and_says_how_to_deploy_a_missing_one() {
    let server = Arc::new(Mutex::new(Server::new(TOKEN)));
    let team = "cloudflare:team".parse().unwrap();
    probe(&store(&server, None), &team).block_on().unwrap();
    let world = World::default();
    let opener = Opener::new(world.api());
    let secrets = Secrets::prepare(Vec::new()).block_on().unwrap();
    let missing = opener.open(&team, &secrets).block_on().err().unwrap();
    assert_eq!(
        missing.to_string(),
        "the state Worker gesta-state-team does not answer: deploy it with state init \
         --state cloudflare:team"
    );
}

#[test]
fn destroy_yes_never_contacts_a_foreign_worker_or_deletes_it() {
    let world = World::default();
    let secrets = Secrets::prepare(Vec::new()).block_on().unwrap();
    let team = "cloudflare:team".parse().unwrap();
    let opener = Opener::new(world.api());
    let name = "gesta-state-team";
    for tags in [
        &[][..],
        &["gesta", "gesta:stack:other", "gesta:stage:state"],
        &["gesta", "gesta:stack:gesta", "gesta:stage:state", "gesta:fqn:other"],
        &["gesta", "gesta:stack:gesta", "gesta:stage:state", "gesta:stage:other"],
    ] {
        let foreign = Script::outside(tags);
        world.cloud.scripts.borrow_mut().insert(name.into(), foreign.clone());
        let error = opener
            .command(&team, &secrets, &["destroy".into(), "--yes".into()])
            .block_on()
            .unwrap_err();
        assert!(error.contains("not owned"), "{error}");
        assert_eq!(world.cloud.scripts.borrow()[name], foreign);
    }
}

#[test]
fn invalid_or_non_cloudflare_selectors_do_not_reach_the_account() {
    let world = World::default();
    let opener = Opener::new(world.api());
    let secrets = Secrets::prepare(Vec::new()).block_on().unwrap();
    for text in [
        "local",
        "https://state.example.com",
        "cloudflare:-team",
        "cloudflare:team-",
        "cloudflare:BAD",
        "cloudflare:team/key",
    ] {
        let Ok(choice) = text.parse() else { continue };
        let error = opener
            .command(&choice, &secrets, &["destroy".into(), "--yes".into()])
            .block_on()
            .unwrap_err();
        assert!(!error.contains(text), "{error}");
    }
    let max = format!("cloudflare:{}", "x".repeat(48));
    opener.validate(&max.parse().unwrap()).unwrap();
    assert!(opener.validate(&format!("{max}x").parse().unwrap()).is_err());
    assert_eq!(world.cloud.request_count(), 0);
}

#[test]
fn list_reads_every_stage_and_destroy_is_refused_while_one_holds_rows() {
    let server = Arc::new(Mutex::new(Server::new(TOKEN)));
    server.lock().unwrap().set_now(1_000_000);
    let client = store(&server, None);
    assert!(stage_summaries(&client).block_on().unwrap().is_empty());
    assert_eq!(destroy_refusal(&[]), None);

    let (web, idle) = (stage_address("web", "prod"), stage_address("ops", "dev"));
    for stage in [&web, &idle] {
        let lock = client.lock(stage, "test").block_on().unwrap();
        if stage == &web {
            client.put(stage, "site", b"row").block_on().unwrap();
            client.put(stage, "db", b"row").block_on().unwrap();
        }
        lock.close().block_on().unwrap();
    }
    let summaries = stage_summaries(&client).block_on().unwrap();
    let rows: Vec<(String, u64)> =
        summaries.iter().map(|(s, sum)| (s.to_string(), sum.rows)).collect();
    assert_eq!(rows, [("default/ops/dev".into(), 0), ("default/web/prod".into(), 2)]);
    assert_eq!(
        destroy_refusal(&summaries).as_deref(),
        Some(
            "1 stage still holds state: default/web/prod (2 rows). Destroy its resources or \
             migrate it first; state destroy deletes every stage's state and log"
        )
    );

    let lock = client.lock(&web, "test").block_on().unwrap();
    for fqn in ["site", "db"] {
        client.delete(&web, fqn).block_on().unwrap();
    }
    lock.close().block_on().unwrap();
    assert_eq!(destroy_refusal(&stage_summaries(&client).block_on().unwrap()), None);
    let error = stage_summaries(&store(&server, Some(401))).block_on().unwrap_err();
    assert!(matches!(error, StoreError::Unauthorized), "{error}");
}

fn stage_address(stack: &str, stage: &str) -> gesta_iac::StageAddress {
    gesta_iac::StageAddress::in_default(stack, stage).unwrap()
}

/// `state list`'s calls against the state Worker under `wrangler dev`.
#[test]
#[ignore = "needs the state Worker under wrangler dev"]
fn http_list_reads_the_stages_the_worker_has_seen() {
    let url = std::env::var("GESTA_STATE_URL").expect("set GESTA_STATE_URL");
    let token = std::env::var("GESTA_STATE_TOKEN").expect("set GESTA_STATE_TOKEN");
    let runtime =
        tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap();
    let _inside = runtime.enter();
    let client = DurableStateStore::http(&url, token);
    let local = StoreChoice::Url(url.clone());
    probe(&client, &local).block_on().unwrap();
    let stage = stage_address("listed", &format!("s{}", std::process::id()));
    let lock = client.lock(&stage, "list test").block_on().unwrap();
    client.put(&stage, "site", b"row").block_on().unwrap();
    let summaries = stage_summaries(&client).block_on().unwrap();
    let (_, summary) = summaries.iter().find(|(s, _)| s == &stage).expect("the stage is listed");
    assert_eq!((summary.rows, summary.holder.as_deref()), (1, Some("list test")));
    assert!(destroy_refusal(&summaries).is_some());
    client.delete(&stage, "site").block_on().unwrap();
    lock.close().block_on().unwrap();
    let wrong = DurableStateStore::http(&url, "not-the-token");
    assert!(matches!(stage_summaries(&wrong).block_on(), Err(StoreError::Unauthorized)));
}
