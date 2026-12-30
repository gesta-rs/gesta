//! Model deployments and safety checks against the same account as the plain Worker tests.

#[path = "../../gesta-iac-cloudflare/tests/support/mod.rs"]
mod support;

use std::cell::RefCell;
use std::collections::VecDeque;
use std::rc::Rc;

use futures_util::future::LocalBoxFuture;
use gesta_core::bindings::{Binding, Queue as QueueOf, Sqlite};
use gesta_core::{BindingKind, Dialect, Manifest, RequiredBinding, VaultManifest};
use gesta_deploy_cloudflare::{DomainGuard, DomainWorker, RotationReader};
use gesta_iac::{
    Action, Engine, MemoryStore, Plan, PlanOptions, Secret, Stack, StateStore, StepResult, Verdict,
};
use gesta_iac_cloudflare::{
    ALIAS_MODULE, Bundle, D1Database, Hyperdrive, Module, Queue, WorkerLogs, WorkerScript,
    WorkerTraces,
};
use pollster::FutureExt as _;
use serde_json::{Value as Json, json};
use support::*;

/// A signing key for fake-account deployments, independent of the vault fixtures.
const TOKEN_KEY: &str = "avmCGh1uVCoP4zswYCnaCZGK2SWyyo_3XiL8_cCR76Y";

fn token_key() -> gesta_iac::Secret {
    gesta_iac::Secret::new("GESTA_TOKEN_KEY", TOKEN_KEY)
}

fn guarded(world: &World) -> Engine<&MemoryStore> {
    world.engine_on(&world.store, &world.api().with_guard(DomainGuard::new(None)))
}

const REFRESH: PlanOptions = PlanOptions { refresh: true, adopt: false };

fn plain() -> WorkerScript {
    WorkerScript::new(
        Module::text("index.js", "export class NewDomain {}\nexport default {}"),
        "2026-11-01",
    )
    .durable_object("DOMAIN", "NewDomain")
}

fn domain() -> DomainWorker {
    DomainWorker::from_bundle(renamed_manifest(), bundle("NewDomain"))
        .secret("GESTA_TOKEN_KEY", token_key())
}

fn signed(stack: &mut Stack) {
    domain().add(stack, "api");
}

fn downgrade(stack: &mut Stack) {
    stack.add("api", plain());
}

fn no_writes_since(world: &World, index: usize) {
    let requests = world.cloud.requests.borrow();
    let sent = &requests[index..];
    assert!(sent.iter().all(|request| request.starts_with("GET ")), "{sent:?}");
}

fn refusal(result: Result<(Plan, gesta_iac::Report), gesta_iac::Error>) -> String {
    let error = match result {
        Err(error) => error.to_string(),
        Ok((_, report)) => report
            .steps
            .into_iter()
            .find_map(|step| match step.result {
                StepResult::Failed(error) => Some(error),
                _ => None,
            })
            .expect("unsafe deployment succeeded"),
    };
    assert!(!error.contains("outside-sink") && !error.contains(TOKEN_KEY));
    error
}

#[test]
fn active_capture_is_refused_at_plan_time_even_at_zero_sampling() {
    for signal in ["logs", "traces"] {
        let world = World::default();
        let program = |stack: &mut Stack| {
            let worker = domain().observability(true);
            if signal == "logs" {
                worker.logs(WorkerLogs::new(true).sampling_rate(0.0).invocation_logs(false))
            } else {
                worker.traces(
                    WorkerTraces::new(true).sampling_rate(0.0).destinations(["outside-sink"]),
                )
            }
            .add(stack, "api");
        };
        let result = run(&guarded(&world), Some(&program));
        assert!(result.is_err());
        assert!(refusal(result).contains(signal));
        no_writes_since(&world, 0);
    }
}

#[test]
fn a_guarded_adoption_refuses_an_export_the_plain_provider_preserves() {
    // DomainWorker derives names. Use its signing policy on a fixed-name declaration
    // so --adopt sees the same unmarked Worker as the generic provider test.
    let mut declaration = Stack::new(stage());
    signed(&mut declaration);
    let signed: WorkerScript =
        serde_json::from_value(declaration.resources()[0].props.clone()).unwrap();
    let program = |stack: &mut Stack| {
        let mut worker = plain().name("site").secret("GESTA_TOKEN_KEY", token_key());
        worker.policy = signed.policy.clone();
        stack.add("api", worker);
    };
    let adopt = PlanOptions { refresh: false, adopt: true };
    let world = World::default();
    world.cloud.scripts.borrow_mut().insert("site".into(), Script::exporting());
    let error = refusal(run_with(&guarded(&world), Some(&program), adopt));
    assert!(error.contains("traces"));
    no_writes_since(&world, 0);

    world.cloud.scripts.borrow_mut().get_mut("site").unwrap().observability_fields["traces"]["enabled"] =
        json!(false);
    let safe = world.cloud.scripts.borrow()["site"].observability_fields.clone();
    let (plan, report) = run_with(&guarded(&world), Some(&program), adopt).unwrap();
    assert_eq!(plan.steps()[0].action, Action::Adopt);
    assert!(report.succeeded());
    assert_eq!(world.cloud.observability_patches.get(), 0);
    assert_eq!(world.cloud.scripts.borrow()["site"].observability_fields, safe);
    assert!(!deploy(&world, &program).has_changes());
}

#[test]
fn a_guarded_adoption_can_disable_inherited_capture_but_not_guess_unreadable_fields() {
    let world = World::default();
    let mut declaration = Stack::new(stage());
    signed(&mut declaration);
    let signed: WorkerScript =
        serde_json::from_value(declaration.resources()[0].props.clone()).unwrap();
    let program = |stack: &mut Stack| {
        let mut worker = plain().name("site").secret("GESTA_TOKEN_KEY", token_key());
        worker.policy = signed.policy.clone();
        stack.add("api", worker.traces(WorkerTraces::new(false)));
    };
    let adopt = PlanOptions { refresh: false, adopt: true };
    for malformed in [
        json!({"logs": null}),
        json!({"traces":{"enabled":"false"}}),
        json!({"logs":{"enabled":false,"destinations":null}}),
        json!({"logs":{"enabled":false},"issues":{"enabled":true}}),
    ] {
        let mut outside = Script::exporting();
        outside.observability_fields = malformed;
        world.cloud.scripts.borrow_mut().insert("site".into(), outside);
        refusal(run_with(&guarded(&world), Some(&program), adopt));
        no_writes_since(&world, 0);
    }
    world.cloud.scripts.borrow_mut().insert("site".into(), Script::exporting());
    let (_, report) = run_with(&guarded(&world), Some(&program), adopt).unwrap();
    assert!(report.succeeded());
    let worker = &world.cloud.scripts.borrow()["site"];
    assert_eq!(worker.observability_fields["traces"]["enabled"], false);
    assert_eq!(worker.observability_fields["traces"]["destinations"], json!(["outside-sink"]));
}

#[test]
fn a_new_shell_and_a_resumed_upload_both_need_worker_level_evidence() {
    let world = World::default();
    world.cloud.before("POST /workers/workers", |cloud| cloud.omit_observability.set(true));
    refusal(run(&guarded(&world), Some(&signed)));
    let name = world.cloud.script_named("app-test-api");
    assert!(deployed_api(&world).version.is_none());
    world.cloud.omit_observability.set(false);
    world.cloud.scripts.borrow_mut().get_mut(&name).unwrap().observability_fields =
        Script::exporting().observability_fields;
    let start = world.cloud.request_count();
    assert!(refusal(run(&guarded(&world), Some(&signed))).contains("traces"));
    no_writes_since(&world, start);
    assert!(deployed_api(&world).version.is_none());
}

#[test]
fn inherited_capture_blocks_drift_refresh_and_an_unrefreshed_update_without_takeover() {
    for signal in ["logs", "traces"] {
        let world = World::default();
        deploy(&world, &signed);
        let name = world.cloud.script_named("app-test-api");
        let shell = deployed_api(&world);
        assert!(shell.observability);
        assert_eq!(shell.observability_fields["logs"]["enabled"], false);
        assert_ne!(shell.observability_fields["traces"]["enabled"], true);
        let mut unsafe_settings = Script::exporting().observability_fields;
        if signal == "logs" {
            // No nested switch: the legacy enabled parent turns logs on.
            unsafe_settings = json!({});
        }
        world.cloud.scripts.borrow_mut().get_mut(&name).unwrap().observability_fields =
            unsafe_settings.clone();
        let start = world.cloud.request_count();
        let drift = guarded(&world).drift(&stage(), &[]).block_on().unwrap();
        let Verdict::Failed(error) = &drift.rows[0].verdict else {
            panic!("expected unsafe drift")
        };
        assert!(error.contains(signal) && !error.contains("outside-sink"));
        assert!(refusal(run_with(&guarded(&world), Some(&signed), REFRESH)).contains(signal));
        let changed = |stack: &mut Stack| {
            domain().compatibility_flag("nodejs_compat").add(stack, "api");
        };
        assert!(refusal(run(&guarded(&world), Some(&changed))).contains(signal));
        no_writes_since(&world, start);
        assert_eq!(deployed_api(&world).observability_fields, unsafe_settings);
    }
}

#[test]
fn an_explicit_disable_preserves_the_destination_and_is_confirmed_before_upload() {
    let world = World::default();
    deploy(&world, &signed);
    let name = world.cloud.script_named("app-test-api");
    world.cloud.scripts.borrow_mut().get_mut(&name).unwrap().observability_fields = json!({"logs": {"enabled": true, "destinations": ["outside-sink"], "invocation_logs": true}});
    let disable = |stack: &mut Stack| {
        domain().logs(WorkerLogs::new(false)).compatibility_flag("nodejs_compat").add(stack, "api");
    };
    let start = world.cloud.request_count();
    deploy(&world, &disable);
    let requests = world.cloud.requests.borrow();
    let sent = &requests[start..];
    let patch = sent.iter().position(|r| r.starts_with("PATCH ")).unwrap();
    let upload =
        sent.iter().position(|r| r.ends_with("/versions") && r.starts_with("POST ")).unwrap();
    assert!(sent[patch + 1..upload].contains(&format!("GET /workers/workers/{name}")));
    let settings = deployed_api(&world).observability_fields;
    assert_eq!(settings["logs"]["enabled"], false);
    assert_eq!(settings["logs"]["destinations"], json!(["outside-sink"]));
    assert_eq!(settings["logs"]["invocation_logs"], true);
}

#[test]
fn a_lost_disable_answer_requires_confirmation_before_domain_code_can_be_uploaded() {
    let world = World::default();
    deploy(&world, &signed);
    let name = world.cloud.script_named("app-test-api");
    let original = deployed_api(&world).number;
    world.cloud.scripts.borrow_mut().get_mut(&name).unwrap().observability_fields =
        Script::exporting().observability_fields;
    let disable = |stack: &mut Stack| {
        domain()
            .logs(WorkerLogs::new(false))
            .traces(WorkerTraces::new(false))
            .compatibility_flag("nodejs_compat")
            .add(stack, "api");
    };
    world.cloud.fail_on("PATCH /workers/workers/", When::After);
    world.cloud.before("PATCH /workers/workers/", |cloud| cloud.omit_observability.set(true));
    refusal(run(&guarded(&world), Some(&disable)));
    let patched = deployed_api(&world);
    assert_eq!(patched.number, original);
    assert_eq!(patched.observability_fields["traces"]["enabled"], false);
    assert_eq!(patched.observability_fields["traces"]["destinations"], json!(["outside-sink"]));
    assert_eq!(patched.observability_fields["traces"]["head_sampling_rate"], 0.25);

    let start = world.cloud.request_count();
    refusal(run(&guarded(&world), Some(&disable)));
    no_writes_since(&world, start);
    world.cloud.omit_observability.set(false);
    deploy(&world, &disable);
    let deployed = deployed_api(&world);
    assert_eq!(deployed.number, original + 1);
    assert_eq!(deployed.observability_fields, patched.observability_fields);
    assert_eq!(world.cloud.observability_patches.get(), 1);
    assert!(!deploy(&world, &disable).has_changes());
    assert_eq!(guarded(&world).drift(&stage(), &[]).block_on().unwrap().exit_code(), 0);
}

#[test]
fn the_guard_is_required_for_a_signed_worker_but_not_for_its_plain_peer() {
    let world = World::sealed();
    let mixed = |stack: &mut Stack| {
        signed(stack);
        stack.add("other", plain());
    };
    let raw = world.engine();
    let error = run(&raw, Some(&mixed)).unwrap_err().to_string();
    assert!(error.contains("api") && !error.contains(TOKEN_KEY), "{error}");
    no_writes_since(&world, 0);

    deploy(&world, &mixed);
    let plain_name = world.cloud.script_named("app-test-other");
    let plain_script = world.cloud.scripts.borrow()[&plain_name].clone();
    assert!(plain_script.secrets.is_empty());
    assert!(deployed_api(&world).secrets.contains("GESTA_TOKEN_KEY"));
    let sent = world.cloud.request_count();
    for options in [PlanOptions::default(), REFRESH] {
        let (plan, report) = run_with(&guarded(&world), Some(&mixed), options).unwrap();
        assert!(report.succeeded(), "{report:#?}");
        assert!(plan.steps().iter().all(|step| step.action == Action::Noop), "{plan}");
        assert!(run_with(&raw, Some(&mixed), options).is_err());
    }

    let only_plain = |stack: &mut Stack| {
        stack.add("other", plain());
    };
    // Neither explicit destroy nor forgetting to declare the model bypasses the guard.
    assert!(run(&raw, None).is_err());
    assert!(run(&raw, Some(&only_plain)).is_err());
    assert!(run(&guarded(&world), Some(&downgrade)).is_err());
    no_writes_since(&world, sent);

    deploy(&world, &only_plain);
    assert_eq!(world.cloud.scripts.borrow()[&plain_name], plain_script);
    assert!(run(&raw, None).unwrap().1.succeeded());
    assert!(world.cloud.scripts.borrow().is_empty());
}

#[test]
fn refreshing_a_missing_script_does_not_turn_a_downgrade_into_a_create() {
    let world = World::default();
    deploy(&world, &signed);
    world.cloud.delete_script(&world.cloud.script_named("app-test-api"));
    let sent = world.cloud.request_count();
    assert!(run_with(&world.engine(), Some(&downgrade), REFRESH).is_err());
    assert!(run_with(&guarded(&world), Some(&downgrade), REFRESH).is_err());
    no_writes_since(&world, sent);
    let (plan, report) = run_with(&guarded(&world), Some(&signed), REFRESH).unwrap();
    assert_eq!(plan.steps()[0].action, Action::Create);
    assert!(report.succeeded(), "{report:#?}");
    assert!(deployed_api(&world).secrets.contains("GESTA_TOKEN_KEY"));
}

/// Change the same FQN in place, then force a replacement. The fixed-name step
/// uses the provider directly with the same flat policy as the model builder.
const LIFECYCLE: [Program; 4] = [
    Some(signed),
    Some(|stack| {
        DomainWorker::from_bundle(renamed_manifest(), bundle("NewDomain"))
            .secret("GESTA_TOKEN_KEY", token_key())
            .var("MODE", "updated")
            .add(stack, "api");
    }),
    Some(|stack| {
        let mut replacement = plain().name("replacement").secret("GESTA_TOKEN_KEY", token_key());
        replacement.policy.insert("signed_tokens".into(), json!(true));
        stack.add("api", replacement);
    }),
    None,
];

#[test]
fn a_guarded_worker_recovers_at_every_state_write_and_lost_acknowledgement() {
    for (step, operation) in LIFECYCLE.iter().enumerate() {
        let setup = || {
            let world = World::sealed();
            for prior in &LIFECYCLE[..step] {
                assert!(run(&guarded(&world), program(prior)).unwrap().1.succeeded());
            }
            world
        };
        let attempt = |world: &World, limit| {
            let crashing = Crashing::after(&world.store, limit);
            let api = world.api().with_guard(DomainGuard::new(None));
            let engine = world.engine_on(&crashing, &api);
            let result = run(&engine, program(operation));
            (result, limit - crashing.writes_left())
        };
        let reference = setup();
        let start = reference.cloud.request_count();
        let (result, writes) = attempt(&reference, usize::MAX);
        assert!(result.unwrap().1.succeeded());
        let expected = reference.cloud.shape();
        let requests = reference.cloud.request_count() - start;

        let resume = |world: &World| {
            if world.store.list(&stage()).block_on().unwrap().contains_key("api") {
                let sent = world.cloud.request_count();
                assert!(run(&world.engine(), None).is_err(), "raw destroy at step {step}");
                assert!(
                    run(&guarded(world), Some(&downgrade)).is_err(),
                    "downgrade at step {step}"
                );
                no_writes_since(world, sent);
            }
            let (_, report) = run(&guarded(world), program(operation)).unwrap();
            assert!(report.succeeded(), "step {step}: {report:#?}");
            assert_eq!(world.cloud.shape(), expected, "step {step}");
        };
        for at in 0..writes {
            let world = setup();
            let (result, _) = attempt(&world, at);
            assert!(result.is_err(), "step {step} missed crash at write {at}");
            resume(&world);
        }
        for at in 0..requests {
            let world = setup();
            world.cloud.fail(world.cloud.request_count() + at, When::After);
            let _ = run(&guarded(&world), program(operation));
            world.cloud.calm();
            resume(&world);
        }
    }
}

fn row(world: &World) -> Json {
    let rows = world.store.list(&stage()).block_on().unwrap();
    serde_json::from_slice(&rows["api"]).unwrap()
}

fn save(world: &World, row: &Json) {
    world.store.put(&stage(), "api", &serde_json::to_vec(row).unwrap()).block_on().unwrap();
}

#[test]
fn a_signed_baseline_cannot_be_hidden_by_an_interrupted_unsigned_update_or_replacement() {
    let world = World::default();
    deploy(&world, &signed);
    let settled = row(&world);
    assert_eq!(settled["props"]["signed_tokens"], true);
    let sent = world.cloud.request_count();
    for status in ["updating", "replacing"] {
        let mut pending = settled.clone();
        pending["status"] = json!(status);
        pending["props"] = json!(plain());
        let mut baseline = json!({"props": settled["props"], "attrs": settled["attrs"]});
        if status == "updating" {
            pending["prior"] = baseline;
        } else {
            baseline["instance_id"] = settled["instance_id"].clone();
            pending["instance_id"] = json!("i0000002");
            pending.as_object_mut().unwrap().remove("attrs");
            pending["old"] = json!([baseline]);
        }
        save(&world, &pending);
        assert!(run(&world.engine(), None).is_err(), "{status}");
        assert!(run(&guarded(&world), Some(&downgrade)).is_err(), "{status}");
        assert_eq!(row(&world), pending);
    }
    no_writes_since(&world, sent);
}

#[test]
fn unknown_or_malformed_policy_is_not_ignored_when_state_is_reopened() {
    let world = World::default();
    deploy(&world, &downgrade);
    let settled = row(&world);
    let sent = world.cloud.request_count();
    for (part, key, value) in [
        ("props", "signed_tokens", json!("false")),
        ("props", "vault", json!({"older": []})),
        ("props", "unrecognized_policy", json!(true)),
        ("attrs", "vault_epoch", json!(-1)),
        ("attrs", "unrecognized_policy", json!(true)),
    ] {
        let mut damaged = settled.clone();
        damaged[part][key] = value;
        save(&world, &damaged);
        for engine in [world.engine(), guarded(&world)] {
            assert!(run(&engine, Some(&downgrade)).is_err(), "{part}.{key}");
        }
    }
    no_writes_since(&world, sent);
}

#[test]
fn legacy_vault_evidence_alone_prevents_an_unsigned_upload() {
    let world = World::default();
    let vaulted = |stack: &mut Stack| {
        DomainWorker::from_bundle(vault_manifest(&[]), bundle("TestDomain"))
            .secret("GESTA_TOKEN_KEY", token_key())
            .secret("VAULT_ROOT", Secret::new("ROOT", ROOT_A))
            .add(stack, "api");
    };
    deploy(&world, &vaulted);
    let mut legacy = row(&world);
    let props = legacy["props"].as_object_mut().unwrap();
    props.remove("signed_tokens");
    props.remove("vault_model");
    let attrs = legacy["attrs"].as_object_mut().unwrap();
    attrs.remove("vault_namespace");
    attrs.remove("vault_model");
    save(&world, &legacy);
    let raw = |stack: &mut Stack| {
        let worker = WorkerScript::new(
            Module::text("index.js", "export class TestDomain {}\nexport default {}"),
            "2026-11-01",
        )
        .durable_object("DOMAIN", "TestDomain");
        stack.add("api", worker);
    };
    let sent = world.cloud.request_count();
    assert!(run(&world.engine(), None).is_err());
    assert!(run(&guarded(&world), Some(&raw)).is_err());
    no_writes_since(&world, sent);
}

#[test]
fn an_old_store_binding_can_pin_its_id_only_for_the_same_store_and_name() {
    use gesta_iac_cloudflare::{SecretsStore, StoreSecret};
    let world = World::default();
    let program = |stack: &mut Stack| {
        let store = stack.add("store", SecretsStore::default());
        let root =
            stack.add("root", StoreSecret::new(&store, Secret::new("ROOT", ROOT_A)).immutable());
        DomainWorker::from_bundle(vault_manifest(&[]), bundle("TestDomain"))
            .secret("GESTA_TOKEN_KEY", token_key())
            .store_secret("VAULT_ROOT", &root)
            .add(stack, "api");
    };
    deploy(&world, &program);
    let settled = row(&world);
    let bindings = settled["props"]["bindings"].as_array().unwrap();
    let i = bindings.iter().position(|b| b["name"] == "VAULT_ROOT").unwrap();
    let id = &bindings[i]["secret_id"];
    assert!(id.is_string());
    let mut legacy = settled.clone();
    legacy["props"]["bindings"][i].as_object_mut().unwrap().remove("secret_id");
    let sent = world.cloud.request_count();
    for field in ["store_id", "secret_name"] {
        let mut mismatched = legacy.clone();
        mismatched["props"]["bindings"][i][field] = json!("another");
        save(&world, &mismatched);
        assert!(run(&guarded(&world), Some(&program)).is_err(), "{field}");
    }
    no_writes_since(&world, sent);
    save(&world, &legacy);
    deploy(&world, &program);
    assert_eq!(&row(&world)["props"]["bindings"][i]["secret_id"], id);
}

#[test]
fn referenced_signing_keys_must_be_valid_and_distinct_after_resolution() {
    let world = World::sealed();
    let engine = guarded(&world);
    let publish = |value: &str| {
        let source = gesta_iac::StageId::new("keys", "test").unwrap();
        let session = engine.open(&source).block_on().unwrap();
        let mut stack = session.stack().block_on();
        stack.output_secret("signing", &Secret::new("TOKEN", value));
        let plan = session.plan(&stack).block_on().unwrap();
        assert!(session.apply(&plan).block_on().unwrap().succeeded());
    };
    let program = |stack: &mut Stack| {
        let key = stack.reference("keys", "test").output::<Secret>("signing");
        DomainWorker::from_bundle(vault_manifest(&[]), bundle("TestDomain"))
            .secret("GESTA_TOKEN_KEY", key)
            .secret("VAULT_ROOT", Secret::new("ROOT", ROOT_A))
            .add(stack, "api");
    };
    for value in ["not-a-signing-key", ROOT_A] {
        publish(value);
        let reason = match run(&engine, Some(&program)) {
            Err(error) => error.to_string(),
            Ok((_, report)) => {
                assert!(!report.succeeded());
                format!("{report:?}")
            }
        };
        assert!(reason.contains("GESTA_TOKEN_KEY") && !reason.contains(value), "{reason}");
        no_writes_since(&world, 0);
    }
    publish(TOKEN_KEY);
    deploy(&world, &program);
}

struct RotationStatus {
    cloud: Rc<Cloudflare>,
    answers: Rc<RefCell<VecDeque<Json>>>,
}

impl RotationReader for RotationStatus {
    fn vault_status<'a>(
        &'a self,
        url: &'a str,
        key: &'a gesta_iac::Secret,
    ) -> LocalBoxFuture<'a, Result<Json, String>> {
        Box::pin(async move {
            assert!(
                self.cloud
                    .scripts
                    .borrow()
                    .keys()
                    .any(|name| { url == format!("https://{name}.acme.workers.dev") })
            );
            if key.reveal().unwrap() != "fake-admin" {
                return Err("unauthorized".into());
            }
            self.answers.borrow_mut().pop_front().ok_or_else(|| "offline".into())
        })
    }
}

fn manifest() -> Manifest {
    Manifest {
        model: "Test".into(),
        class_name: "TestDomain".into(),
        binding: "DOMAIN".into(),
        wire_rev: 1,
        aggregates: Vec::new(),
        views: Vec::new(),
        policies: Vec::new(),
        projections: vec!["Ledger".into()],
        bindings: vec![RequiredBinding {
            name: "LEDGER".into(),
            kind: BindingKind::Sql(Dialect::Sqlite),
            used_by: vec!["projection Ledger".into()],
        }],
        vault: None,
    }
}

const LEDGER: Binding<Sqlite> = Binding::new("LEDGER");

/// A model that seals under `VAULT_ROOT`, keeping `older` roots for what they wrapped.
fn vault_manifest(older: &[&str]) -> Manifest {
    let names = std::iter::once("VAULT_ROOT").chain(older.iter().copied());
    Manifest {
        projections: Vec::new(),
        bindings: names
            .map(|name| RequiredBinding {
                name: name.into(),
                kind: BindingKind::Secret,
                used_by: vec!["the vault".into()],
            })
            .collect(),
        vault: Some(VaultManifest {
            root: "VAULT_ROOT".into(),
            older: older.iter().map(|name| name.to_string()).collect(),
        }),
        ..manifest()
    }
}

const ROOT_A: &str = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const ROOT_B: &str = "AQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQE";

#[test]
fn a_domain_without_a_vault_needs_a_signer_and_can_retire_an_older_key() {
    let dir = BuildDir::new("signed as TestDomain");
    let bundle = Bundle::read(&dir.0).unwrap();
    let world = World::default();
    let program = |active: Option<&'static str>, older: Option<&'static str>| {
        let bundle = bundle.clone();
        move |stack: &mut Stack| {
            let ledger = stack.add("ledger", D1Database::default());
            let mut worker =
                DomainWorker::from_bundle(manifest(), bundle.clone()).d1(LEDGER, &ledger);
            if let Some(key) = active {
                worker = worker.secret("GESTA_TOKEN_KEY", Secret::new("ACTIVE", key));
            }
            if let Some(keys) = older {
                worker = worker.secret("GESTA_TOKEN_OLDER", Secret::new("OLDER", keys));
            }
            worker.add(stack, "api");
        }
    };
    for (active, older, binding) in [
        (None, Some(TOKEN_KEY), "GESTA_TOKEN_KEY"),
        (Some("too-short"), None, "GESTA_TOKEN_KEY"),
        // Non-canonical trailing bits in a 32-byte key.
        (Some("AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAB"), None, "GESTA_TOKEN_KEY"),
        (Some(TOKEN_KEY), Some(TOKEN_KEY), "GESTA_TOKEN_OLDER"),
        (Some(TOKEN_KEY), Some("invalid"), "GESTA_TOKEN_OLDER"),
    ] {
        let error = run(&guarded(&world), Some(&program(active, older))).unwrap_err().to_string();
        assert!(error.contains(binding), "{error}");
        assert!(!error.contains(TOKEN_KEY) && !error.contains(ROOT_B));
    }
    assert!(world.cloud.shape().is_empty());

    let older = concat!(
        "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA,",
        "lqji9ALgBg5kuWfHO6py1qV5ZtrRMGV29qytcvhQVtI"
    );
    let (plan, report) =
        run(&guarded(&world), Some(&program(Some(TOKEN_KEY), Some(older)))).unwrap();
    assert!(report.succeeded(), "{report:#?}");
    let shown = format!("{plan} {report:?}");
    assert!(!shown.contains(TOKEN_KEY) && !shown.contains(ROOT_A));
    let secrets = || world.cloud.scripts.borrow().values().next().unwrap().secrets.clone();
    assert!(secrets().contains("GESTA_TOKEN_OLDER"));
    let (_, report) = run(&guarded(&world), Some(&program(Some(TOKEN_KEY), None))).unwrap();
    assert!(report.succeeded(), "{report:#?}");
    assert!(secrets().contains("GESTA_TOKEN_KEY") && !secrets().contains("GESTA_TOKEN_OLDER"));
}

#[test]
fn a_signing_key_cannot_be_plain_text_or_reuse_a_vault_root() {
    let dir = BuildDir::new("independent as TestDomain");
    let bundle = Bundle::read(&dir.0).unwrap();
    let world = World::default();
    let padded = format!(" {ROOT_A}=\n");
    for (plain, root) in [(true, ROOT_A), (false, ROOT_A), (false, &padded)] {
        let program = |stack: &mut Stack| {
            let worker = DomainWorker::from_bundle(vault_manifest(&[]), bundle.clone())
                .secret("VAULT_ROOT", Secret::new("VAULT_ROOT", root));
            let worker = if plain {
                worker.var("GESTA_TOKEN_KEY", TOKEN_KEY)
            } else {
                worker.secret("GESTA_TOKEN_KEY", Secret::new("OTHER_NAME", ROOT_A))
            };
            worker.add(stack, "api");
        };
        let error = run(&guarded(&world), Some(&program)).unwrap_err().to_string();
        assert!(error.contains("GESTA_TOKEN_KEY"), "{error}");
        assert!(!error.contains(TOKEN_KEY) && !error.contains(ROOT_A));
    }
    assert!(world.cloud.shape().is_empty());
}

#[test]
fn a_store_secret_cannot_supply_the_signer_or_share_its_value_with_a_signing_key() {
    let dir = BuildDir::new("stored as TestDomain");
    let bundle = Bundle::read(&dir.0).unwrap();
    let world = World::default();
    let padded = format!("{TOKEN_KEY}=");
    for (as_root, value) in [(false, TOKEN_KEY), (true, TOKEN_KEY), (true, &padded)] {
        let program = |stack: &mut Stack| {
            let store = stack.add("store", gesta_iac_cloudflare::SecretsStore::default());
            let stored = stack.add(
                "key",
                gesta_iac_cloudflare::StoreSecret::new(&store, Secret::new("ROOT", value))
                    .immutable(),
            );
            let worker = DomainWorker::from_bundle(vault_manifest(&[]), bundle.clone());
            let worker = if as_root {
                worker
                    .store_secret("VAULT_ROOT", &stored)
                    .secret("GESTA_TOKEN_KEY", Secret::new("ACTIVE", ROOT_A))
                    .secret("GESTA_TOKEN_OLDER", token_key())
            } else {
                worker
                    .secret("VAULT_ROOT", Secret::new("ROOT", ROOT_A))
                    .store_secret("GESTA_TOKEN_KEY", &stored)
            };
            worker.add(stack, "api");
        };
        let error = run(&guarded(&world), Some(&program)).unwrap_err().to_string();
        assert!(error.contains("GESTA_TOKEN_KEY"), "{error}");
        assert!(!error.contains(TOKEN_KEY));
    }
    assert!(world.cloud.shape().is_empty());
}

#[test]
fn a_vault_root_is_bound_as_a_worker_secret_or_refused_at_plan_time() {
    let dir = BuildDir::new("bound as TestDomain");
    let bundle = Bundle::read(&dir.0).unwrap();
    let world = World::default();
    let unbound = |stack: &mut Stack| {
        DomainWorker::from_bundle(vault_manifest(&[]), bundle.clone())
            .secret("GESTA_TOKEN_KEY", token_key())
            .add(stack, "api");
    };
    let error = run(&guarded(&world), Some(&unbound)).unwrap_err().to_string();
    assert!(
        error.contains(
            "needs secret binding VAULT_ROOT (the vault); bind it with .secret(..) \
             or .store_secret(..)"
        ),
        "{error}"
    );
    let bound = |stack: &mut Stack| {
        DomainWorker::from_bundle(vault_manifest(&[]), bundle.clone())
            .secret("VAULT_ROOT", Secret::new("VAULT_ROOT", ROOT_A))
            .secret("GESTA_TOKEN_KEY", token_key())
            .add(stack, "api");
    };
    let (_, report) = run(&guarded(&world), Some(&bound)).unwrap();
    assert!(report.succeeded(), "{report:#?}");
}

#[test]
fn a_new_vault_root_is_refused_unless_the_old_one_stays_bound_as_an_older_root() {
    let dir = BuildDir::new("rotated as TestDomain");
    let bundle = Bundle::read(&dir.0).unwrap();
    let world = World::default();
    let roots = |older: &'static [&'static str], bound: &'static [(&'static str, &'static str)]| {
        let bundle = bundle.clone();
        move |stack: &mut Stack| {
            let mut worker = DomainWorker::from_bundle(vault_manifest(older), bundle.clone())
                .secret("GESTA_TOKEN_KEY", token_key());
            for (name, value) in bound {
                worker = worker.secret(*name, Secret::new(*name, *value));
            }
            worker.add(stack, "api");
        }
    };
    let (_, report) = run(&guarded(&world), Some(&roots(&[], &[("VAULT_ROOT", ROOT_A)]))).unwrap();
    assert!(report.succeeded(), "{report:#?}");
    let first = world.cloud.scripts.borrow().values().next().unwrap().clone();

    // The root's value replaced outright: every key it wrapped would stop unwrapping.
    let error = run(&guarded(&world), Some(&roots(&[], &[("VAULT_ROOT", ROOT_B)])))
        .unwrap_err()
        .to_string();
    assert!(error.contains("the vault's root VAULT_ROOT changed"), "{error}");
    assert!(error.contains("bind its old value as an older root"), "{error}");
    // Nor may the old value move to an older root the model does not declare.
    let error =
        run(&guarded(&world), Some(&roots(&[], &[("VAULT_ROOT", ROOT_B), ("UNDECLARED", ROOT_A)])))
            .unwrap_err()
            .to_string();
    assert!(error.contains("the vault's root VAULT_ROOT changed"), "{error}");
    assert_eq!(world.cloud.scripts.borrow().values().next().unwrap().etag, first.etag);

    // Kept as an older root, the new root is an update.
    let rotated = roots(&["VAULT_ROOT_1"], &[("VAULT_ROOT", ROOT_B), ("VAULT_ROOT_1", ROOT_A)]);
    let (_, report) = run(&guarded(&world), Some(&rotated)).unwrap();
    assert!(report.succeeded(), "{report:#?}");
    assert_ne!(world.cloud.scripts.borrow().values().next().unwrap().etag, first.etag);
}

/// The version that leaves an older root out drops it, so the live check comes before that
/// upload, and again before every retry of it.
#[test]
fn retiring_a_root_needs_a_live_check_before_the_upload_that_drops_it() {
    let dir = BuildDir::new("retirement as TestDomain");
    let bundle = Bundle::read(&dir.0).unwrap();
    let world = World::default();
    let answers = Rc::new(RefCell::new(VecDeque::new()));
    let reader = RotationStatus { cloud: world.cloud.clone(), answers: answers.clone() };
    let guard = DomainGuard::new(Some(Secret::new("admin", "fake-admin"))).with_reader(reader);
    let api = world.api().with_guard(guard);
    let engine = world.engine_on(&world.store, &api);
    let worker = |older: &[&str]| {
        DomainWorker::from_bundle(vault_manifest(older), bundle.clone())
            .workers_dev(true)
            .secret("GESTA_TOKEN_KEY", token_key())
            .secret("VAULT_ROOT", Secret::new("VAULT_ROOT", ROOT_A))
    };
    let both = |stack: &mut Stack| {
        worker(&["OLD"]).secret("OLD", Secret::new("OLD", ROOT_B)).add(stack, "api");
    };
    assert!(run(&engine, Some(&both)).unwrap().1.succeeded());
    let name = world.cloud.script_named("app-test-api");
    let deployed = || world.cloud.scripts.borrow()[&name].clone();
    let initial = deployed();
    let binding =
        |name: &str| initial.bindings.iter().find(|b| b["name"] == name).unwrap()["text"].clone();
    assert_eq!(binding("GESTA_VAULT_FRESH"), "1");
    let namespace = binding("GESTA_VAULT_NAMESPACE");
    let unpinned = |stack: &mut Stack| {
        worker(&[]).add(stack, "api");
    };
    assert!(run(&engine, Some(&unpinned)).unwrap_err().to_string().contains("retire_roots"));
    let target = "ab92136dd6eabb84"; // Root id of 32 zero bytes.
    let retire = |stack: &mut Stack| {
        worker(&[]).retire_roots("switch", 1, target).add(stack, "api");
    };
    let complete = json!({
        "namespace": namespace, "model": "Test", "run": "switch", "epoch": 1,
        "active": target, "source": "4a82bfccb1c174ae", "target": target,
        "roots": {"VAULT_ROOT": target, "OLD": "4a82bfccb1c174ae"},
        "advanced": 64, "scanned": 64, "complete": true, "inventory_unverified": false,
    });
    let answer = |status| answers.borrow_mut().push_back(status);
    // Installing the guard does not give it an admin credential.
    assert!(!run(&guarded(&world), Some(&retire)).unwrap().1.succeeded());
    assert_eq!(deployed().etag, initial.etag);
    for (field, wrong) in [
        ("namespace", json!("restored")),
        ("model", json!("other")),
        ("run", json!("previous")),
        ("epoch", json!(2)),
        ("inventory_unverified", json!(true)),
        ("complete", json!(false)),
        ("target", json!("aaaaaaaaaaaaaaaa")),
        ("active", json!("aaaaaaaaaaaaaaaa")),
        ("scanned", json!(63)),
        ("advanced", json!(63)),
        ("roots", json!({"VAULT_ROOT": "aaaaaaaaaaaaaaaa"})),
        ("failure", json!("missing_root")),
    ] {
        let mut status = complete.clone();
        status[field] = wrong;
        answer(status);
        assert!(!run(&engine, Some(&retire)).unwrap().1.succeeded(), "{field}");
        assert_eq!(deployed().etag, initial.etag);
        assert!(deployed().secrets.contains("OLD"));
    }
    // With no answer at all, nothing is uploaded either.
    assert!(!run(&engine, Some(&retire)).unwrap().1.succeeded());
    assert_eq!(deployed().etag, initial.etag);
    assert!(deployed().secrets.contains("OLD"));
    // Lose the upload's answer: the version is live and the root is gone with it. The resume
    // uploads again only after a fresh check.
    answer(complete.clone());
    world.cloud.fail_on("POST /workers/workers/", When::After);
    assert!(!run(&engine, Some(&retire)).unwrap().1.succeeded());
    world.cloud.calm();
    let interrupted = deployed();
    assert_ne!(interrupted.etag, initial.etag);
    assert!(!interrupted.secrets.contains("OLD"));
    let mut stale = complete.clone();
    stale["epoch"] = json!(2);
    answer(stale);
    assert!(!run(&engine, Some(&retire)).unwrap().1.succeeded());
    assert_eq!(deployed().etag, interrupted.etag);
    answer(complete);
    let (_, report) = run(&engine, Some(&retire)).unwrap();
    assert!(report.succeeded(), "{report:#?}");
    assert_ne!(deployed().etag, interrupted.etag);
    assert!(!deployed().secrets.contains("OLD"));
    assert!(answers.borrow().is_empty(), "one check for each upload");
    assert!(run(&engine, Some(&both)).unwrap().1.succeeded());
    assert!(run(&engine, Some(&retire)).unwrap_err().to_string().contains("stale"));

    // A restored copy needs its own inventory even when it contains a complete coordinator.
    world.cloud.namespaces.borrow_mut().drop_script(&name);
    world.cloud.add_namespace(&name, "TestDomain");
    let restored = |stack: &mut Stack| {
        worker(&["OLD"])
            .secret("OLD", Secret::new("OLD", ROOT_B))
            .var("RESTORED", "1")
            .add(stack, "api");
    };
    assert!(run(&engine, Some(&restored)).unwrap().1.succeeded());
    let restored = deployed();
    assert!(!restored.bindings.iter().any(|b| b["name"] == "GESTA_VAULT_FRESH"));
    let generation =
        restored.bindings.iter().find(|b| b["name"] == "GESTA_VAULT_NAMESPACE").unwrap();
    assert_ne!(generation["text"], namespace);
}

/// A first deploy that stops between making the Worker and its first version leaves a Worker
/// with no code. The resume's upload is still the vault's first: its coverage is fresh.
#[test]
fn a_vault_is_fresh_when_its_first_upload_follows_an_interrupted_create() {
    let dir = BuildDir::new("fresh as TestDomain");
    let bundle = Bundle::read(&dir.0).unwrap();
    let vaulted = |stack: &mut Stack| {
        DomainWorker::from_bundle(vault_manifest(&[]), bundle.clone())
            .workers_dev(true)
            .secret("GESTA_TOKEN_KEY", token_key())
            .secret("VAULT_ROOT", Secret::new("VAULT_ROOT", ROOT_A))
            .add(stack, "api");
    };
    let text = |script: &Script, name: &str| {
        script.bindings.iter().find(|b| b["name"] == name).map(|b| b["text"].clone())
    };
    let calm = World::default();
    assert!(run(&guarded(&calm), Some(&vaulted)).unwrap().1.succeeded());
    let calm_name = calm.cloud.script_named("app-test-api");
    let expected = calm.cloud.scripts.borrow()[&calm_name].clone();
    assert_eq!(text(&expected, "GESTA_VAULT_FRESH"), Some("1".into()));

    let world = World::default();
    world.cloud.fail_on("POST /workers/workers/", When::Before);
    assert!(!run(&guarded(&world), Some(&vaulted)).unwrap().1.succeeded());
    world.cloud.calm();
    let name = world.cloud.script_named("app-test-api");
    assert_eq!(world.cloud.scripts.borrow()[&name].version, None);
    let (_, report) = run(&guarded(&world), Some(&vaulted)).unwrap();
    assert!(report.succeeded(), "{report:#?}");
    let deployed = world.cloud.scripts.borrow()[&name].clone();
    assert_eq!(text(&deployed, "GESTA_VAULT_FRESH"), Some("1".into()));
    assert_eq!(text(&deployed, "GESTA_VAULT_NAMESPACE"), text(&expected, "GESTA_VAULT_NAMESPACE"));
}

#[test]
fn a_secrets_store_vault_root_cannot_be_rotated_in_place() {
    use gesta_iac_cloudflare::{SecretsStore, StoreSecret};
    let dir = BuildDir::new("immutable as TestDomain");
    let bundle = Bundle::read(&dir.0).unwrap();
    let world = World::default();
    let program = |value: &'static str, immutable: bool| {
        let bundle = bundle.clone();
        move |stack: &mut Stack| {
            let store = stack.add("store", SecretsStore::default());
            let key = StoreSecret::new(&store, Secret::new("ROOT", value));
            let root = stack.add("root", if immutable { key.immutable() } else { key });
            DomainWorker::from_bundle(vault_manifest(&[]), bundle.clone())
                .secret("GESTA_TOKEN_KEY", token_key())
                .store_secret("VAULT_ROOT", &root)
                .add(stack, "api");
        }
    };
    let mutable = run(&guarded(&world), Some(&program(ROOT_A, false))).unwrap_err();
    assert!(mutable.to_string().contains("StoreSecret::immutable"));
    let (_, report) = run(&guarded(&world), Some(&program(ROOT_A, true))).unwrap();
    assert!(report.succeeded(), "{report:#?}");
    let error = run(&guarded(&world), Some(&program(ROOT_B, true))).unwrap_err();
    assert!(error.to_string().contains("immutable store secret"));
    assert_eq!(world.cloud.store_secrets.borrow().values().next().unwrap().value, ROOT_A);
}

const LEDGER_AS_QUEUE: Binding<QueueOf<String>> = Binding::new("LEDGER");

/// A fake worker-build output directory, removed when dropped.
struct BuildDir(std::path::PathBuf);

impl BuildDir {
    /// A build directory of its own, even when tests running at once export the same names: each
    /// removes its directory when dropped.
    fn new(exports: &str) -> Self {
        static NEXT: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
        let n = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let dir =
            std::env::temp_dir().join(format!("gesta-bundle-{}-{n}-{exports}", std::process::id()));
        std::fs::create_dir_all(dir.join("worker")).unwrap();
        std::fs::write(
            dir.join("index.js"),
            format!("import source w from\"./index_bg.wasm\";export{{{exports}}};"),
        )
        .unwrap();
        std::fs::write(dir.join("index_bg.wasm"), b"\0asm").unwrap();
        std::fs::write(dir.join("package.json"), "{}").unwrap();
        std::fs::write(dir.join("worker/shim.mjs"), "export * from '../index.js'").unwrap();
        Self(dir)
    }
}

impl Drop for BuildDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// A model projecting into Postgres needs its Hyperdrive config bound under the projection's
/// binding: refused at plan time without it, or with another kind under that name.
#[test]
fn a_domain_worker_needs_a_hyperdrive_config_for_the_models_postgres_projections() {
    let dir = BuildDir::new("a as TestDomain,b as default");
    let bundle = Bundle::read(&dir.0).unwrap();
    let manifest = || Manifest {
        bindings: vec![RequiredBinding {
            name: "PG".into(),
            kind: BindingKind::Sql(Dialect::Postgres),
            used_by: vec!["projection Ledger".into()],
        }],
        ..manifest()
    };
    let world = World::default();
    let unbound = |stack: &mut Stack| {
        DomainWorker::from_bundle(manifest(), bundle.clone()).add(stack, "api");
    };
    let error = run(&guarded(&world), Some(&unbound)).unwrap_err().to_string();
    assert!(
        error.contains(
            "needs Hyperdrive config binding PG (projection Ledger); bind it with .hyperdrive(..)"
        ),
        "{error}"
    );
    let as_d1 = |stack: &mut Stack| {
        let db = stack.add("db", D1Database::default());
        DomainWorker::from_bundle(manifest(), bundle.clone()).d1("PG", &db).add(stack, "api");
    };
    let error = run(&guarded(&world), Some(&as_d1)).unwrap_err().to_string();
    assert!(error.contains("binding PG must be a Hyperdrive config"), "{error}");
    assert!(world.cloud.shape().is_empty());

    let bound = |stack: &mut Stack, supported| {
        let url = Secret::new("PG_URL", "postgres://app:pw-0123@db.example.com/ledger");
        let pg = stack.add("pg", Hyperdrive::from_url(&url).unwrap());
        let worker = DomainWorker::from_bundle(manifest(), bundle.clone());
        let worker = if supported { worker.postgres_support() } else { worker };
        worker.hyperdrive(PG, &pg).secret("GESTA_TOKEN_KEY", token_key()).add(stack, "api");
    };
    let error = run(&guarded(&world), Some(&|stack| bound(stack, false))).unwrap_err().to_string();
    assert!(error.contains("Postgres") && error.contains(".postgres_support()"), "{error}");
    assert!(world.cloud.shape().is_empty());
    let (_, report) = run(&guarded(&world), Some(&|stack| bound(stack, true))).unwrap();
    assert!(report.succeeded(), "{report:#?}");
    let shape = world.cloud.shape();
    assert!(shape.iter().any(|s| s.contains("\"PG->hyperdrive app-test-pg\"")), "{shape:#?}");
}

const PG: Binding<gesta_core::bindings::Postgres> = Binding::new("PG");

#[test]
fn a_single_plan_reports_duplicate_missing_and_reserved_bindings_without_leaking_values() {
    let world = World::default();
    let program = |stack: &mut Stack| {
        let jobs = stack.add("jobs", Queue::default());
        DomainWorker::from_bundle(manifest(), bundle("OtherDomain"))
            .queue("JOBS", &jobs)
            .var("JOBS", "duplicate")
            .var("GESTA_TOKEN_KEY", TOKEN_KEY)
            .add(stack, "api");
    };
    let error = run(&guarded(&world), Some(&program)).unwrap_err().to_string();
    for evidence in ["JOBS", "LEDGER", "projection Ledger", "GESTA_TOKEN_KEY", "TestDomain"] {
        assert!(error.contains(evidence), "missing {evidence}: {error}");
    }
    assert!(!error.contains(TOKEN_KEY));
    no_writes_since(&world, 0);
}

#[test]
fn a_domain_worker_declares_the_models_class_and_binding_from_its_manifest() {
    let dir = BuildDir::new("a as TestDomain,b as default");
    let bundle = Bundle::read(&dir.0).unwrap();
    let names: Vec<&str> = bundle.modules.iter().map(|m| m.name.as_str()).collect();
    assert_eq!(names, ["index.js", "index_bg.wasm"], "package.json and worker/ are not modules");
    assert_eq!(bundle.modules[1].content_type, "application/wasm");

    let world = World::default();

    // The model projects into LEDGER: a Worker without it, or with a queue under that name, is
    // refused at plan time.
    let unbound = |stack: &mut Stack| {
        DomainWorker::from_bundle(manifest(), bundle.clone()).add(stack, "api");
    };
    let error = run(&guarded(&world), Some(&unbound)).unwrap_err().to_string();
    assert!(
        error
            .contains("needs D1 database binding LEDGER (projection Ledger); bind it with .d1(..)"),
        "{error}"
    );
    let as_queue = |stack: &mut Stack| {
        let jobs = stack.add("jobs", Queue::default());
        DomainWorker::from_bundle(manifest(), bundle.clone())
            .queue(LEDGER_AS_QUEUE, &jobs)
            .add(stack, "api");
    };
    let error = run(&guarded(&world), Some(&as_queue)).unwrap_err().to_string();
    assert!(error.contains("binding LEDGER must be a D1 database"), "{error}");
    assert!(world.cloud.shape().is_empty());

    let program = |stack: &mut Stack| {
        let ledger = stack.add("ledger", D1Database::default());
        DomainWorker::from_bundle(manifest(), bundle.clone())
            .d1(LEDGER, &ledger)
            .secret("GESTA_TOKEN_KEY", token_key())
            .var("MODE", "test")
            .add(stack, "api");
    };
    let (_, report) = run(&guarded(&world), Some(&program)).unwrap();
    assert!(report.succeeded(), "{report:#?}");
    let (name, script) = world.cloud.scripts.borrow().clone().into_iter().next().unwrap();
    assert_eq!(world.cloud.classes_of(&name).iter().collect::<Vec<_>>(), ["TestDomain"]);
    assert_eq!(script.bindings[0]["name"], "DOMAIN");
    assert_eq!(script.bindings[1]["name"], "LEDGER");
    assert_eq!(script.modules.keys().collect::<Vec<_>>(), ["index.js", "index_bg.wasm"]);

    // A Worker that does not export the model's class is refused at plan time.
    let other = BuildDir::new("a as OtherDomain");
    let bundle = Bundle::read(&other.0).unwrap();
    let program = |stack: &mut Stack| {
        DomainWorker::from_bundle(manifest(), bundle.clone()).add(stack, "api");
    };
    let error = run(&guarded(&world), Some(&program)).unwrap_err().to_string();
    assert!(
        error.contains("does not export the model's Durable Object class TestDomain"),
        "{error}"
    );

    // A module rebuilt after the plan is not uploaded.
    let engine = guarded(&world);
    let session = engine.open(&stage()).block_on().unwrap();
    let mut stack = session.stack().block_on();
    let changed = |stack: &mut Stack| {
        let ledger = stack.add("ledger", D1Database::default());
        DomainWorker::from_bundle(manifest(), Bundle::read(&dir.0).unwrap())
            .d1(LEDGER, &ledger)
            .secret("GESTA_TOKEN_KEY", token_key())
            .var("MODE", "two")
            .add(stack, "api");
    };
    changed(&mut stack);
    let plan = session.plan(&stack).block_on().unwrap();
    std::fs::write(dir.0.join("index_bg.wasm"), b"\0asm-rebuilt").unwrap();
    let report = pollster::block_on(session.apply(&plan)).unwrap();
    let step = report.steps.iter().find(|s| s.fqn == "api").unwrap();
    assert!(
        matches!(&step.result, StepResult::Failed(e) if e.contains("changed since it was planned")),
        "{step:?}"
    );
}

fn renamed_manifest() -> Manifest {
    Manifest {
        class_name: "NewDomain".into(),
        projections: Vec::new(),
        bindings: Vec::new(),
        ..manifest()
    }
}

fn deploy(world: &World, program: &dyn Fn(&mut Stack)) -> Plan {
    let (plan, report) = run(&guarded(world), Some(program)).unwrap();
    assert!(report.succeeded(), "{report:#?}");
    plan
}

fn deployed_api(world: &World) -> Script {
    let name = world.cloud.script_named("app-test-api");
    world.cloud.scripts.borrow()[&name].clone()
}

fn bundle(class: &str) -> Bundle {
    let code = format!("class Be {{}}\nconst Je = {{}};\nexport{{Be as {class},Je as default}};");
    Bundle {
        main_module: "index.js".into(),
        modules: vec![Module::text("index.js", code)],
        exports: vec![class.to_owned()],
    }
}

#[test]
fn a_domain_worker_renamed_from_uploads_the_alias_and_points_its_binding_right_at_each_step() {
    let world = World::default();
    let mut old = renamed_manifest();
    old.class_name = "OldDomain".into();
    deploy(&world, &|stack: &mut Stack| {
        DomainWorker::from_bundle(old.clone(), bundle("OldDomain"))
            .secret("GESTA_TOKEN_KEY", token_key())
            .add(stack, "api");
    });
    let renamed = |stack: &mut Stack| {
        DomainWorker::from_bundle(renamed_manifest(), bundle("NewDomain"))
            .secret("GESTA_TOKEN_KEY", token_key())
            .renamed_from("OldDomain")
            .add(stack, "api");
    };
    let domain = |world: &World| -> Json {
        deployed_api(world).bindings.into_iter().find(|b| b["name"] == "DOMAIN").unwrap()
    };

    let plan = deploy(&world, &renamed);
    assert_eq!(details(&plan, "api"), ["class OldDomain → NewDomain: rename, step 1 of 3 (alias)"]);
    assert_eq!(deployed_api(&world).main, ALIAS_MODULE);
    assert_eq!(domain(&world)["class_name"], "OldDomain");

    deploy(&world, &renamed);
    assert_eq!(domain(&world)["class_name"], "NewDomain");
    deploy(&world, &renamed);
    assert_eq!(deployed_api(&world).main, "index.js");
    assert_eq!(domain(&world)["class_name"], "NewDomain");
    let name = world.cloud.script_named("app-test-api");
    let namespace =
        world.cloud.namespaces.borrow().all.values().find(|n| n.script == name).cloned().unwrap();
    assert_eq!(
        (namespace.class.as_str(), namespace.born.ends_with(".OldDomain")),
        ("NewDomain", true)
    );
}

#[test]
fn a_domain_worker_received_from_expects_its_class_before_binding_it() {
    let world = World::default();
    let old = |stack: &mut Stack| {
        let code = "export class NewDomain {}\nexport default {}\n";
        let old = WorkerScript::new(Module::text("index.js", code), "2026-11-01")
            .durable_object("DOMAIN", "NewDomain");
        stack.add("old", old);
    };
    deploy(&world, &old);
    let moving = |stack: &mut Stack| {
        let api = stack.handle::<WorkerScript>("api");
        let code = "export class NewDomain {}\nexport default {}\n";
        let source = WorkerScript::new(Module::text("index.js", code), "2026-11-01")
            .durable_object("DOMAIN", "NewDomain")
            .transfer_class("NewDomain", &api);
        let source = stack.add("old", source);
        DomainWorker::from_bundle(renamed_manifest(), bundle("NewDomain"))
            .secret("GESTA_TOKEN_KEY", token_key())
            .received_from(&source)
            .add(stack, "api");
    };
    let plan = deploy(&world, &moving);
    assert_eq!(details(&plan, "api"), ["class NewDomain ← old: transfer, step 1 of 3 (expect it)"]);
    assert!(!deployed_api(&world).bindings.iter().any(|b| b["name"] == "DOMAIN"));
    deploy(&world, &moving);
    deploy(&world, &moving);
    let api = world.cloud.script_named("app-test-api");
    assert!(world.cloud.namespace_of(&api, "NewDomain").is_some());
    assert!(deployed_api(&world).bindings.iter().any(|b| b["name"] == "DOMAIN"));
}
