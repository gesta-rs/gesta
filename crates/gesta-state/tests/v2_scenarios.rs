#![cfg(feature = "rusqlite")]
//! Native SQL projection of v9 schedules. The transport does not run the engine,
//! resolve named endpoints, contact providers or assert provider create counts.
//! Unsupported engine steps are enumerated at the boundary, never default successes.

#[path = "v2_scenarios/participants.rs"]
mod participants;
#[path = "v2_scenarios/store.rs"]
mod store;
mod support;
use gesta_state::http::{LEASE_HEADER, Method, PROTOCOL_HEADER, REQUEST_HEADER, Request, Response};
use serde_json::{Value as Json, json};
use std::{collections::BTreeMap, sync::LazyLock};
use store::{Store, scalar, stored};

fn case(path: &str) -> Json {
    static DATA: LazyLock<BTreeMap<String, String>> = LazyLock::new(|| {
        ["scenarios", "steps", "wire", "participants"]
            .into_iter()
            .map(|file| {
                let path = format!(
                    "{}/../../docs/superpowers/fixtures/m32-1/v9/{file}.jsonl",
                    env!("CARGO_MANIFEST_DIR")
                );
                (file.into(), std::fs::read_to_string(path).unwrap())
            })
            .collect()
    });
    let (file, name) = path.split_once('/').unwrap();
    let prefix = format!("{{\"case\":\"{name}\",");
    serde_json::from_str(
        DATA[file]
            .lines()
            .find(|line| line.starts_with(&prefix))
            .unwrap_or_else(|| panic!("missing {path}")),
    )
    .unwrap()
}

fn request(input: &Json) -> Request {
    let mut req = Request::from_target(
        Method::parse(input["method"].as_str().unwrap()),
        input["path"].as_str().unwrap(),
    )
    .header("authorization", "Bearer test");
    for (k, v) in input["headers"].as_object().unwrap() {
        req = req.header(k, v.as_str().unwrap());
    }
    if input["body"].is_null() { req } else { req.json(&input["body"]) }
}
fn body(reply: &Response) -> Json {
    serde_json::from_slice(&reply.body).unwrap()
}
#[track_caller]
fn check(reply: &Response, expected: &Json) -> Json {
    let actual = body(reply);
    assert_eq!(reply.status, expected["status"], "{actual}");
    assert_eq!(actual, expected["body"]);
    actual
}

// Keep the network separate from the volatile coordinator. A delayed send
// retains its original credentials; it never inherits the successor's grant.
struct Schedule {
    store: Store,
    grant: Json,
    next: Option<Response>,
    delayed: Option<(String, Response)>,
    duplicate: Option<(String, Response)>,
    offline: Option<String>,
    boundaries: Vec<String>,
}

impl Schedule {
    fn command(&self, fixture: &mut Json, step: &Json) -> Request {
        let input = &mut fixture["input"]["request"];
        if let Some(id) = step.get("request_id") {
            input["headers"][REQUEST_HEADER] = id.clone();
        }
        if input["body"].get("grant").is_some() {
            input["body"]["grant"] = self.grant.clone();
            input["headers"][LEASE_HEADER] = json!(self.grant["token"].to_string());
        }
        request(input)
    }
    fn wire(&mut self, name: &str, step: &Json) {
        let mut fixture = case(name);
        let req = self.command(&mut fixture, step);
        if let Some(hold) = step.get("hold") {
            assert_eq!(hold, "decision");
            let rpc = self.choose(&req);
            self.hold(hold, rpc);
            return;
        }
        let reply = self.store.serve(&req);
        let actual = check(&reply, &fixture["expect"]["ok"]);
        if step["drop_reply"] == true {
            return;
        }
        if let Some(grant) = actual.get("grant") {
            self.grant = grant.clone();
            self.duplicate = None;
        }
    }
    fn hold(&mut self, name: &Json, rpc: Response) {
        assert!(self.delayed.replace((name.as_str().unwrap().into(), rpc)).is_none());
    }
    fn fault(&mut self, step: &Json, initial: &Json) {
        match step["fault"].as_str().unwrap() {
            "barrier" => {
                assert_eq!(step["at"], "after_discovery");
                for client in step["clients"].as_array().unwrap() {
                    assert!(initial["clients"].get(client.as_str().unwrap()).is_some());
                    let identity = request(&case("wire/identity")["input"]["request"]);
                    check(
                        &self.store.serve(&identity),
                        &json!({"status":200,"body":{"store":initial["store"],"default_project":initial["default_project"],"membership_generation":initial["membership_generation"]}}),
                    );
                }
            }
            "clock" => self.store.now = step["now_ms"].as_u64().unwrap(),
            "restart" => {
                self.next = None;
            }
            "unavailable" => {
                assert!(self.offline.replace(step["target"].as_str().unwrap().into()).is_none());
            }
            "restore" => assert_eq!(self.offline.take().unwrap(), step["target"]),
            "deliver" => {
                let (label, rpc) = self.delayed.take().unwrap();
                assert_eq!(label, step["message"]);
                assert_eq!(
                    self.store.send(&rpc),
                    Response::json(409, &json!({"error":step["expect"]}))
                );
            }
            _ => panic!("unknown fault {step}"),
        }
    }
    fn inspect(&mut self, path: &str) {
        let fixture = case(path);
        let expected = &fixture["expect"];
        match path {
            "steps/lookup" => {
                let req = Request::new(Method::Get, "/v2/lookup")
                    .header("authorization", "Bearer test")
                    .header(PROTOCOL_HEADER, "2")
                    .query("address", fixture["input"]["address"].as_str().unwrap());
                let ok = &expected["ok"];
                let init = case("wire/bootstrap");
                let mut metadata = init["input"]["request"]["body"].clone();
                metadata["membership_generation"] = ok["membership_generation"].clone();
                check(
                    &self.store.serve(&req),
                    &json!({"status":200,"body":{"binding":ok["binding"],"metadata":metadata,"project":ok["binding"]["project"],"stack":ok["binding"]["stack"]}}),
                );
            }
            "steps/read-fenced" | "steps/abort-decided" => {
                let wire = if path == "steps/read-fenced" {
                    "wire/pin-before"
                } else {
                    "wire/first-abort"
                };
                let req = self.command(&mut case(wire), &Json::Null);
                assert_eq!(self.store.serve(&req), Response::json(409, expected));
            }
            "steps/read-verified" => {
                let req = self.command(&mut case("wire/recover-publication"), &Json::Null);
                let reply = self.store.serve(&req);
                let actual = check(&reply, &case("wire/recover-publication")["expect"]["ok"]);
                assert_eq!(actual["cursor"], expected["ok"]);
            }
            "steps/published-clean" => assert_eq!(self.store.dirty(), expected["ok"]),
            "steps/first-freeze-decision" => {
                let req = self.command(&mut case("wire/first-decide"), &Json::Null);
                self.next = Some(self.choose(&req));
                self.boundaries.push(path.into()); // No standalone engine proof response.
            }
            path if path.starts_with("steps/discover-") => {
                // Check persisted recovery coordinates, not the engine's assembled inventory.
                let ok = &expected["ok"];
                let h = stored(&self.store.stage, "SELECT header FROM v2_operations");
                assert_eq!(h["operation"], ok["operation"]);
                assert_eq!(self.store.dirty(), ok["dirty"]);
                if !ok["progress"]["installed"].is_null() {
                    assert_eq!(
                        stored(&self.store.stage, "SELECT ack FROM v2_installs"),
                        ok["progress"]["installed"]
                    );
                }
                if !ok["progress"]["flipped"].is_null() {
                    assert_eq!(
                        stored(&self.store.index, "SELECT state FROM v2_owner_transfers")["receipt"],
                        ok["progress"]["flipped"]
                    );
                }
                if !ok["progress"]["gate"].is_null() {
                    assert_eq!(
                        stored(&self.store.index, "SELECT opened FROM v2_decisions"),
                        ok["progress"]["gate"]
                    );
                }
                self.boundaries.push(path.into());
            }
            "steps/dispatch-create" => {
                let entry: Json = serde_json::from_str(&scalar::<String>(
                    &self.store.stage,
                    "SELECT entry FROM v2_journal",
                ))
                .unwrap();
                assert_eq!(entry["version"], fixture["input"]["version"]);
                assert_eq!(entry["outcome"], "pending");
                assert_eq!(self.store.dirty()["generation"], fixture["input"]["dirty_generation"]);
                self.boundaries.push(path.into()); // A journal entry is not a dispatch permit.
            }
            "steps/read-offline" | "steps/offline-abort" | "steps/owner-unavailable" => {
                assert!(self.offline.is_some());
                self.boundaries.push(path.into());
            }
            "steps/stale-client"
            | "steps/replan"
            | "steps/plan-dirty"
            | "steps/publish-during-bind" => self.boundaries.push(path.into()),
            _ => panic!("unsupported step {path}"),
        }
    }
}

fn run(name: &str) {
    let fixture = case(&format!("scenarios/{name}"));
    let initial = &fixture["input"]["initial"];
    let mut schedule = Schedule {
        store: Store::new(initial),
        grant: initial["active"].clone(),
        next: None,
        delayed: None,
        duplicate: None,
        offline: None,
        boundaries: vec![],
    };
    for step in fixture["input"]["steps"].as_array().unwrap() {
        eprintln!("{name}: {step}");
        match step["run"].as_str() {
            Some(path) if path.starts_with("wire/") => schedule.wire(path, step),
            Some(path) if path.starts_with("participants/") => schedule.participant(path, step),
            Some(path) => schedule.inspect(path),
            None if step["provider"] == "create" => {
                let row =
                    stored(&schedule.store.stage, "SELECT CAST(entry AS BLOB) FROM v2_journal");
                assert_eq!(row["dispatch"], step["dispatch"]);
                let instance = scalar::<String>(
                    &schedule.store.stage,
                    "SELECT d.instance FROM v2_dispatches d JOIN v2_journal USING(operation,dispatch,resource) WHERE d.action='create'",
                );
                assert_eq!(instance, step["instance"]);
                schedule.boundaries.push("external provider create".into());
            }
            None => schedule.fault(step, initial),
        }
    }
    assert!(schedule.next.is_none() && schedule.delayed.is_none() && schedule.offline.is_none());
    eprintln!("{name}: outside the native transport: {:?}", schedule.boundaries);
    let expected = &fixture["expect"]["ok"];
    match name {
        "delayed-confirmation" => {
            let lease = stored(&schedule.store.stage, "SELECT lease FROM v2_writers");
            assert_eq!(lease["token"], expected["token"]);
            assert_eq!(lease["fence"]["writer_generation"], expected["writer_generation"]);
            assert_eq!(lease["phase"].as_str().unwrap().to_lowercase(), expected["mode"]);
            assert_eq!(
                stored(&schedule.store.index, "SELECT lease FROM v2_writers")["phase"],
                "Fencing"
            );
        }
        "delayed-registry" => {
            assert_eq!(schedule.grant, expected["active"]);
            assert_eq!(
                scalar::<String>(&schedule.store.stage, "SELECT head FROM v2_writer_work"),
                expected["head"]
            );
            assert_eq!(
                json!(scalar::<Option<String>>(
                    &schedule.store.index,
                    "SELECT decision_head FROM v2_writer_work"
                )),
                expected["decision"]
            );
        }
        _ => schedule.store.published(expected),
    }
}

#[test]
fn first_deploy_race() {
    run("first-deploy-race");
}
#[test]
fn delayed_registry() {
    run("delayed-registry");
}
#[test]
fn delayed_confirmation() {
    run("delayed-confirmation");
}
#[test]
fn verification_crash() {
    run("verification-crash");
}
#[test]
fn decision_crash() {
    run("decision-crash");
}
#[test]
fn head_crash() {
    run("head-crash");
}
#[test]
fn flip_crash() {
    run("flip-crash");
}
#[test]
fn publication_ack_crash() {
    run("publication-ack-crash");
}
#[test]
fn gate_reply_lost() {
    run("gate-reply-lost");
}
