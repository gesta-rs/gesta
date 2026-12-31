#![cfg(feature = "rusqlite")]
//! Native SQL projection of v9 schedules. The transport does not run the engine,
//! resolve named endpoints, contact providers or assert provider create counts.
//! Unsupported engine steps are enumerated at the boundary, never default successes.

#[path = "v2_scenarios/discovery.rs"]
mod discovery;
#[path = "v2_scenarios/initial.rs"]
mod initial;
#[path = "v2_scenarios/lifecycle.rs"]
mod lifecycle;
#[path = "v2_scenarios/participants.rs"]
mod participants;
#[path = "v2_scenarios/reductions.rs"]
mod reductions;
#[path = "v2_scenarios/schedules.rs"]
mod schedules;
#[path = "v2_scenarios/split.rs"]
mod split;
#[path = "v2_scenarios/store.rs"]
mod store;
mod support;
use gesta_state::http::{LEASE_HEADER, Method, PROTOCOL_HEADER, REQUEST_HEADER, Request, Response};
use serde_json::{Value as Json, json};
use std::{collections::BTreeMap, sync::LazyLock};
use store::{Store, scalar, stored};

fn case(path: &str) -> Json {
    static DATA: LazyLock<BTreeMap<String, String>> = LazyLock::new(|| {
        ["scenarios", "steps", "wire", "participants", "registry", "approval"]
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
    delayed: BTreeMap<String, Response>,
    delivered: BTreeMap<String, Response>,
    held_wire: BTreeMap<String, Json>,
    holder: String,
    gate_sequence: Json,
    renewal: Option<Response>,
    retry: Option<Json>,
    charge: Option<Response>,
    retiring: Option<(Response, Json)>,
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
        if input["body"].get("grant").is_some() && step["authority"] != "original" {
            if let Some(client) = step["client"].as_str() {
                assert_eq!(client, self.holder);
            }
            input["body"]["grant"] = self.grant.clone();
            input["headers"][LEASE_HEADER] = json!(self.grant["token"].to_string());
        }
        request(input)
    }
    fn wire(&mut self, name: &str, step: &Json) {
        let mut fixture = case(name);
        if name == "wire/binding-replay"
            && let Some(retry) = self.retry.take()
        {
            assert_eq!(fixture["input"]["request"], retry);
            fixture["input"]["request"] = retry;
        }
        let req = self.command(&mut fixture, step);
        if let Some(hold) = step.get("hold") {
            let rpc = if hold == "decision" { self.choose(&req) } else { self.store.begin(&req) };
            if name == "wire/record-multi-end-0" {
                self.held_wire
                    .insert(hold.as_str().unwrap().into(), fixture["expect"]["ok"].take());
            }
            self.hold(hold, rpc);
            return;
        }
        if matches!(name, "wire/abort-unused" | "wire/abort-refused") {
            self.retire_request(&req, fixture["expect"]["ok"].take());
            return;
        }
        if matches!(name, "wire/abort-finish" | "wire/reduce-noop-swap" | "wire/reduce-update-swap")
            && self.grant["mode"] == "recovery_only"
        {
            let rpc = self.work(&req);
            assert_eq!(body(&rpc)["action"]["Promote"]["receipt"], fixture["expect"]["ok"]["body"]);
            self.next = Some(rpc);
            return;
        }
        let reply = self.store.serve(&req);
        if name == "wire/settle-obligations" {
            assert_eq!(self.store.send(&self.next.take().unwrap()), reply);
        }
        if matches!(name, "wire/pin-before" | "wire/pin-during") {
            // The standalone vectors start at gate 8. Both schedules start at 14.
            fixture["expect"]["ok"]["body"]["gate_sequence"] = self.gate_sequence.clone();
            self.boundaries.push("scenario gate instead of standalone pin gate".into());
        }
        let actual = check(&reply, &fixture["expect"]["ok"]);
        if step["drop_reply"] == true {
            return;
        }
        if let Some(grant) = actual.get("grant") {
            self.holder = step["client"].as_str().unwrap().into();
            self.grant = grant.clone();
            self.duplicate = None;
        }
    }
    fn hold(&mut self, name: &Json, rpc: Response) {
        assert!(self.delayed.insert(name.as_str().unwrap().into(), rpc).is_none());
    }
    fn fault(&mut self, step: &Json, initial: &Json) {
        match step["fault"].as_str().unwrap() {
            "barrier" => {
                assert_eq!(step["at"], "after_discovery");
                for client in step["clients"].as_array().unwrap() {
                    if initial.is_null() {
                        let empty = case("wire/empty");
                        check(
                            &self.store.serve(&request(&empty["input"]["request"])),
                            &empty["expect"]["ok"],
                        );
                        continue;
                    }
                    if let Some(clients) = initial.get("clients") {
                        assert!(clients.get(client.as_str().unwrap()).is_some());
                    }
                    let identity = request(&case("wire/identity")["input"]["request"]);
                    check(
                        &self.store.serve(&identity),
                        &json!({"status":200,"body":{"store":initial["store"],"default_project":initial["default_project"],"membership_generation":initial["membership_generation"]}}),
                    );
                }
            }
            "clock" => self.store.now = step["now_ms"].as_u64().unwrap(),
            "exhaust_unreserved" => {
                assert_eq!(self.store.balances(), json!({"free":0,"stage_free":0,"index_free":0}));
            }
            "fresh_client" => {
                self.next = None;
                self.grant = Json::Null;
                self.holder.clear();
                self.duplicate = None;
                self.boundaries.push("fresh provider and keys".into());
            }
            "restart" => {
                self.next = None;
            }
            "unavailable" => {
                assert!(self.offline.replace(step["target"].as_str().unwrap().into()).is_none());
            }
            "restore" => assert_eq!(self.offline.take().unwrap(), step["target"]),
            "deliver" => {
                let label = step["message"].as_str().unwrap();
                let rpc = self.delayed.remove(label).unwrap();
                let reply = self.store.send(&rpc);
                if step["expect"] == "original" {
                    if let Some(expected) = self.held_wire.remove(label) {
                        check(&reply, &expected);
                    } else {
                        assert_eq!(reply, self.delivered.remove(label).unwrap());
                    }
                } else {
                    assert_eq!(reply, Response::json(409, &json!({"error":step["expect"]})));
                }
            }
            "provider_complete" => self.boundaries.push("deferred provider completion".into()),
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
            "steps/retain-freeze-decision" | "steps/freeze-no-effect" => {
                let abort = path == "steps/freeze-no-effect";
                let req = self.command(
                    &mut case(if abort { "wire/retain-abort" } else { "wire/retain-decide" }),
                    &Json::Null,
                );
                let rpc = if abort { self.work(&req) } else { self.choose(&req) };
                let key = if abort {
                    "participants/retain-arbitrate-abort"
                } else {
                    "participants/retain-arbitrate"
                };
                let action = participants::action(&rpc);
                if abort {
                    assert_eq!(action["Abort"]["proof"]["applied"], false);
                    assert_eq!(action["Abort"]["operation"], expected["ok"]["operation"]);
                } else {
                    assert_eq!(action["Publication"]["step"]["Choose"]["resume"], false);
                }
                self.hold(&json!(key), rpc);
                self.boundaries.push(path.into());
            }
            "steps/first-freeze-decision" => {
                let req = self.command(&mut case("wire/first-decide"), &Json::Null);
                self.next = Some(self.choose(&req));
                self.boundaries.push(path.into()); // No standalone engine proof response.
            }
            path if path.starts_with("steps/discover-") => self.discover(path, &fixture),
            "approval/replace-update" | "approval/replace-noop" => self.approval(path, &fixture),
            "registry/policy-protected-now" | "steps/protected-cleanup" => {
                self.protection(path, &fixture)
            }
            path if fixture["check"] == "admit_dispatch"
                && path != "steps/reject-create-before-delete" =>
            {
                let input = &fixture["input"];
                if path == "steps/dispatch-before-confirm" {
                    let mut wire = case("wire/record-create");
                    let pending = &wire["input"]["request"]["body"];
                    for key in ["operation", "dispatch", "dirty_generation"] {
                        assert_eq!(pending[key], input[key]);
                    }
                    assert_eq!(wire["expect"]["ok"]["body"]["version"], input["version"]);
                    let mut req = self.command(&mut wire, &Json::Null);
                    req.path.push_str("/start");
                    assert_eq!(self.store.serve(&req), Response::json(409, expected));
                    return;
                } else {
                    let entry: String = self
                        .store
                        .stage
                        .0
                        .query_row(
                            "SELECT entry FROM v2_journal WHERE operation=?1 AND dispatch=?2",
                            rusqlite::params![
                                input["operation"].as_str().unwrap(),
                                input["dispatch"].as_str().unwrap()
                            ],
                            |r| r.get(0),
                        )
                        .unwrap();
                    let entry: Json = serde_json::from_str(&entry).unwrap();
                    assert_eq!(entry["version"], input["version"]);
                    assert_eq!(entry["outcome"], "pending");
                    if let Some(root) = input.get("resolution_root") {
                        assert_eq!(
                            stored(&self.store.stage, "SELECT header FROM v2_operations")["resolution_root"],
                            *root
                        );
                    }
                    assert_eq!(
                        self.store.dirty()["generation"] == input["dirty_generation"],
                        expected["ok"]["allowed"] == true
                    );
                }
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
            "steps/plan-recovery"
            | "steps/deploy-recovery"
            | "steps/retry-not-proven"
            | "steps/fail-not-proven"
            | "steps/gc-pinned"
            | "steps/gc-begin"
            | "steps/gc-edge"
            | "steps/recover-ticket"
            | "steps/gc-replay"
            | "steps/gc-drain"
            | "steps/retention-gc"
            | "registry/policy-was-retained" => self.boundaries.push(path.into()),
            _ => self.observe(path, &fixture),
        }
    }
}

fn run(name: &str) {
    execute(name, false)
}
fn execute(name: &str, complete: bool) {
    let fixture = case(&format!("scenarios/{name}"));
    let initial = &fixture["input"]["initial"];
    let mut schedule = Schedule {
        store: Store::new(initial),
        grant: initial["active"].clone(),
        next: None,
        delayed: BTreeMap::new(),
        delivered: BTreeMap::new(),
        held_wire: BTreeMap::new(),
        holder: "A".into(),
        gate_sequence: initial["gate_sequence"].clone(),
        charge: None,
        renewal: None,
        retry: None,
        retiring: None,
        duplicate: None,
        offline: None,
        boundaries: vec![],
    };
    for step in fixture["input"]["steps"].as_array().unwrap() {
        eprintln!("{name}: {step}");
        match step["run"].as_str() {
            Some(path @ ("wire/binding-new" | "registry/bootstrap-fresh"))
                if step["drop_reply"] == true =>
            {
                schedule.retry = Some(case(path)["input"]["request"].take());
                if path.starts_with("wire/") {
                    schedule.wire(path, step);
                } else {
                    schedule.inspect(path);
                }
            }
            Some(path) if path.starts_with("wire/") => schedule.wire(path, step),
            Some(path) if path.starts_with("participants/") => schedule.participant(path, step),
            Some(path) => schedule.inspect(path),
            None if step.get("provider").is_some() => schedule.provider_boundary(step),
            None => schedule.fault(step, initial),
        }
    }
    assert!(
        schedule.next.is_none()
            && schedule.delayed.is_empty()
            && schedule.delivered.is_empty()
            && schedule.offline.is_none()
            && schedule.retiring.is_none()
            && schedule.retry.is_none()
    );
    assert_eq!(schedule.boundaries.is_empty(), complete, "{name}: {:?}", schedule.boundaries);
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
        _ if expected.get("publications").is_some() => schedule.store.published(expected),
        _ => schedule.finish(expected, initial),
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
