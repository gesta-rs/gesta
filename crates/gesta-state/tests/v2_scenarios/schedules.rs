use super::*;
use support::Db;

// A full schedule fails if any action has only a transport projection. The
// provider and engine projections are separate tests and print their boundaries.
macro_rules! schedules {
    ($complete:literal; $($test:ident),+ $(,)?)=>{$(#[test]fn $test(){execute(&stringify!($test).replace('_',"-"),$complete);})+}
}
mod full {
    use super::*;
    schedules!(true; clean_abort,opening_refusal,capacity_refusal,renewal_fences_stale,
        partial_renewal,renewal_expires,partial_charge_refused,release_after_reuse,
        frozen_plan_underquote,local_only,concurrent_bootstrap,lost_registration,retained_copy,
        abort_definitive_refusal,conflicting_journal,ordinary_update,ordinary_cleanup,delete_last,
        redeploy_after_abort, protected_cleanup, reduce_update, reduce_noop, refuse_abort_success,
        lost_provider_outcome,partial_deployment,concurrent_journal,delete_first_crash,
        delete_first_before_call,replacement_create_crash,replacement_before_create,create_first_replacement);
}
// The entire discovery response is compared, including private ledger reads.
// This is not a claim that an HTTP discovery endpoint exposes those ledgers.
mod ledger_discovery {
    use super::*;
    schedules!(true; aborted_claim,abandoned_capacity,dirty_before_intent,replay_after_takeover,
        lost_charge_ack,partial_charge_takeover,release_interrupted,freeze_crash,admission_reply_lost,
        confirmation_crash,confirmation_reply_lost,aggregate_admission_lost,abort_wins,decision_wins,
        dirty_advanced,ownership_batch_crash);
}
mod projected {
    use super::*;
    schedules!(false;
        capacity_offline,late_provider_success,pinned_reader,cleanup_crash,
        bounds_fencing,fresh_client_recovery,capacity_exhausted);
}

pub(super) fn exists(db: &Db, table: &str) -> bool {
    db.0.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name=?1)",
        [table],
        |row| row.get(0),
    )
    .unwrap()
}
pub(super) fn active(db: &Db) -> Json {
    let mut lease = stored(db, "SELECT lease FROM v2_writers");
    assert_eq!(lease["phase"], "Ready");
    let mut grant = lease["fence"].take();
    grant["mode"] = json!(if lease["operation"].is_null() { "active" } else { "recovery_only" });
    for key in ["operation", "token"] {
        grant[key] = lease[key].take();
    }
    grant
}

impl Schedule {
    pub(super) fn owner_request(&self, input: &Json) -> Json {
        let mut read = case("wire/read-before");
        let stage = self.grant["stage"].as_str().unwrap();
        let id = input["resource"].as_str().unwrap();
        read["input"]["request"]["path"] =
            json!(format!("/v2/stages/{stage}/planning/declarations/{id}?pin={:032x}", 55));
        read
    }

    pub fn observe(&mut self, path: &str, fixture: &Json) {
        let ok = &fixture["expect"]["ok"];
        let stage = &self.store.stage;
        let index = &self.store.index;
        let input = &fixture["input"];
        match path {
            "registry/bootstrap-fresh"
            | "registry/bootstrap-repeat"
            | "registry/bootstrap-competing" => {
                let mut template = case("wire/bootstrap")["input"]["request"].take();
                let mut payload = if path == "registry/bootstrap-repeat" {
                    let retry = self.retry.take().unwrap();
                    assert_eq!(retry, input["request"]);
                    retry
                } else {
                    input["request"].clone()
                };
                template["headers"][REQUEST_HEADER] =
                    payload.as_object_mut().unwrap().remove("request").unwrap();
                template["body"] = payload;
                let reply = self.store.serve(&request(&template));
                if ok.is_null() {
                    assert_eq!(reply, Response::json(409, &fixture["expect"]));
                } else {
                    check(&reply, &json!({"status":200,"body":ok}));
                }
            }
            "steps/retry-concurrent-bootstrap" | "steps/retry-lost-registration" => {
                // Both contracts explicitly source this input from the caller.
                // Compare it to the lost send, then replay the caller's copy.
                assert_eq!(input["source"], "caller");
                let caller = input["request"].clone();
                assert_eq!(self.retry.replace(caller).unwrap(), ok["request"]);
                assert_eq!(self.retry.as_ref(), Some(&ok["request"]));
            }
            "steps/fully-released" | "steps/fresh-only" => {
                let mut used = json!({"stage_bytes":self.store_used(stage),"index_bytes":self.store_used(index),"opening_bytes":4096-scalar::<i64>(stage,"SELECT free FROM v2_operations")});
                if ok.get("operation").is_some() {
                    used["operation"] =
                        json!(scalar::<String>(stage, "SELECT operation FROM v2_operations"));
                }
                assert_eq!(&used, ok);
            }
            "steps/check-empty" => self.check_state(ok),
            "steps/capacity-full" => {
                let free = self.store.balances();
                assert!(free["stage_free"].as_i64().unwrap() < input["bytes"].as_i64().unwrap());
                self.boundaries.push(path.into());
            }
            "steps/emergency" => {
                // The regular journal accepts the same sealed unknown frame; there is no
                // server command to reduce an oversized external provider result.
                let req = self.command(&mut case("wire/record-create-unknown"), &Json::Null);
                let reply = self.store.serve(&req);
                assert_eq!(reply.status, 200);
                assert_eq!(body(&reply)["version"], ok["version"]);
                assert_eq!(
                    scalar::<String>(stage, "SELECT reservation FROM v2_capacity WHERE released=0"),
                    input["reservation"]
                );
                self.boundaries.push(path.into());
            }
            "steps/journal-unknown" => {
                let mut entry: Json =
                    serde_json::from_str(&scalar::<String>(stage, "SELECT entry FROM v2_journal"))
                        .unwrap();
                // Only two versions exist: the original pending token and its unknown successor.
                let prior: String = stage
                    .0
                    .query_row(
                        "SELECT version FROM v2_journal_versions WHERE version<>?1",
                        [entry["version"].as_str().unwrap()],
                        |r| r.get(0),
                    )
                    .unwrap();
                entry["expected"] = json!(prior);
                assert_eq!(entry, *ok);
            }
            "steps/inspect-shadow" | "steps/block-claim" => {
                let reply = if path == "steps/inspect-shadow" {
                    let req = self.command(&mut self.owner_request(input), &Json::Null);
                    self.store.serve(&req)
                } else {
                    assert_eq!(input["stage"], self.grant["stage"]);
                    let instance: String = scalar(
                        stage,
                        "SELECT instance FROM v2_declarations WHERE status='reserved' ORDER BY resource LIMIT 1",
                    );
                    self.store.private(&json!({"locator":null,"action":{"Claim":{"grant":self.grant,"claim":{
                        "resource":input["resource"],"operation":input["operation"],"instance":instance
                    }}}}))
                };
                assert_eq!(reply, Response::json(409, &fixture["expect"]));
                assert!(scalar::<bool>(index, "SELECT closed_by IS NOT NULL FROM v2_gates"));
                assert_eq!(
                    scalar::<i64>(
                        index,
                        "SELECT count(*) FROM v2_owner_changes JOIN v2_owner_heads USING(stage,generation)"
                    ),
                    0
                );
            }
            "steps/visible-no-shadow" => {
                let open = scalar::<bool>(index, "SELECT closed_by IS NULL FROM v2_gates");
                let shadow = scalar::<bool>(
                    index,
                    "SELECT EXISTS(SELECT 1 FROM v2_owner_transfers WHERE published=0)",
                );
                let reclaimable =
                    scalar::<bool>(stage, "SELECT EXISTS(SELECT 1 FROM v2_retired_work)");
                let mut owners = json!({});
                let mut stmt=index.0.prepare("SELECT resource,claim FROM v2_owner_changes JOIN v2_owner_heads USING(stage,generation)").unwrap();
                let mut rows = stmt.query([]).unwrap();
                while let Some(row) = rows.next().unwrap() {
                    let resource: String = row.get(0).unwrap();
                    owners[resource] =
                        serde_json::from_slice(&row.get::<_, Vec<u8>>(1).unwrap()).unwrap();
                }
                assert_eq!(
                    json!({"owners":owners,"shadow":shadow.then_some(true),"reclaimable":reclaimable,"gate":if open{"open"}else{"closed"}}),
                    *ok
                );
            }
            "steps/both-live" | "steps/after-cleanup" => {
                self.check_state(ok);
                assert_eq!(
                    scalar::<bool>(
                        index,
                        "SELECT EXISTS(SELECT 1 FROM v2_copy_claims WHERE status='outstanding')"
                    ),
                    path == "steps/both-live"
                );
            }
            "steps/retain-evidence" => {
                let (id, version, length): (String, String, i64) = stage
                    .0
                    .query_row("SELECT evidence,version,length FROM v2_disposition_pins", [], |r| {
                        Ok((r.get(0)?, r.get(1)?, r.get(2)?))
                    })
                    .unwrap();
                assert_eq!(
                    json!({"disposition":id,"reference":{"version":version,"length":length}}),
                    *ok
                );
            }
            "steps/reserve-0"
            | "steps/reserve-1"
            | "steps/reserve-2"
            | "steps/reserve-replacement" => {
                let mut wire = case("wire/reserve-owner");
                wire["input"]["request"]["body"] = input.clone();
                wire["input"]["request"]["body"]["grant"] = self.grant.clone();
                let id = format!("aa{}", &input["resource"].as_str().unwrap()[2..]);
                let req = self.command(&mut wire, &json!({"request_id":id}));
                let reply = self.store.serve(&req);
                assert_eq!(reply.status, 200, "{}", body(&reply));
                let mut record = body(&reply);
                if record.get("declaration").is_some() {
                    record =
                        json!({"declaration":record["declaration"],"reserved":record["resource"]});
                }
                assert_eq!(record, *ok);
            }
            "steps/reject-create-before-delete" => {
                let req = self.command(
                    &mut case("wire/record-replacement-create"),
                    &json!({"request_id":"aa0000000000000000000000000000bb"}),
                );
                assert_eq!(self.store.serve(&req), Response::json(409, &fixture["expect"]));
            }
            "steps/two-obligations" | "steps/deleted-prior" => {
                let proposed = scalar::<String>(
                    stage,
                    "SELECT instance FROM v2_replacements WHERE confirmed=1",
                );
                let current = scalar::<String>(
                    stage,
                    "SELECT instance FROM v2_declarations WHERE status='published'",
                );
                let deleted = exists(stage,"v2_journal") && stage.0.query_row(
                    "SELECT EXISTS(SELECT 1 FROM v2_journal j
                     JOIN v2_effective_dispatches d USING(operation,dispatch,resource)
                     JOIN v2_operations USING(operation) WHERE d.resource=?1 AND d.instance=?2
                     AND d.action='replace_delete_first' AND json_extract(j.entry,'$.outcome')='deleted_prior')",
                    rusqlite::params![input["resource"].as_str().unwrap(),&current],|r|r.get::<_,bool>(0)).unwrap();
                let live = (!deleted).then_some(current);
                let cleanup: Vec<_> = live.iter().collect();
                assert_eq!(json!({"proposed":proposed,"current":live,"cleanup":cleanup}), *ok);
            }
            "steps/initial-dirty" | "steps/later-dirty" => {
                // Use the wire request carrying the intended cumulative root, but
                // send only the incremental members specified by this step.
                let mut wire = case(if path == "steps/initial-dirty" {
                    "wire/first-mark"
                } else {
                    "wire/partial-mark"
                });
                let body = &mut wire["input"]["request"]["body"];
                body["members"] = input["add"].clone();
                body["expected_generation"] = input["expected_generation"].clone();
                let req=self.command(&mut wire,&json!({"request_id":format!("ae{:030x}",input["expected_generation"].as_u64().unwrap())}));
                assert_eq!(self.store.serve(&req), Response::json(200, ok));
            }
            "steps/old-clear" => {
                let mut wire = case("wire/first-mark");
                let payload = &mut wire["input"]["request"]["body"];
                payload["operation"] = input["operation"].clone();
                payload["members"] = json!([]);
                payload["root"] = Json::Null;
                payload["expected_generation"] = input["expected_generation"].clone();
                let req = self
                    .command(&mut wire, &json!({"request_id":"af000000000000000000000000000001"}));
                assert_eq!(self.store.serve(&req), Response::json(409, &fixture["expect"]));
            }
            "steps/cleared-current" => assert_eq!(self.store.dirty(), *ok),
            "steps/read-initial-root" | "steps/read-other-root" | "steps/read-merged-root" => {
                assert_eq!(stored(stage, "SELECT header FROM v2_operations")["journal_root"], *ok)
            }
            "steps/resume-header" | "steps/advanced-resume-header" => {
                let req = self.command(
                    &mut case("wire/recover-pre-obligations"),
                    &json!({"request_id":"ae000000000000000000000000000010"}),
                );
                assert_eq!(body(&self.store.serve(&req)), *ok);
            }
            "steps/close-failed" => {
                // SQL retires the claim as part of settlement, not on a separate route.
                let req = self.command(&mut case("wire/settle-obligations"), &Json::Null);
                let retire = self.work(&req);
                let ack = self.store.send(&retire);
                assert_eq!(ack.status, 202);
                self.next = Some(ack);
                let released = stored(index, "SELECT receipt FROM v2_unused_claims");
                for key in ["dispatch", "operation", "resource"] {
                    assert_eq!(released[key], input[key]);
                }
                assert_eq!(
                    index
                        .0
                        .query_row(
                            "SELECT NOT EXISTS(SELECT 1 FROM v2_claims WHERE resource=?1)",
                            [input["resource"].as_str().unwrap()],
                            |r| r.get::<_, bool>(0)
                        )
                        .unwrap(),
                    ok["released"]
                );
                assert!(ok["released"].as_bool().unwrap());
            }
            "steps/pause-renew" => {
                let req = self.command(&mut case("wire/first-open"), &Json::Null);
                assert_eq!(self.store.serve(&req), Response::json(409, &fixture["expect"]));
            }
            "steps/renewed-both" => {
                assert_eq!(active(stage), ok["stage"]);
                assert_eq!(active(index), ok["registry"]);
            }
            "steps/ready" => self.store.charge(ok, true),
            "steps/not-ready" => {
                assert_eq!(
                    scalar::<String>(stage, "SELECT reservation FROM v2_capacity WHERE released=0"),
                    input["id"]
                );
                let h = stored(stage, "SELECT coalesce(header,opening) FROM v2_operations");
                assert_eq!(h["operation"], input["operation"]);
                assert_eq!(h["stage"], input["stage"]);
                assert_eq!(h["phase"], "opening");
                assert!(h["capacity"].is_null());
                assert_eq!(
                    scalar::<bool>(stage, "SELECT summary IS NOT NULL FROM v2_capacity"),
                    ok["dispatch_allowed"]
                );
                assert_eq!(ok["phase"], "stage_charged");
            }
            "steps/abort-ambiguous" => {
                let req = self.command(&mut case("wire/abort-unknown"), &Json::Null);
                assert_eq!(self.store.serve(&req), Response::json(409, &fixture["expect"]));
            }
            "steps/no-owner" => {
                self.check_owner(&ok["active"]);
                assert_eq!(
                    scalar::<String>(
                        index,
                        "SELECT operation FROM v2_claims WHERE status='reserved'"
                    ),
                    ok["reserved"]
                );
            }
            "steps/current-dirty" => {
                assert_eq!(scalar::<String>(stage, "SELECT head FROM v2_writer_work"), ok["head"]);
                let available: bool = stage
                    .0
                    .query_row(
                        "SELECT NOT EXISTS (SELECT 1 FROM v2_dirty_members WHERE resource=?1)",
                        [input["resource"].as_str().unwrap()],
                        |r| r.get(0),
                    )
                    .unwrap();
                assert_eq!(available, ok["available"]);
            }
            "steps/reuse-key" => {
                let key = &input["key"];
                let (id,instance):(String,String)=stage.0.query_row("SELECT resource,instance FROM v2_declarations WHERE parent='' AND name=?1 AND token=?2 AND operation=?3 AND confirmed=1",rusqlite::params![key["name"].as_str().unwrap(),key["type"].as_str().unwrap(),input["operation"].as_str().unwrap()],|r|Ok((r.get(0)?,r.get(1)?))).unwrap();
                assert_eq!(json!({"id":id,"instance":instance}), *ok);
            }
            _ => panic!("unknown observation {path}"),
        }
    }

    fn store_used(&self, db: &Db) -> i64 {
        if !exists(db, "v2_capacity") {
            return 0;
        }
        let query = if std::ptr::eq(db, &self.store.index) {
            "SELECT coalesce(sum(json_extract(CAST(quote AS TEXT),'$.reservation.index_bytes')),0) FROM v2_capacity WHERE released=0"
        } else {
            "SELECT coalesce(sum(json_extract(CAST(quote AS TEXT),'$.reservation.stage_bytes')),0) FROM v2_capacity WHERE released=0"
        };
        scalar(db, query)
    }

    pub(super) fn check_owner(&self, owner: &Json) {
        let db = &self.store.index;
        if owner.is_null() {
            if exists(db, "v2_owner_heads") {
                assert_eq!(
                    scalar::<i64>(
                        db,
                        "SELECT count(*) FROM v2_owner_changes JOIN v2_owner_heads USING(stage,generation) WHERE CAST(claim AS TEXT)!='null'"
                    ),
                    0
                );
            }
        } else {
            let bytes:Vec<u8>=db.0.query_row("SELECT claim FROM v2_owner_changes JOIN v2_owner_heads USING(stage) WHERE resource=?1 AND v2_owner_changes.generation<=v2_owner_heads.generation ORDER BY v2_owner_changes.generation DESC LIMIT 1",[owner["resource"].as_str().unwrap()],|r|r.get(0)).unwrap();
            assert_eq!(serde_json::from_slice::<Json>(&bytes).unwrap(), *owner);
        }
    }
    fn check_state(&self, ok: &Json) {
        if let Some(head) = ok.get("head") {
            assert_eq!(
                scalar::<String>(&self.store.stage, "SELECT head FROM v2_writer_work"),
                *head
            );
        }
        if let Some(owner) = ok.get("owner") {
            self.check_owner(owner);
        }
        if let Some(count) = ok.get("reservations") {
            // v9 counts capacity reservations. The writer's fence counter also
            // counts outstanding owner claims, including unknown creations.
            let outstanding = ok["outstanding"].as_array().map_or(0, Vec::len);
            for db in [&self.store.index, &self.store.stage] {
                let debits = if exists(db, "v2_capacity") {
                    scalar::<i64>(db, "SELECT count(*) FROM v2_capacity WHERE released=0")
                } else {
                    0
                };
                assert_eq!(debits, *count);
                assert_eq!(
                    scalar::<i64>(db, "SELECT reservations FROM v2_writer_work"),
                    debits + outstanding as i64
                );
            }
        }
    }
    pub fn finish(&self, ok: &Json, initial: &Json) {
        let index = &self.store.index;
        let stage = &self.store.stage;
        if let Some(identity) = ok.get("identity") {
            check(
                &self.store.serve(&request(&case("wire/identity")["input"]["request"])),
                &json!({"status":200,"body":identity}),
            );
            assert_eq!(scalar::<i64>(index, "SELECT count(*) FROM v2_projects"), ok["projects"]);
            for id in ok["absent"].as_array().unwrap() {
                assert_ne!(identity["store"], *id);
                assert_ne!(identity["default_project"], *id);
            }
            return;
        }
        if ok.get("binding").is_some() {
            assert_eq!(scalar::<i64>(index, "SELECT count(*) FROM v2_bindings"), ok["bindings"]);
            assert_eq!(
                scalar::<i64>(index, "SELECT registered_at FROM v2_bindings"),
                ok["membership_generation"]
            );
            for id in ok["absent"].as_array().unwrap() {
                assert!(
                    !index
                        .0
                        .query_row(
                            "SELECT EXISTS(SELECT 1 FROM v2_bindings WHERE ?1 IN (stack,stage))",
                            [id.as_str().unwrap()],
                            |row| row.get::<_, bool>(0)
                        )
                        .unwrap()
                );
            }
            assert_eq!(
                self.store.serve(&request(&case("wire/binding-replay")["input"]["request"])),
                Response::json(200, &ok["binding"])
            );
            return;
        }
        self.check_state(ok);
        if self.cleanup == Some(gesta_iac::ownership::Disposition::Refuse) {
            let prior = stored(
                index,
                "SELECT claim FROM v2_owner_changes JOIN v2_owner_heads USING(stage,generation)",
            );
            let mut copies: Vec<_> = prior["instances"]
                .as_array()
                .unwrap()
                .iter()
                .map(|i| i["id"].as_str().unwrap())
                .collect();
            copies.sort_unstable();
            let mut expected: Vec<_> =
                ok["instances"].as_array().unwrap().iter().map(|i| i.as_str().unwrap()).collect();
            expected.sort_unstable();
            assert_eq!(copies, expected);
        }
        if exists(stage, "v2_reductions")
            && scalar::<bool>(stage, "SELECT EXISTS(SELECT 1 FROM v2_reductions)")
        {
            assert_eq!(scalar::<i64>(stage, "SELECT count(*) FROM v2_journal"), ok["updates"]);
            assert_eq!(scalar::<i64>(stage, "SELECT count(*) FROM v2_replacements"), 0);
            assert_eq!(scalar::<i64>(index, "SELECT count(*) FROM v2_copy_claims"), 0);
            assert_eq!(
                scalar::<i64>(index, "SELECT sequence FROM v2_gates WHERE closed_by IS NULL"),
                initial["gate_sequence"]
            );
        }
        if let Some(owners) = ok["owners"].as_object() {
            assert_eq!(
                scalar::<i64>(
                    index,
                    "SELECT count(*) FROM v2_owner_changes JOIN v2_owner_heads USING(stage,generation)"
                ),
                owners.len() as i64
            );
            for owner in owners.values() {
                self.check_owner(owner);
            }
        }
        if let Some(ids) = ok["dispatches"].as_array() {
            let actual: Vec<String> = if exists(stage, "v2_journal") {
                stage
                    .0
                    .prepare("SELECT dispatch FROM v2_journal ORDER BY rowid")
                    .unwrap()
                    .query_map([], |row| row.get(0))
                    .unwrap()
                    .collect::<Result<_, _>>()
                    .unwrap()
            } else {
                vec![]
            };
            assert_eq!(actual, *ids);
        }
        if let Some(ids) = ok.get("active_instances") {
            let owner = stored(
                index,
                "SELECT claim FROM v2_owner_changes JOIN v2_owner_heads USING(stage,generation)",
            );
            let instances: Vec<_> =
                owner["instances"].as_array().unwrap().iter().map(|i| &i["id"]).collect();
            assert_eq!(json!(instances), *ids);
        }
        if let Some(dispositions) = ok.get("dispositions") {
            let change = stored(
                index,
                "SELECT disposition FROM v2_owner_changes JOIN v2_owner_heads USING(stage,generation)",
            );
            assert_eq!(
                json!([change].into_iter().filter(|v| !v.is_null()).collect::<Vec<_>>()),
                *dispositions
            );
        }
        if let Some(receipt) = ok.get("receipt") {
            assert_eq!(stored(stage, "SELECT receipt FROM v2_results"), *receipt);
        }
        if let Some(pending) = ok.get("pending") {
            assert_eq!(scalar::<String>(stage, "SELECT pending FROM v2_writer_work"), *pending);
        }
        if let Some(operation) = ok.get("operation") {
            assert_eq!(
                scalar::<String>(
                    stage,
                    "SELECT operation FROM v2_declarations WHERE status='published'"
                ),
                *operation
            );
        }
        if let Some(dirty) = ok.get("dirty") {
            assert_eq!(self.store.dirty(), *dirty);
        }
        if let Some(expected) = ok.get("active") {
            assert_eq!(active(stage), *expected);
            assert_eq!(active(index), *expected);
        }
        if let Some(free) = ok.get("free_bytes") {
            assert_eq!(self.store.balances(), *free);
        }
        if let Some(retired) = ok.get("retired") {
            let ids: Vec<String> = if exists(stage, "v2_retired") {
                stage
                    .0
                    .prepare("SELECT resource FROM v2_retired ORDER BY resource")
                    .unwrap()
                    .query_map([], |row| row.get(0))
                    .unwrap()
                    .collect::<Result<_, _>>()
                    .unwrap()
            } else {
                vec![]
            };
            assert_eq!(json!(ids), *retired);
        }
        if let Some(pins) = ok.get("pins") {
            assert_eq!(
                scalar::<i64>(stage, "SELECT count(*) FROM v2_read_pins WHERE released=0"),
                *pins
            );
        }
        if let Some(revision) = ok.get("historical_revision") {
            assert_eq!(
                scalar::<i64>(
                    stage,
                    "SELECT DISTINCT json_extract(CAST(pin AS TEXT),'$.revision') FROM v2_read_pins"
                ),
                *revision
            );
        }
        if let Some(count) = ok.get("registry_publications") {
            let publications = if exists(index, "v2_decisions") {
                scalar::<i64>(index, "SELECT count(*) FROM v2_decisions")
            } else {
                0
            };
            assert_eq!(publications, *count);
        }
        if let Some(outstanding) = ok.get("outstanding") {
            let entry: Json =
                serde_json::from_str(&scalar::<String>(stage, "SELECT entry FROM v2_journal"))
                    .unwrap();
            assert_eq!(json!([entry["dispatch"]]), *outstanding);
            assert_eq!(entry["operation"], self.grant["operation"]);
            assert_eq!(self.grant["mode"], "recovery_only");
        } else if ok.get("free_bytes").is_none() && ok.get("pending").is_none() {
            let balances = self.store.balances();
            for key in ["free", "stage_free", "index_free"] {
                assert_eq!(balances[key], initial[key]);
            }
        }
    }
}

#[test]
fn standalone_pin_wire_vectors() {
    let mut initial = case("scenarios/pinned-reader")["input"]["initial"].take();
    let during = case("wire/pin-during");
    initial["gate_sequence"] = during["input"]["before"]["gate_sequence"].clone();
    initial["dirty"] = during["input"]["before"]["dirty"].clone();
    let dirty = Store::new(&initial);
    for name in ["pin-during", "read-during", "unpin-during"] {
        let fixture = case(&format!("wire/{name}"));
        check(&dirty.serve(&request(&fixture["input"]["request"])), &fixture["expect"]["ok"]);
    }
    let pin = case("wire/pin-before");
    initial["gate_sequence"] = pin["input"]["before"]["gate_sequence"].clone();
    initial["dirty"] = pin["input"]["before"]["dirty"].clone();
    let store = Store::new(&initial);
    for name in
        ["pin-before", "read-before", "payload", "wrong-page", "foreign-version", "unpin-before"]
    {
        let fixture = case(&format!("wire/{name}"));
        check(&store.serve(&request(&fixture["input"]["request"])), &fixture["expect"]["ok"]);
    }
}
