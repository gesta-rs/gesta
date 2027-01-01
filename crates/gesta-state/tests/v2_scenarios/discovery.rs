//! Reconstruct the discovery result. The stage reads go through
//! the writer check. Private progress comes only from committed participant
//! ledgers; a dropped acknowledgment is not evidence of a failed transaction.
use super::*;
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use gesta_state::v2::objects::digest;
use schedules::exists;
use support::Db;

fn debit(db: &Db, op: &str) -> Option<(Json, Json, bool)> {
    use rusqlite::OptionalExtension;
    if !exists(db, "v2_capacity") {
        return None;
    }
    db.0.query_row("SELECT quote,summary,released FROM v2_capacity WHERE operation=?1", [op], |r| {
        let quote: Vec<u8> = r.get(0)?;
        let summary: Option<Vec<u8>> = r.get(1)?;
        Ok((
            serde_json::from_slice(&quote).unwrap(),
            summary.map_or(Json::Null, |b| serde_json::from_slice(&b).unwrap()),
            r.get(2)?,
        ))
    })
    .optional()
    .unwrap()
}

fn recovery_request(grant: &Json, op: &str, suffix: &str, mut fields: Json) -> Request {
    fields["grant"] = grant.clone();
    let stage = grant["stage"].as_str().unwrap();
    let path = format!("/v2/stages/{stage}/operations/{op}/recover/{suffix}");
    let id = digest(&serde_json::to_vec(&(&path, &fields)).unwrap());
    Request::from_target(Method::Post, &path)
        .header("authorization", "Bearer test")
        .header(PROTOCOL_HEADER, "2")
        .header(LEASE_HEADER, grant["token"].to_string())
        .header(REQUEST_HEADER, &id[..32])
        .json(&fields)
}

#[test]
fn predecessor_evidence_resumes_after_the_last_returned_key() {
    let initial = &case("scenarios/abort-wins")["input"]["initial"];
    let store = Store::new(initial);
    let open = case("wire/retain-open");
    let header = check(&store.serve(&request(&open["input"]["request"])), &open["expect"]["ok"]);
    let read = |suffix, fields| {
        let op = header["operation"].as_str().unwrap();
        store.serve(&recovery_request(&initial["active"], op, suffix, fields))
    };
    let root = body(&read("roots", json!({})))["evidence_root"].take();
    let page =
        |after, limit| read("evidence-index", json!({"root":root,"after":after,"limit":limit}));
    let first = page(Json::Null, 1);
    assert_eq!(first.status, 200);
    let first = body(&first);
    assert_eq!(first["entries"].as_array().unwrap().len(), 1);
    assert_eq!(first["next"], first["entries"][0]["key"]);
    let second = page(first["next"].clone(), 1);
    assert_eq!(second.status, 200);
    let second = body(&second);
    assert_eq!(second["entries"].as_array().unwrap().len(), 1);
    assert!(second["entries"][0]["key"].as_str() > first["next"].as_str());
    assert_eq!(second["next"], Json::Null);
    assert_eq!(page(json!("bad"), 1).status, 400);
    for limit in [0, 257] {
        assert_eq!(page(Json::Null, limit).status, 400);
    }
}

impl Schedule {
    pub(super) fn recover(&self, op: &str, suffix: &str, fields: Json) -> Json {
        let reply = self.store.serve(&recovery_request(&self.grant, op, suffix, fields));
        assert_eq!(reply.status, 200, "{suffix}: {}", body(&reply));
        body(&reply)
    }

    fn journal(&self, op: &str, root: &Json, limit: u64, pages: &mut Json) -> Json {
        let mut versions = json!({});
        if root.is_null() {
            return versions;
        }
        let mut after = Json::Null;
        let mut query = format!("journal?limit={limit}");
        loop {
            let page = self.recover(op, &query, json!({"root":root}));
            let mut keys = vec![];
            for entry in page["entries"].as_array().unwrap() {
                let dispatch = entry["dispatch"].as_str().unwrap();
                let resource = entry["resource"].as_str().unwrap();
                let frame = self.recover(
                    op,
                    "journal",
                    json!({"root":root,"resource":resource,"dispatch":dispatch}),
                );
                assert_eq!(frame["entry"], *entry);
                let bytes = URL_SAFE_NO_PAD.decode(frame["record"].as_str().unwrap()).unwrap();
                assert_eq!(entry["length"], bytes.len());
                assert_eq!(entry["version"], digest(&bytes));
                assert!(versions[dispatch].is_null());
                versions[dispatch] = entry["version"].clone();
                keys.push(json!([resource, dispatch]));
            }
            let next = if let Some(cursor) = page["next"].as_str() {
                query = format!("journal?limit={limit}&cursor={cursor}");
                let token: Json =
                    serde_json::from_slice(&URL_SAFE_NO_PAD.decode(cursor).unwrap()).unwrap();
                assert_eq!(token["root"], *root);
                assert_eq!(keys.last().unwrap(), &token["after"]);
                token["after"].clone()
            } else {
                Json::Null
            };
            pages.as_array_mut().unwrap().push(json!({"after":after,"keys":keys,"next":next}));
            if next.is_null() {
                break;
            }
            after = next;
        }
        versions
    }

    pub(super) fn discover(&mut self, path: &str, fixture: &Json) {
        let stage = &self.store.stage;
        let index = &self.store.index;
        let input = &fixture["input"];
        let expected = &fixture["expect"]["ok"];
        assert_eq!(input["stage"], self.grant["stage"]);
        let op: String = scalar(stage, "SELECT pending FROM v2_writer_work");
        let h = self.recover(&op, "header", json!({}));
        assert_eq!(h["operation"], op);
        assert_eq!(h["operation"], expected["operation"]);
        assert_eq!(self.store.dirty(), expected["dirty"]);
        let roots = self.recover(&op, "roots", json!({}));
        assert_eq!(roots["predecessor"], h["predecessor_head"]);
        let limit = input["page_limit"].as_u64().unwrap();
        let mut pages =
            json!({"evidence":[],"plan":[],"resolutions":[],"journal":[],"obligations":[]});
        let mut intents = json!({});
        let mut evidence = json!({});
        let mut release = Json::Null;
        let journal = self.journal(&op, &h["journal_root"], limit, &mut pages["journal"]);
        for (kind, root) in [
            ("plan", &h["plan_root"]),
            ("resolutions", &h["resolution_root"]),
            ("obligations", &h["obligations_root"]),
            ("evidence", &roots["evidence_root"]),
        ] {
            if root.is_null() {
                continue;
            }
            let suffix = if kind == "evidence" { "evidence-index" } else { kind };
            let mut after = Json::Null;
            loop {
                let page =
                    self.recover(&op, suffix, json!({"root":root,"after":after,"limit":limit}));
                let mut keys = Vec::new();
                for entry in page["entries"].as_array().unwrap() {
                    let key = entry["key"].as_str().unwrap();
                    keys.push(key);
                    if kind == "plan" {
                        let record =
                            self.recover(&op, "intent", json!({"root":root,"dispatch":key}));
                        assert_eq!(record["entry"], *entry);
                        let bytes =
                            URL_SAFE_NO_PAD.decode(record["record"].as_str().unwrap()).unwrap();
                        assert_eq!(entry["value"]["intent"]["length"], bytes.len());
                        let version = digest(&bytes);
                        assert_eq!(entry["value"]["intent"]["version"], version);
                        intents[key] = json!(version);
                    } else if kind == "evidence" {
                        let record =
                            self.recover(&op, "evidence", json!({"root":root,"evidence":key}));
                        assert_eq!(record["entry"], *entry);
                        let bytes =
                            URL_SAFE_NO_PAD.decode(record["record"].as_str().unwrap()).unwrap();
                        assert_eq!(entry["value"]["length"], bytes.len());
                        evidence[key] = json!(digest(&bytes));
                        assert_eq!(entry["value"]["version"], evidence[key]);
                    }
                }
                if kind == "resolutions" {
                    for item in page["releases"].as_array().unwrap() {
                        assert!(release.is_null());
                        release = item.clone();
                    }
                }
                pages[kind]
                    .as_array_mut()
                    .unwrap()
                    .push(json!({"after":after,"keys":keys,"next":page["next"]}));
                if page["next"].is_null() {
                    break;
                }
                assert!(page["next"].as_str() > after.as_str());
                after = page["next"].clone();
            }
        }
        let (quote, summary, stage_released) = debit(stage, &op).unwrap();
        assert!(!stage_released);
        let mut ack = Json::Null;
        let capacity_phase = if let Some((registered, bounds, released)) = debit(index, &op) {
            assert_eq!(registered, quote);
            if !bounds.is_null() {
                assert_eq!(bounds, summary);
                ack = bounds;
                ack["admitted"] = json!(true);
            }
            if released {
                "index_released"
            } else if h["capacity"].is_null() {
                "both_charged"
            } else {
                "ready"
            }
        } else {
            "stage_charged"
        };
        let plan_phase = if summary.is_null() {
            "unfrozen"
        } else if ack.is_null() {
            "frozen"
        } else if h["phase"] == "frozen" {
            "bounds_accepted"
        } else {
            "admitted"
        };
        let closing = matches!(h["phase"].as_str(), Some("aborting" | "releasing" | "released"));
        let mut retired = Vec::new();
        if exists(index, "v2_unused_claims") {
            for row in index
                .0
                .prepare("SELECT receipt FROM v2_unused_claims ORDER BY resource")
                .unwrap()
                .query_map([], |r| r.get::<_, Vec<u8>>(0))
                .unwrap()
            {
                let r: Json = serde_json::from_slice(&row.unwrap()).unwrap();
                // Partial publication releases blocked claims under their
                // obligation root. Only abort retirements populate this list.
                if r["operation"] == op && r.get("root").is_none() {
                    retired.push(r["resource"].clone());
                }
            }
        }
        let release_ack = if exists(index, "v2_released_instances")
            && scalar::<bool>(index, "SELECT EXISTS(SELECT 1 FROM v2_released_instances)")
        {
            stored(index, "SELECT receipt FROM v2_released_instances")
        } else {
            Json::Null
        };
        let read = |db: &Db, table: &str, column: &str| -> Json {
            if !exists(db, table) {
                return Json::Null;
            }
            use rusqlite::OptionalExtension;
            let bytes: Option<Vec<u8>> =
                db.0.query_row(
                    &format!("SELECT {column} FROM {table} WHERE operation=?1"),
                    [&op],
                    |r| r.get(0),
                )
                .optional()
                .unwrap()
                .flatten();
            bytes.map_or(Json::Null, |b| serde_json::from_slice(&b).unwrap())
        };
        let manifest = if h["checkpoint"].is_null() {
            Json::Null
        } else {
            let mut prepared = self.recover(&op, "prepared", json!({"checkpoint":h["checkpoint"]}));
            assert_eq!(prepared["checkpoint"], h["checkpoint"]);
            prepared["manifest"].take()
        };
        let mut verification = Json::Null;
        let mut decision = Json::Null;
        if !manifest.is_null() {
            let proof = self.recover(&op, "publication", json!({"manifest":manifest}));
            let candidate = &proof["manifest"];
            assert_eq!(digest(&serde_json::to_vec(candidate).unwrap()), manifest);
            assert_eq!(digest(&serde_json::to_vec(&proof["checkpoint"]).unwrap()), h["checkpoint"]);
            verification = proof["cursor"].clone();
            let chosen = read(index, "v2_decisions", "manifest");
            if !chosen.is_null() {
                assert_eq!(&chosen, candidate);
                let sequence: i64 = index
                    .0
                    .query_row("SELECT sequence FROM v2_decisions WHERE operation=?1", [&op], |r| {
                        r.get(0)
                    })
                    .unwrap();
                decision = json!({"phase":"decided","stage":chosen["stage"],"operation":op,"manifest":manifest,"revision":chosen["revision"],"gate_sequence":sequence});
            } else if !read(index, "v2_abort_choices", "proof").is_null() {
                decision = json!({"phase":"aborting","operation":op});
            }
        }
        let aborting = closing || decision["phase"] == "aborting";
        let installed = read(stage, "v2_installs", "ack");
        let gate = read(index, "v2_decisions", "opened");
        let transfer = read(index, "v2_owner_transfers", "state");
        let mut shadow = Json::Null;
        if !transfer.is_null() {
            let step = transfer["next_batch"].as_u64().unwrap().checked_sub(1).unwrap();
            let bytes: Vec<u8> = index
                .0
                .query_row(
                    "SELECT reply FROM v2_owner_replies WHERE operation=?1 AND step=?2",
                    rusqlite::params![&op, step.to_string()],
                    |r| r.get(0),
                )
                .unwrap();
            shadow = serde_json::from_slice(&bytes).unwrap();
        }
        let mut stage_ack = Json::Null;
        if h["phase"] == "published" {
            stage_ack = installed.clone();
            assert_eq!(
                stage_ack.as_object_mut().unwrap().remove("participant"),
                Some(json!("stage"))
            );
        }
        let actual = json!({"operation":op,"capacity":quote["reservation"]["id"],"predecessor":roots["predecessor"],"plan":h["plan_root"],"dirty":self.store.dirty(),"resolution":h["resolution_root"],"obligations":h["obligations_root"],"journal":journal,"decision":decision,"manifest":manifest,"intents":intents,"evidence":evidence,"pages":pages,
            "reader":{"operation":op,"client":self.holder,"writer_generation":self.grant["writer_generation"]},
            "progress":{"quote":quote["bounds"],"capacity_phase":capacity_phase,"plan_phase":plan_phase,"bounds_ack":ack,"aborting":aborting,"retired":retired,"release":release,"release_ack":release_ack,"shadow":shadow,"installed":installed,"flipped":transfer["receipt"],"gate":gate,"stage_ack":stage_ack,"verification":verification}});
        assert_eq!(&actual, expected, "{path}");
    }
}
