//! Reconstruct the pre-dispatch discovery result. The stage reads go through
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

impl Schedule {
    pub(super) fn recover(&self, op: &str, suffix: &str, mut fields: Json) -> Json {
        fields["grant"] = self.grant.clone();
        let stage = self.grant["stage"].as_str().unwrap();
        let path = format!("/v2/stages/{stage}/operations/{op}/recover/{suffix}");
        let id = digest(&serde_json::to_vec(&(&path, &fields)).unwrap());
        let req = Request::new(Method::Post, path)
            .header("authorization", "Bearer test")
            .header(PROTOCOL_HEADER, "2")
            .header(LEASE_HEADER, self.grant["token"].to_string())
            .header(REQUEST_HEADER, &id[..32])
            .json(&fields);
        let reply = self.store.serve(&req);
        assert_eq!(reply.status, 200, "{suffix}: {}", body(&reply));
        body(&reply)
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
        let progress = &expected["progress"];
        for (key, db, query) in [
            ("installed", stage, "SELECT ack FROM v2_installs"),
            ("gate", index, "SELECT opened FROM v2_decisions"),
        ] {
            if !progress[key].is_null() {
                assert_eq!(stored(db, query), progress[key]);
            }
        }
        if !progress["flipped"].is_null() {
            assert_eq!(
                stored(index, "SELECT state FROM v2_owner_transfers")["receipt"],
                progress["flipped"]
            );
        }
        if !h["journal_root"].is_null() || !h["checkpoint"].is_null() {
            self.boundaries.push(path.into());
            return;
        }
        let roots = self.recover(&op, "roots", json!({}));
        assert_eq!(roots["predecessor"], h["predecessor_head"]);
        let limit = input["page_limit"].as_u64().unwrap();
        let mut pages =
            json!({"evidence":[],"plan":[],"resolutions":[],"journal":[],"obligations":[]});
        let mut intents = json!({});
        let mut evidence = json!({});
        let mut release = Json::Null;
        for (kind, root) in [("plan", &h["plan_root"]), ("resolutions", &h["resolution_root"])] {
            if root.is_null() {
                continue;
            }
            let mut after = Json::Null;
            loop {
                let page =
                    self.recover(&op, kind, json!({"root":root,"after":after,"limit":limit}));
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
        if let Some(root) = roots["evidence_root"].as_str() {
            let objects =
                gesta_state::v2::objects::Objects::open(stage, h["stage"].as_str().unwrap())
                    .unwrap();
            let leaf: Json =
                serde_json::from_slice(&objects.get("evidence_index", root).unwrap()).unwrap();
            let mut keys = Vec::new();
            for entry in leaf["entries"].as_array().unwrap() {
                let key = entry["key"].as_str().unwrap();
                keys.push(key);
                let record = self.recover(&op, "evidence", json!({"root":root,"evidence":key}));
                assert_eq!(record["entry"], *entry);
                let bytes = URL_SAFE_NO_PAD.decode(record["record"].as_str().unwrap()).unwrap();
                evidence[key] = json!(digest(&bytes));
                assert_eq!(entry["value"]["version"], evidence[key]);
            }
            assert!(keys.len() as u64 <= limit);
            pages["evidence"] = json!([{"after":null,"keys":keys,"next":null}]);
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
        let aborting = matches!(h["phase"].as_str(), Some("aborting" | "releasing" | "released"));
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
                if r["operation"] == op {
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
        // The null publication slots below are assertions about the ledgers,
        // not assumptions based on the fixture's expected phase.
        for (db, table) in [
            (index, "v2_decisions"),
            (index, "v2_owner_transfers"),
            (stage, "v2_journal"),
            (stage, "v2_installs"),
            (stage, "v2_verification"),
            (stage, "v2_checkpoints"),
        ] {
            if exists(db, table) {
                assert!(
                    !db.0
                        .query_row(
                            &format!("SELECT EXISTS(SELECT 1 FROM {table} WHERE operation=?1)"),
                            [&op],
                            |r| r.get::<_, bool>(0)
                        )
                        .unwrap(),
                    "{table}"
                );
            }
        }
        let actual = json!({"operation":op,"capacity":quote["reservation"]["id"],"predecessor":roots["predecessor"],"plan":h["plan_root"],"dirty":h["dirty"],"resolution":h["resolution_root"],"obligations":h["obligations_root"],"journal":{},"decision":null,"manifest":null,"intents":intents,"evidence":evidence,"pages":pages,
            "reader":{"operation":op,"client":self.holder,"writer_generation":self.grant["writer_generation"]},
            "progress":{"quote":quote["bounds"],"capacity_phase":capacity_phase,"plan_phase":plan_phase,"bounds_ack":ack,"aborting":aborting,"retired":retired,"release":release,"release_ack":release_ack,"shadow":null,"installed":null,"flipped":null,"gate":null,"stage_ack":null,"verification":null}});
        assert_eq!(&actual, expected, "{path}");
    }
}
