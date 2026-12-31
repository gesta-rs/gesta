//! These fixtures start with a closed gate and an initialized shadow. They
//! provide the decision id but not its manifest bytes. Bind both participants
//! to a digest of the supplied decision and leaf instead. This projects the
//! transfer, not the preceding manifest validation or decision.
use super::{participants::action, *};
use gesta_state::v2::objects::{Objects, digest};
use rusqlite::params;

fn bytes(v: &Json) -> Vec<u8> {
    serde_json::to_vec(v).unwrap()
}

struct Split {
    store: Store,
    decision: Json,
    envelope: String,
}
impl Split {
    fn new(initial: &Json) -> Self {
        let store = Store::new(initial);
        let decision = &initial["decision"];
        let op = decision["operation"].as_str().unwrap();
        let stage = decision["stage"].as_str().unwrap();
        let seq = decision["gate_sequence"].as_i64().unwrap();
        let root = initial["expected_leaf"].as_str().unwrap();
        let leaf = &initial["source_delta"];
        assert_eq!(initial["gate"], "closed");
        assert_eq!(initial["gate_sequence"], seq);
        assert_eq!(initial["owners"], json!({}));
        assert_eq!(digest(&bytes(leaf)), root);
        let manifest = json!({"stage":stage,"operation":op,"revision":decision["revision"],"delta_root":root,"decision":decision});
        let envelope = digest(&bytes(&manifest));
        let local = &store.stage.0;
        Objects::open(&store.stage, stage).unwrap().put("owner_delta", root, bytes(leaf)).unwrap();
        local.execute_batch("CREATE TABLE v2_operations(stage TEXT PRIMARY KEY,free INTEGER,operation TEXT,opening BLOB,header BLOB);
            CREATE TABLE v2_checkpoints(operation TEXT PRIMARY KEY,checkpoint BLOB,manifest BLOB);
            CREATE TABLE v2_published_members(operation TEXT,resource TEXT,delta BLOB,PRIMARY KEY(operation,resource));").unwrap();
        let mut header = initial["active"].clone();
        header["phase"] = json!("installing");
        header["operation"] = json!(op);
        local
            .execute("UPDATE v2_writer_work SET pending=?1 WHERE stage=?2", params![op, stage])
            .unwrap();
        local
            .execute(
                "INSERT INTO v2_operations(stage,operation,header) VALUES(?1,?2,?3)",
                params![stage, op, bytes(&header)],
            )
            .unwrap();
        local
            .execute(
                "INSERT INTO v2_checkpoints VALUES(?1,?2,?3)",
                params![op, bytes(decision), bytes(&manifest)],
            )
            .unwrap();
        let index = &store.index.0;
        index.execute_batch("CREATE TABLE v2_decisions(stage TEXT,operation TEXT,manifest BLOB,sequence INTEGER,opened BLOB,PRIMARY KEY(stage,operation));
            CREATE TABLE v2_gates(stage TEXT PRIMARY KEY,sequence INTEGER,closed_by TEXT);
            CREATE TABLE v2_claims(resource TEXT PRIMARY KEY,operation TEXT,instance TEXT UNIQUE,stage TEXT,status TEXT,owner_generation INTEGER);
            CREATE TABLE v2_owner_transfers(stage TEXT,operation TEXT,state BLOB,cache BLOB,published INTEGER,PRIMARY KEY(stage,operation));
            CREATE TABLE v2_owner_frontier(stage TEXT,operation TEXT,first_key TEXT,upper_key TEXT,page TEXT,depth INTEGER,PRIMARY KEY(stage,operation,first_key));").unwrap();
        index
            .execute(
                "INSERT INTO v2_decisions VALUES(?1,?2,?3,?4,NULL)",
                params![stage, op, bytes(&manifest), seq],
            )
            .unwrap();
        index.execute("INSERT INTO v2_gates VALUES(?1,?2,?3)", params![stage, seq, op]).unwrap();
        let seed = &initial["shadow"];
        assert_eq!(
            *seed,
            json!({"operation":op,"manifest":decision["manifest"],"root":root,"complete":false,"visible":false,"leaf_index":0,"next_batch":0,"offset":0})
        );
        let mut state = seed.clone();
        let mut installation = decision.clone();
        installation["ownership_epoch"] = json!(0);
        state.as_object_mut().unwrap().extend(json!({"stage":stage,"manifest":envelope,"generation":seq,"installation":installation,"expanded_root":false,"pending":1,"budget":{"cache":65536,"shadow":65536,"frontier":4031,"receipts":4096},"receipt":null}).as_object().unwrap().clone());
        index
            .execute(
                "INSERT INTO v2_owner_transfers VALUES(?1,?2,?3,NULL,0)",
                params![stage, op, bytes(&state)],
            )
            .unwrap();
        index
            .execute(
                "INSERT INTO v2_owner_frontier VALUES(?1,?2,'','',?3,1)",
                params![stage, op, root],
            )
            .unwrap();
        for entry in leaf["entries"].as_array().unwrap() {
            let owner = &entry["value"]["after"];
            index
                .execute(
                    "INSERT INTO v2_claims VALUES(?1,?2,?3,?4,'reserved',?5)",
                    params![
                        entry["key"].as_str().unwrap(),
                        op,
                        owner["instances"][0]["id"].as_str().unwrap(),
                        stage,
                        owner["owner_generation"].as_i64().unwrap()
                    ],
                )
                .unwrap();
        }
        Self { store, decision: decision.clone(), envelope }
    }
    fn compare(&self, actual: &Json, expected: &Json) {
        assert_eq!(expected["manifest"], self.decision["manifest"]);
        let mut projected = expected.clone();
        projected["manifest"] = json!(self.envelope);
        assert_eq!(actual, &projected);
    }
    fn hidden(&self, fixture: &Json, grant: &Json) {
        let mut input = case("wire/reserve-owner")["input"]["request"].take();
        input["headers"][LEASE_HEADER] = json!(grant["token"].to_string());
        input["body"] = json!({"grant":grant,"resource":fixture["input"]["resource"],"operation":self.decision["operation"],"expected":null});
        assert_eq!(self.store.begin(&request(&input)), Response::json(409, &fixture["expect"]));
        assert_eq!(scalar::<i64>(&self.store.index, "SELECT count(*) FROM v2_owner_heads"), 0);
    }
}

fn split(name: &str) {
    let scenario = case(&format!("scenarios/{name}"));
    let initial = &scenario["input"]["initial"];
    let transfer = Split::new(initial);
    let store = &transfer.store;
    let index = &store.index;
    let grant = &initial["active"];
    let op = &transfer.decision["operation"];
    let locator: String = scalar(index, "SELECT locator FROM v2_bindings");
    let mut cursor = initial["shadow"].clone();
    cursor["manifest"] = json!(transfer.envelope);
    cursor["page"] = initial["expected_leaf"].clone();
    let mut next =
        Some(store.publication_fixture(grant, op, json!({"Fetch":cursor}), Some(locator)));
    let mut retry = None;
    for step in scenario["input"]["steps"].as_array().unwrap() {
        if step["fault"] == "restart" {
            assert!(next.is_none());
            continue;
        }
        let fixture = case(step["run"].as_str().unwrap());
        let msg = &fixture["input"]["message"];
        let expected = &fixture["expect"]["ok"];
        match fixture["check"].as_str() {
            Some("read_shadow") => {
                assert_eq!(fixture["input"]["operation"], *op);
                let state = stored(index, "SELECT state FROM v2_owner_transfers");
                let current = json!({"manifest":state["manifest"],"operation":state["operation"],"root":state["root"],"next_batch":state["next_batch"],"offset":state["offset"],"leaf_index":state["leaf_index"],"complete":state["pending"]==0,"visible":!state["receipt"].is_null()});
                transfer.compare(&current, expected);
                assert_eq!(
                    stored(index, "SELECT cache FROM v2_owner_transfers"),
                    initial["source_delta"]
                );
                continue;
            }
            Some("inspect_owner") => {
                transfer.hidden(&fixture, grant);
                continue;
            }
            _ => {}
        }
        let rpc = next.take().or_else(|| retry.take()).unwrap();
        let incoming = &action(&rpc)["Publication"];
        assert_eq!(incoming["grant"], msg["grant"]);
        assert_eq!(incoming["operation"], msg["operation"]);
        match fixture["input"]["action"].as_str().unwrap() {
            "stage_owners" => {
                transfer.compare(&incoming["step"]["Batch"], msg);
                let reply = store.send(&rpc);
                let saved =
                    stored(index, "SELECT reply FROM v2_owner_replies ORDER BY step DESC LIMIT 1");
                transfer.compare(&saved, expected);
                if step["drop_reply"] == true {
                    retry = Some(rpc);
                    continue;
                }
                next = Some(if saved["complete"] == true { reply } else { store.send(&reply) });
            }
            "publish_owners" => {
                assert_eq!(msg["manifest"], transfer.decision["manifest"]);
                assert_eq!(incoming["step"]["Flip"], msg["expected_batches"]);
                let reply = store.send(&rpc);
                transfer
                    .compare(&action(&reply)["Publication"]["step"]["Publish"]["ack"], expected);
            }
            kind => panic!("unexpected transfer {kind}"),
        }
    }
    assert!(next.is_none() && retry.is_none());
    let ok = &scenario["expect"]["ok"];
    transfer.compare(
        &stored(index, "SELECT state FROM v2_owner_transfers WHERE published=1 AND cache IS NULL")
            ["receipt"],
        &ok["registry_ack"],
    );
    assert_eq!(scalar::<i64>(index, "SELECT count(*) FROM v2_owner_replies"), ok["batches"]);
    assert_eq!(
        scalar::<i64>(
            index,
            "SELECT count(*) FROM v2_owner_changes JOIN v2_owner_heads USING(stage,generation)"
        ),
        ok["owner_count"]
    );
    assert_eq!(scalar::<String>(index, "SELECT closed_by FROM v2_gates"), *op);
    assert_eq!(ok["gate"], "closed");
}
#[test]
fn split_one_leaf() {
    split("split-one-leaf");
}
#[test]
fn split_bytes() {
    split("split-bytes");
}
