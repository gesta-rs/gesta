use super::*;
use gesta_state::{
    front::{self, Route},
    sql::SqlError,
    v2::{self, writer},
};
use rusqlite::{Connection, types::FromSql};
use support::Db;

pub struct Store {
    pub index: Db,
    pub stage: Db,
    pub now: u64,
}

fn transaction(db: &Db, run: impl FnOnce(&Db) -> Result<Response, SqlError>) -> Response {
    let tx = db.0.unchecked_transaction().unwrap();
    let reply = run(db).unwrap();
    tx.commit().unwrap();
    reply
}

pub fn scalar<T: FromSql>(db: &Db, query: &str) -> T {
    db.0.query_row(query, [], |r| r.get(0)).unwrap()
}

pub fn stored(db: &Db, query: &str) -> Json {
    serde_json::from_slice(&scalar::<Vec<u8>>(db, query)).unwrap()
}

impl Store {
    pub fn new(initial: &Json) -> Self {
        let db = || Db(Connection::open_in_memory().unwrap());
        let store = Self { index: db(), stage: db(), now: initial["now_ms"].as_u64().unwrap_or(0) };
        if initial.is_null() {
            return store;
        }
        for name in ["bootstrap", "create-project"] {
            store.wire(name);
        }
        if initial.get("binding").is_some() || initial.get("source_delta").is_some() {
            let registered = store.wire("binding-new");
            if let Some(binding) = initial.get("binding") {
                assert_eq!(&registered, binding);
            } else {
                assert_eq!(registered["stage"], initial["active"]["stage"]);
            }
            // Create the authorities through a real lease, then load only the initial
            // fence counters and lease. No scenario result, cursor or claim is seeded.
            let lease = case("wire/initial-lease");
            let mut input = lease["input"]["request"].clone();
            input["body"]["nonce"] = json!("e".repeat(32));
            input["headers"][REQUEST_HEADER] = json!("f".repeat(32));
            let mut issued = lease["expect"]["ok"].clone();
            issued["body"]["grant"]["nonce"] = input["body"]["nonce"].clone();
            issued["body"]["grant"]["expires_ms"] = json!(store.now + 60000);
            let actual = check(&store.serve(&request(&input)), &issued);
            let active = &initial["active"];
            let (grant, phase, deadline) = if active.is_null() {
                let mut prior = actual["grant"].clone();
                prior["writer_generation"] = initial["writer_generation"].clone();
                prior["token"] = initial["token"].clone();
                (prior, "Closed", 0)
            } else {
                (active.clone(), "Ready", active["expires_ms"].as_i64().unwrap())
            };
            let grant: writer::Grant = serde_json::from_value(grant).unwrap();
            let blob=serde_json::to_vec(&json!({"phase":phase,"token":grant.token,"fence":grant.fence,"operation":grant.operation,"promoted":null})).unwrap();
            for db in [&store.index, &store.stage] {
                assert_eq!(
                    db.0.execute(
                        "UPDATE v2_writers SET lease=?1,deadline=?2 WHERE stage=?3",
                        rusqlite::params![blob, deadline, grant.fence.stage]
                    )
                    .unwrap(),
                    1
                );
            }
            if initial.get("source_delta").is_none() {
                store.seed(initial);
            }
        }
        store
    }

    pub fn begin(&self, req: &Request) -> Response {
        match front::route_v2(req, Some("test")) {
            Route::Index => (),
            Route::Respond(reply) => return reply,
            _ => panic!("not a v2 request"),
        }
        let routed = match writer::routed(req) {
            Ok(route) => route,
            Err(reply) => return reply,
        };
        let reply = transaction(&self.index, |db| v2::index(db, &routed.request, self.now));
        routed.forward(reply)
    }

    // Explicit private fixture inputs (including deliberately conflicting
    // messages) still pass the real receiving authority's writer check.
    pub fn publication_fixture(
        &self,
        grant: &Json,
        operation: &Json,
        step: Json,
        locator: Option<String>,
    ) -> Response {
        let rpc = json!({"locator":locator,"action":{"Publication":{"grant":grant,"operation":operation,"step":step}}});
        self.private(&rpc)
    }

    pub fn private(&self, rpc: &Json) -> Response {
        let stage = rpc["locator"].is_string();
        if stage {
            assert_eq!(
                rpc["locator"],
                scalar::<String>(&self.index, "SELECT locator FROM v2_bindings")
            );
        }
        let db = if stage { &self.stage } else { &self.index };
        transaction(db, |db| {
            v2::participant(db, &serde_json::to_vec(&rpc).unwrap(), stage, self.now)
        })
    }

    // Only deliver continuations that actually left an authority. A coordinator
    // or caller can drop, hold or duplicate these bytes without touching either DB.
    pub fn send(&self, rpc: &Response) -> Response {
        assert_eq!(rpc.status, 202, "{:?}", body(rpc));
        let locator = v2::continuation(rpc).unwrap().locator;
        let db = if let Some(name) = &locator {
            assert_eq!(name, &scalar::<String>(&self.index, "SELECT locator FROM v2_bindings"));
            &self.stage
        } else {
            &self.index
        };
        transaction(db, |db| v2::participant(db, &rpc.body, locator.is_some(), self.now))
    }

    pub fn serve(&self, req: &Request) -> Response {
        self.route(req, None)
    }

    pub(super) fn route(&self, req: &Request, offline: Option<&str>) -> Response {
        if offline == Some("registry") {
            return v2::unavailable();
        }
        let mut reply = self.begin(req);
        while reply.status == 202 {
            if offline == Some("stage") && v2::continuation(&reply).unwrap().locator.is_some() {
                return v2::unavailable();
            }
            reply = self.send(&reply);
        }
        reply
    }

    fn wire(&self, name: &str) -> Json {
        let fixture = case(&format!("wire/{name}"));
        check(&self.serve(&request(&fixture["input"]["request"])), &fixture["expect"]["ok"])
    }

    pub fn dirty(&self) -> Json {
        self.stage
            .0
            .query_row("SELECT generation,root FROM v2_dirty", [], |row| {
                let generation: i64 = row.get(0)?;
                let root: Option<String> = row.get(1)?;
                Ok(json!({"generation":generation,"root":root}))
            })
            .unwrap()
    }

    pub fn published(&self, expected: &Json) {
        assert_eq!(
            scalar::<String>(&self.stage, "SELECT head FROM v2_writer_work"),
            expected["head"]
        );
        assert_eq!(
            scalar::<i64>(&self.index, "SELECT reservations FROM v2_writer_work"),
            expected["reservations"]
        );
        assert_eq!(
            scalar::<i64>(&self.stage, "SELECT count(*) FROM v2_results"),
            expected["publications"]
        );
        assert_eq!(stored(&self.stage, "SELECT receipt FROM v2_results"), expected["receipt"]);
        assert_eq!(
            scalar::<bool>(&self.index, "SELECT closed_by IS NOT NULL FROM v2_gates"),
            expected["fenced"]
        );
        if let Some(sequence) = expected.get("gate_sequence") {
            assert_eq!(
                &json!(scalar::<i64>(&self.index, "SELECT sequence FROM v2_gates")),
                sequence
            );
            assert_eq!(
                stored(&self.index, "SELECT opened FROM v2_decisions")["gate"],
                expected["gate"]
            );
        }
        if let Some(dirty) = expected.get("dirty") {
            assert_eq!(&self.dirty(), dirty);
        }
        assert_eq!(
            scalar::<i64>(
                &self.index,
                "SELECT count(*) FROM v2_owner_changes JOIN v2_owner_heads USING(stage,generation)"
            ),
            expected["active_owners"]
        );
        let owner = stored(
            &self.index,
            "SELECT claim FROM v2_owner_changes JOIN v2_owner_heads USING(stage,generation)",
        );
        assert_eq!(owner, expected["owner"]);
        let instances: Vec<_> =
            owner["instances"].as_array().unwrap().iter().map(|i| &i["id"]).collect();
        assert_eq!(json!(instances), expected["active_instances"]);
        if let Some(bindings) = expected.get("bindings") {
            assert_eq!(
                &json!(scalar::<i64>(&self.index, "SELECT count(*) FROM v2_bindings")),
                bindings
            );
            for absent in expected["absent"].as_array().unwrap() {
                let id = absent.as_str().unwrap();
                assert!(!self.index.0.query_row("SELECT EXISTS(SELECT 1 FROM v2_bindings WHERE ?1 IN (stack,stage) UNION ALL SELECT 1 FROM v2_claims WHERE ?1 IN (resource,instance,operation))",[id],|row|row.get::<_,bool>(0)).unwrap());
            }
        }
    }
}
