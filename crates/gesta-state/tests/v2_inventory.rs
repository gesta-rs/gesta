use gesta_state::http::{Method, REQUEST_HEADER, Request, Response};
use gesta_state::sql::{Row, Sql, SqlError, Value};
use gesta_state::v2::inventory;
use rusqlite::{Connection, params_from_iter, types::ValueRef};
use serde_json::{Value as Json, json};

struct Db(Connection);

fn sql_error(error: rusqlite::Error) -> SqlError {
    SqlError(error.to_string())
}

impl Sql for Db {
    fn query(&self, sql: &str, params: &[Value]) -> Result<Vec<Row>, SqlError> {
        let params = params_from_iter(params.iter().map(|value| -> &dyn rusqlite::ToSql {
            match value {
                Value::Null => &rusqlite::types::Null,
                Value::Integer(i) => i,
                Value::Real(f) => f,
                Value::Text(s) => s,
                Value::Blob(b) => b,
            }
        }));
        let mut stmt = self.0.prepare(sql).map_err(sql_error)?;
        let count = stmt.column_count();
        stmt.query_map(params, |row| {
            (0..count)
                .map(|index| {
                    Ok(match row.get_ref(index)? {
                        ValueRef::Null => Value::Null,
                        // Exercise the Durable Object numeric representation too.
                        ValueRef::Integer(i) => Value::Real(i as f64),
                        ValueRef::Real(f) => Value::Real(f),
                        ValueRef::Text(s) => Value::text(std::str::from_utf8(s).unwrap()),
                        ValueRef::Blob(b) => Value::Blob(b.to_vec()),
                    })
                })
                .collect()
        })
        .map_err(sql_error)?
        .collect::<Result<_, _>>()
        .map_err(sql_error)
    }
}

impl Db {
    fn new() -> Self {
        Self(Connection::open_in_memory().unwrap())
    }

    fn run(&self, req: &Request) -> Result<Response, SqlError> {
        let tx = self.0.unchecked_transaction().unwrap();
        let response = inventory(self, req)?;
        tx.commit().unwrap();
        Ok(response)
    }

    fn exchange(&self, name: &str) {
        let case = wire(name);
        let response = self.run(&request(&case)).unwrap();
        let expected = &case["expect"]["ok"];
        assert_eq!(response.status, expected["status"].as_u64().unwrap() as u16, "{name}");
        assert_eq!(response.body, serde_json::to_vec(&expected["body"]).unwrap(), "{name}");
    }

    fn get(&self, target: &str) -> Json {
        let response = self.run(&Request::from_target(Method::Get, target)).unwrap();
        serde_json::from_slice(&response.body).unwrap()
    }

    fn initialized() -> Self {
        let db = Self::new();
        db.exchange("bootstrap");
        db.exchange("create-project");
        db
    }
}

fn wire(name: &str) -> Json {
    static CASES: std::sync::LazyLock<String> = std::sync::LazyLock::new(|| {
        std::fs::read_to_string(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../docs/superpowers/fixtures/m32-1/v9/wire.jsonl"
        ))
        .unwrap()
    });
    let prefix = format!("{{\"case\":\"{name}\",");
    serde_json::from_str(CASES.lines().find(|line| line.starts_with(&prefix)).unwrap()).unwrap()
}

fn request(case: &Json) -> Request {
    let input = &case["input"]["request"];
    let mut req = Request::from_target(
        Method::parse(input["method"].as_str().unwrap()),
        input["path"].as_str().unwrap(),
    );
    for (key, value) in input["headers"].as_object().unwrap() {
        req = req.header(key, value.as_str().unwrap());
    }
    if !input["body"].is_null() {
        req = req.json(&input["body"]);
    }
    req
}

fn registration(id: u64, generation: u64, stack: u64, stage: u64, name: &str) -> Request {
    let mut case = wire("binding-new");
    let req = &mut case["input"]["request"];
    req["headers"][REQUEST_HEADER] = json!(format!("{id:032x}"));
    req["body"]["expected_membership_generation"] = json!(generation);
    req["body"]["stack"] = json!(format!("{stack:032x}"));
    req["body"]["stage"] = json!(format!("{stage:032x}"));
    req["body"]["stage_name"] = json!(name);
    request(&case)
}

fn refused(db: &Db, req: &Request, code: &str) {
    let response = db.run(req).unwrap();
    assert_eq!(response.status, 409);
    assert_eq!(response.body, json!({"error": code}).to_string().as_bytes());
}

#[cfg(feature = "rusqlite")]
#[test]
fn the_front_checks_version_and_authentication_before_storage() {
    use gesta_state::server::Server;
    let server = Server::new_v2("test");
    let send = |name: &str| {
        let case = wire(name);
        let mut req = request(&case);
        if case["input"]["authenticated"] == true {
            req = req.header("authorization", "Bearer test");
        }
        let response = server.serve(&req);
        let expected = &case["expect"]["ok"];
        assert_eq!(response.status, expected["status"].as_u64().unwrap() as u16, "{name}");
        assert_eq!(response.body, serde_json::to_vec(&expected["body"]).unwrap(), "{name}");
    };
    for name in ["probe", "wrong-version", "anonymous", "empty"] {
        send(name);
    }
    let init = request(&wire("bootstrap"));
    assert_eq!(server.serve(&init).status, 401);
    let auth = init.header("authorization", "Bearer test");
    assert_eq!(server.serve(&auth.clone().header("Authorization", "Bearer test")).status, 401);
    assert_eq!(server.serve(&auth.clone().header("gesta-state-protocol", "2")).status, 426);
    for path in ["/v1/s/a/b/lease", "/v2/participants/bind", "/v2/stages/a/activate"] {
        let mut forged = auth.clone();
        forged.path = path.into();
        assert_eq!(server.serve(&forged).status, 404);
    }
    send("empty");
    for name in
        ["bootstrap", "identity", "create-project", "binding-new", "binding-replay", "probe"]
    {
        send(name);
    }
    assert!(!server.has_storage("stage:00000000000000000000000000000005"));
    assert_eq!(Server::new("test").serve(&auth).status, 426);
}

#[test]
fn pristine_discovery_and_legacy_refusal_do_not_write() {
    let db = Db::new();
    db.exchange("empty");
    assert!(db.query("SELECT name FROM sqlite_master", &[]).unwrap().is_empty());
    db.0.execute_batch("CREATE TABLE state_index(stack TEXT, stage TEXT)").unwrap();
    refused(&db, &request(&wire("bootstrap")), "upgrade_required");
    assert!(
        db.query("SELECT name FROM sqlite_master WHERE name LIKE 'v2_%'", &[]).unwrap().is_empty()
    );
}

#[test]
fn frozen_inventory_and_cursor_exchanges() {
    let db = Db::new();
    for case in [
        "bootstrap",
        "identity",
        "create-project",
        "binding-new",
        "binding-replay",
        "binding-stale",
        "bootstrap",
        "create-project",
    ] {
        db.exchange(case);
    }
    // The list fixture starts with both projects already present at generation four.
    let before = wire("list-first");
    let shop = &before["input"]["before"]["bindings"][1];
    db.0.execute(
        "INSERT INTO v2_projects(project, name, membership_generation) VALUES (?1, 'shop', 2)",
        [shop["project"].as_str().unwrap()],
    )
    .unwrap();
    db.0.execute("INSERT INTO v2_ids(id) VALUES (?1)", [shop["project"].as_str().unwrap()])
        .unwrap();
    let mut case = wire("binding-new");
    let req = &mut case["input"]["request"];
    req["headers"][REQUEST_HEADER] = json!(format!("{:032x}", 51));
    req["body"]["expected_membership_generation"] = json!(3);
    for key in ["project", "stack", "stage"] {
        req["body"][key] = shop[key].clone();
    }
    assert_eq!(db.run(&request(&case)).unwrap().status, 200);
    for case in ["list-first", "list-last", "resolve", "wrong-filter"] {
        db.exchange(case);
    }
    assert_eq!(db.run(&registration(52, 4, 4, 71, "test")).unwrap().status, 200);
    db.exchange("list-stale");
    let filtered = db.get("/v2/stages?filter=project:bank&limit=1");
    let token = filtered["next"].as_str().unwrap();
    let last = db.get(&format!("/v2/stages?filter=project:bank&limit=1&cursor={token}"));
    assert_eq!(last["items"][0]["address"], "bank/backend/test");
    assert_eq!(last["next"], Json::Null);
    assert_eq!(db.get("/v2/stages?cursor=bad=")["error"], "restart");
}

#[test]
fn collisions_do_not_claim_ids_and_receipts_do_not_follow_renames() {
    let db = Db::initialized();
    refused(&db, &registration(70, 2, 4, 4, "prod"), "id_collision");
    refused(&db, &registration(70, 2, 1, 5, "prod"), "id_collision");
    db.exchange("binding-new");
    refused(&db, &registration(21, 2, 4, 30, "prod"), "request_conflict");
    refused(&db, &registration(70, 3, 9, 71, "test"), "stale_parent");
    refused(&db, &registration(70, 3, 4, 71, "prod"), "already_registered");
    let missing = db.get("/v2/lookup?address=bank%2Fbackend%2Ftest");
    assert_eq!(missing["stack"], format!("{:032x}", 4));
    assert_eq!(missing["binding"], Json::Null);
    db.0.execute_batch(
        "UPDATE v2_stacks SET name='api';
         UPDATE v2_bindings SET stack_name='api', binding_generation=2;
         UPDATE v2_registry SET membership_generation=4;",
    )
    .unwrap();
    db.exchange("binding-replay");
    let live = db.get("/v2/lookup?address=bank/api/prod");
    assert_eq!(live["binding"]["binding_generation"], 2);
    assert_eq!(live["metadata"]["membership_generation"], 4);
    db.0.execute_batch(
        "UPDATE v2_bindings SET retired=1; UPDATE v2_registry SET membership_generation=5;",
    )
    .unwrap();
    db.exchange("binding-replay");
    assert_eq!(db.get("/v2/stages")["items"], json!([]));
    refused(&db, &request(&wire("resolve")), "stale_binding");
}

#[test]
fn failed_receipt_rolls_back_ids_and_generation() {
    let db = Db::initialized();
    db.0.execute_batch(
        "CREATE TRIGGER fail_receipt BEFORE INSERT ON v2_receipts
         BEGIN SELECT RAISE(ABORT, 'lost receipt'); END;",
    )
    .unwrap();
    assert!(db.run(&request(&wire("binding-new"))).unwrap_err().0.contains("lost receipt"));
    assert_eq!(db.get("/v2/identity")["membership_generation"], 2);
    assert_eq!(db.get("/v2/lookup?address=bank/backend/prod")["stack"], Json::Null);
    db.0.execute_batch("DROP TRIGGER fail_receipt").unwrap();
    db.exchange("binding-new");
}
