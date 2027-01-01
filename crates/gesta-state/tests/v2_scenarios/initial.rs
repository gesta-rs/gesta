//! The scenario's initial state is the only seed. Load its reachable pages and
//! records bottom up via Objects, never the candidate or a later reply.
use super::*;
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use gesta_state::v2::objects::Objects;
use rusqlite::params;
use support::Db;

const STAGE: i64 = 16 * 1024 * 1024;
const INDEX: i64 = 64 * 1024 * 1024;
fn data(name: &str) -> Json {
    let path = format!(
        "{}/../../docs/superpowers/fixtures/m32-1/v9/{name}.json",
        env!("CARGO_MANIFEST_DIR")
    );
    serde_json::from_reader(std::io::BufReader::new(std::fs::File::open(path).unwrap())).unwrap()
}
pub(super) static OBJECTS: LazyLock<Json> = LazyLock::new(|| data("objects"));
static VERSIONS: LazyLock<Json> = LazyLock::new(|| data("versions"));

fn page(objects: &Objects<'_, Db>, kind: &str, id: &str) {
    let node = &OBJECTS[id];
    if let Some(children) = node["children"].as_array() {
        for edge in children {
            page(objects, kind, edge["page"].as_str().unwrap());
        }
    } else if matches!(kind, "resources" | "evidence_index") {
        let role = if kind == "resources" { "resource" } else { "evidence" };
        for entry in node["entries"].as_array().unwrap() {
            let version = entry["value"]["version"].as_str().unwrap();
            objects
                .put(
                    role,
                    version,
                    URL_SAFE_NO_PAD.decode(VERSIONS[version].as_str().unwrap()).unwrap(),
                )
                .unwrap();
        }
    }
    objects.put(kind, id, serde_json::to_vec(node).unwrap()).unwrap();
}

impl Store {
    pub fn seed(&self, initial: &Json) {
        let stage = initial["binding"]["stage"].as_str().unwrap();
        for (db, limit, key) in
            [(&self.index, INDEX, "index_free"), (&self.stage, STAGE, "stage_free")]
        {
            db.0.execute_batch("CREATE TABLE v2_capacity_pool(singleton INTEGER PRIMARY KEY CHECK(singleton=1),used INTEGER NOT NULL)").unwrap();
            db.0.execute(
                "INSERT INTO v2_capacity_pool VALUES(1,?1)",
                [limit - initial[key].as_i64().unwrap()],
            )
            .unwrap();
        }
        self.stage.0.execute_batch("CREATE TABLE v2_operations(stage TEXT PRIMARY KEY NOT NULL,free INTEGER NOT NULL,operation TEXT,opening BLOB,header BLOB)").unwrap();
        self.stage
            .0
            .execute(
                "INSERT INTO v2_operations(stage,free) VALUES(?1,?2)",
                params![stage, initial["free"].as_i64().unwrap()],
            )
            .unwrap();
        let head = initial["head"].as_str().unwrap();
        if scalar::<String>(&self.stage, "SELECT head FROM v2_writer_work") == head {
            assert!(initial["owner"].is_null());
            assert_eq!(scalar::<String>(&self.index, "SELECT head FROM v2_writer_work"), head);
            return;
        }
        self.stage.0.execute_batch("CREATE TABLE v2_dirty(stage TEXT PRIMARY KEY,generation INTEGER NOT NULL,root TEXT)").unwrap();
        self.stage
            .0
            .execute(
                "INSERT INTO v2_dirty VALUES(?1,?2,?3)",
                params![
                    stage,
                    initial["dirty"]["generation"].as_i64().unwrap(),
                    initial["dirty"]["root"].as_str()
                ],
            )
            .unwrap();
        let objects = Objects::open(&self.stage, stage).unwrap();
        let prior = &OBJECTS[head];
        for (key, kind) in [
            ("resources", "resources"),
            ("ownership", "ownership"),
            ("evidence", "evidence_index"),
            ("availability", "availability"),
        ] {
            if let Some(root) = prior["roots"][key].as_str() {
                page(&objects, kind, root);
            }
        }
        objects.put("head", head, serde_json::to_vec(prior).unwrap()).unwrap();
        let epoch = prior["ownership_epoch"].as_i64().unwrap();
        for db in [&self.index, &self.stage] {
            db.0.execute(
                "UPDATE v2_writer_work SET head=?1,ownership_epoch=?2",
                params![head, epoch],
            )
            .unwrap();
        }
        let index = &self.index.0;
        index.execute_batch("CREATE TABLE v2_gates(stage TEXT PRIMARY KEY,sequence INTEGER NOT NULL,closed_by TEXT);
            CREATE TABLE v2_owner_heads(stage TEXT PRIMARY KEY,generation INTEGER NOT NULL);
            CREATE TABLE v2_owner_changes(stage TEXT,resource TEXT,generation INTEGER,claim BLOB,disposition BLOB,PRIMARY KEY(stage,resource,generation));
            CREATE TABLE v2_claims(resource TEXT PRIMARY KEY,operation TEXT,instance TEXT UNIQUE,stage TEXT,status TEXT,owner_generation INTEGER)").unwrap();
        index
            .execute(
                "INSERT INTO v2_gates VALUES(?1,?2,NULL)",
                params![stage, initial["gate_sequence"].as_i64().unwrap()],
            )
            .unwrap();
        if initial["owner"].is_null() {
            assert_eq!(epoch, 0);
            return;
        }
        index.execute("INSERT INTO v2_owner_heads VALUES(?1,?2)", params![stage, epoch]).unwrap();
        self.stage.0.execute_batch("CREATE TABLE v2_declarations(resource TEXT PRIMARY KEY,operation TEXT,instance TEXT UNIQUE,parent TEXT,token TEXT,name TEXT,status TEXT,confirmed INTEGER,depth INTEGER,UNIQUE(parent,token,name));
            CREATE TABLE v2_published_members(operation TEXT,resource TEXT,delta BLOB,PRIMARY KEY(operation,resource))").unwrap();
        let others = initial["other_owners"].as_object().into_iter().flat_map(|m| m.values());
        for owner in std::iter::once(&initial["owner"]).chain(others) {
            let resource = owner["resource"].as_str().unwrap();
            let op = owner["operation"].as_str().unwrap();
            let instance = owner["instances"][0]["id"].as_str().unwrap();
            index
                .execute(
                    "INSERT INTO v2_claims VALUES(?1,?2,?3,?4,'installed',?5)",
                    params![
                        resource,
                        op,
                        instance,
                        stage,
                        owner["owner_generation"].as_i64().unwrap()
                    ],
                )
                .unwrap();
            index
                .execute(
                    "INSERT INTO v2_owner_changes VALUES(?1,?2,?3,?4,?5)",
                    params![stage, resource, epoch, serde_json::to_vec(owner).unwrap(), b"null"],
                )
                .unwrap();
            self.stage
                .0
                .execute(
                    "INSERT INTO v2_published_members VALUES(?1,?2,?3)",
                    params![
                        op,
                        resource,
                        serde_json::to_vec(&json!({"before":null,"after":owner})).unwrap()
                    ],
                )
                .unwrap();
            if owner == &initial["owner"] {
                self.stage.0.execute("INSERT INTO v2_declarations VALUES(?1,?2,?3,'',?4,'archive','published',1,1)",params![resource,op,instance,owner["type"].as_str().unwrap()]).unwrap();
            }
        }
    }

    pub fn balances(&self) -> Json {
        json!({"free":scalar::<i64>(&self.stage,"SELECT free FROM v2_operations"),
            "stage_free":STAGE-scalar::<i64>(&self.stage,"SELECT used FROM v2_capacity_pool"),
            "index_free":INDEX-scalar::<i64>(&self.index,"SELECT used FROM v2_capacity_pool")})
    }
}
