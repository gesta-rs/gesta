use super::*;
use gesta_state::v2::{
    objects::Objects,
    writer::reclaim::{self, ReleaseTicket},
};
use support::Db;

#[derive(Default)]
pub(super) struct Collection {
    ticket: Option<ReleaseTicket>,
    // Test observations, never supplied to the collector on recovery.
    issued: Option<ReleaseTicket>,
    before: Vec<String>,
    reclaimed: Vec<String>,
    reachable: Vec<String>,
}

impl Collection {
    pub(super) fn restart(&mut self) {
        self.ticket = None;
    }

    pub(super) fn finish(&self, expected: &Json) {
        assert!(self.ticket.is_none());
        if self.issued.is_some() || expected.get("reclaimed").is_some() {
            assert_eq!(json!(self.reclaimed), expected["reclaimed"]);
            assert_eq!(json!(self.reachable), expected["reachable"]);
        }
    }

    fn drain(&mut self, db: &Db, stage: &str) -> Json {
        let head: String = scalar(db, "SELECT head FROM v2_writer_work");
        let current = graph(db, stage, &head);
        let mut preserved = Vec::new();
        for id in self.before.drain(..) {
            let exists =
                db.0.query_row("SELECT EXISTS(SELECT 1 FROM v2_objects WHERE id=?1)", [&id], |r| {
                    r.get::<_, bool>(0)
                })
                .unwrap();
            assert_eq!(exists, current.contains(&id), "old graph object {id}");
            if exists {
                preserved.push(id);
            } else {
                self.reclaimed.push(id);
            }
        }
        // The batch reports the old branch below the already retired head.
        // The final observation also includes the replacement leaf and payload.
        let result = json!({"retired":self.reclaimed[1..],"preserved":preserved});
        self.reachable = preserved;
        for id in current.into_iter().skip(2) {
            if !self.reachable.contains(&id) {
                self.reachable.push(id);
            }
        }
        result
    }
}

// Traverse the resource and ownership graph in page order, checking the stored
// bytes as well as membership. The fixture tracks these roots, not evidence.
fn graph(db: &Db, stage: &str, head: &str) -> Vec<String> {
    let objects = Objects::open(db, stage).unwrap();
    let mut nodes =
        db.0.prepare(
            "WITH RECURSIVE tree(kind,id,path) AS (
                SELECT 'head',?1,'' UNION ALL
                SELECT e.role,e.child,path || printf('/%016x',e.seq)
                FROM tree t JOIN v2_edges e ON e.kind=t.kind AND e.parent=t.id
                WHERE e.queued=0 AND e.role IN ('resources','resource','ownership')
             ) SELECT kind,id FROM tree ORDER BY path",
        )
        .unwrap();
    nodes
        .query_map([head], |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)))
        .unwrap()
        .map(|row| {
            let (kind, id) = row.unwrap();
            objects.get(&kind, &id).unwrap();
            id
        })
        .collect()
}

// v9 names the opaque ticket in the release request. SQL allocates a local
// edge sequence instead. Compare the native ticket separately across restart.
fn ticket_message(ticket: &ReleaseTicket) -> Json {
    let mut message = serde_json::to_value(ticket).unwrap();
    message["id"] = case("steps/gc-edge")["input"]["id"].take();
    message["status"] = json!("started");
    message
}

fn reclaim_operation(db: &Db, stage: &str, now: u64, operation: &str, retained: bool) -> Json {
    let has = |query| db.0.query_row(query, [operation], |row| row.get::<_, bool>(0)).unwrap();
    assert!(has("SELECT EXISTS(SELECT 1 FROM v2_retired_work WHERE operation=?1)"));
    loop {
        let tx = db.0.unchecked_transaction().unwrap();
        let used = reclaim::maintain(db, stage, now, 64).unwrap();
        tx.commit().unwrap();
        if used < 64 {
            break;
        }
    }
    assert!(!has("SELECT EXISTS(SELECT 1 FROM v2_retired_work WHERE operation=?1)"));
    let checkpoint = has("SELECT EXISTS(SELECT 1 FROM v2_checkpoints WHERE operation=?1)");
    let staging = has("SELECT EXISTS(SELECT 1 FROM v2_uploads WHERE operation=?1
         UNION ALL SELECT 1 FROM v2_roots WHERE source='work' AND owner=?1)");
    let head: String = scalar(db, "SELECT head FROM v2_writer_work");
    let objects = Objects::open(db, stage).unwrap();
    let published: Json = serde_json::from_slice(&objects.get("head", &head).unwrap()).unwrap();
    let mut result = json!({"head":head,"checkpoint":checkpoint,"staging":staging});
    if retained {
        let mut references = json!({});
        let mut pins =
            db.0.prepare("SELECT evidence,version,length FROM v2_disposition_pins").unwrap();
        let mut rows = pins.query([]).unwrap();
        while let Some(row) = rows.next().unwrap() {
            let evidence: String = row.get(0).unwrap();
            let version: String = row.get(1).unwrap();
            let length = usize::try_from(row.get::<_, i64>(2).unwrap()).unwrap();
            assert_eq!(objects.get("evidence", &version).unwrap().len(), length);
            references[evidence] = json!({"version":version,"length":length});
        }
        result["retained"] = references;
    } else {
        let evidence: String = scalar(db, "SELECT id FROM v2_objects WHERE kind='evidence_index'");
        assert_eq!(published["roots"]["evidence"], evidence);
        objects.get("evidence_index", &evidence).unwrap();
        result["evidence"] = json!(evidence);
    }
    result
}

impl Schedule {
    pub(super) fn historical_pin(&self, name: &str, request: &Json) {
        let db = &self.store.stage;
        let (_, id) = request["path"].as_str().unwrap().split_once("?pin=").unwrap();
        let bytes: Vec<u8> =
            db.0.query_row(
                "SELECT pin FROM v2_read_pins WHERE id=?1 AND active=1 AND released=0",
                [id],
                |r| r.get(0),
            )
            .unwrap();
        let pin: Json = serde_json::from_slice(&bytes).unwrap();
        let during = name == "wire/read-during";
        let mut vector = case(if during { "wire/pin-during" } else { "wire/pin-before" });
        let expected = &mut vector["expect"]["ok"]["body"];
        expected["gate_sequence"] = self.gate_sequence.clone();
        assert_eq!(pin, *expected);
        let mark = case("wire/shared-mark");
        let resource = mark["input"]["request"]["body"]["members"][0].as_str().unwrap();
        let stage = pin["stage"].as_str().unwrap();
        assert_eq!(reclaim::dirty_member(db, stage, id, resource, self.store.now).unwrap(), during);
    }

    pub(super) fn gc(&mut self, path: &str, fixture: &Json) {
        let input = &fixture["input"];
        let db = &self.store.stage;
        let now = self.store.now;
        let stage: String = scalar(db, "SELECT stage FROM v2_writer_work");
        let gc = &mut self.collection;
        let expected = &fixture["expect"]["ok"];
        if fixture["check"] == "reclaim_operation" {
            let operation = input["operation"].as_str().unwrap();
            let result =
                reclaim_operation(db, &stage, now, operation, path == "steps/retention-gc");
            assert_eq!(&result, expected);
            return;
        }
        let tx = db.0.unchecked_transaction().unwrap();
        let actual = match path {
            "steps/gc-pinned" => {
                let head = input["head"].as_str().unwrap();
                assert!(reclaim::begin_reclamation(db, &stage, now).unwrap().is_none());
                let readers: i64 =
                    db.0.query_row(
                        "SELECT count(*) FROM v2_roots
                         WHERE source='reader' AND id=?1 AND expires>?2",
                        rusqlite::params![head, i64::try_from(now).unwrap()],
                        |row| row.get(0),
                    )
                    .unwrap();
                assert_eq!(readers, 2);
                gc.before = graph(db, &stage, head);
                json!({"reason":"pinned","reclaimed":false})
            }
            "steps/gc-begin" | "steps/recover-ticket" => {
                assert!(gc.ticket.is_none());
                let ticket = reclaim::begin_reclamation(db, &stage, now).unwrap().unwrap();
                if path == "steps/gc-begin" {
                    assert_eq!(ticket.parent, input["head"]);
                    let seq: i64 =
                        scalar(db, "SELECT seq FROM v2_edges WHERE queued=1 ORDER BY seq LIMIT 1");
                    assert_eq!(ticket.id, format!("{seq:032x}"));
                    assert!(gc.issued.replace(ticket.clone()).is_none());
                } else {
                    assert_eq!(stage, input["stage"]);
                    assert_eq!(gc.issued.as_ref(), Some(&ticket));
                }
                let message = ticket_message(&ticket);
                gc.ticket = Some(ticket);
                message
            }
            "steps/gc-edge" | "steps/gc-replay" => {
                let ticket = gc.ticket.as_ref().unwrap();
                assert_eq!(&ticket_message(ticket), input);
                let replay = path == "steps/gc-replay";
                assert_eq!(
                    scalar::<bool>(db, "SELECT remaining IS NOT NULL FROM v2_edge_ticket"),
                    replay
                );
                let result = reclaim::release_edge(db, ticket).unwrap();
                assert_eq!(
                    scalar::<i64>(db, "SELECT remaining FROM v2_edge_ticket"),
                    result.remaining as i64
                );
                if replay {
                    reclaim::acknowledge_reclamation(db, ticket).unwrap();
                    gc.ticket = None;
                }
                serde_json::to_value(result).unwrap()
            }
            "steps/gc-drain" => {
                let limit = input["limit"].as_u64().unwrap() as usize;
                reclaim::maintain(db, &stage, now, limit).unwrap();
                assert_eq!(
                    scalar::<i64>(
                        db,
                        "SELECT count(*) FROM v2_edges
                         WHERE queued=1 AND role IN ('resources','resource','ownership')"
                    ),
                    0
                );
                gc.drain(db, &stage)
            }
            _ => panic!("unexpected collector step {path}"),
        };
        tx.commit().unwrap();
        assert_eq!(&actual, expected);
    }
}
