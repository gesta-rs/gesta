use super::*;
use initial::OBJECTS;
use rusqlite::params;

#[test]
fn standalone_replacement_read_has_one_reachable_dispatch() {
    let fixture = case("wire/read-replacement");
    let before = &fixture["input"]["before"];
    let mut schedule = prefix("replacement-before-create", "steps/dispatch-replacement-create");
    let store = &mut schedule.store;
    store.now = before["now_ms"].as_u64().unwrap();
    assert_eq!(schedule.grant, before["active"]);
    // The standalone seed has one slot, unlike a full delete-first deployment.
    let root = before["journal_root"].as_str().unwrap();
    let row = &OBJECTS[root]["entries"][0];
    let resource = row["key"].as_str().unwrap();
    let slot = &OBJECTS[row["value"].as_str().unwrap()]["entries"][0];
    let db = &store.stage.0;
    assert_eq!(
        db.execute("DELETE FROM v2_journal WHERE dispatch<>?1", [slot["key"].as_str().unwrap()])
            .unwrap(),
        1
    );
    assert_eq!(
        db.execute(
            "UPDATE v2_journal_resources SET entry=?1 WHERE resource=?2",
            params![row["value"].to_string(), resource]
        )
        .unwrap(),
        1
    );
    db.execute(
        "UPDATE v2_operations SET header=CAST(json_set(header,'$.journal_root',?1) AS BLOB)",
        [root],
    )
    .unwrap();
    let response = store.serve(&request(&fixture["input"]["request"]));
    assert_eq!(check(&response, &fixture["expect"]["ok"])["entry"], slot["value"]);
}

#[test]
fn a_stale_dirty_generation_cannot_create_a_journal_slot() {
    let schedule = prefix("clean-abort", "wire/abort-unused");
    let store = &schedule.store;
    let fixture = case("wire/obsolete-dirty");
    let next = &fixture["input"]["before"]["dirty"];
    let mut mark = case("wire/first-mark")["input"]["request"].clone();
    mark["body"]["grant"] = schedule.grant.clone();
    let generation = next["generation"].as_i64().unwrap() - 1;
    store.stage.0.execute("UPDATE v2_dirty SET generation=?1", [generation]).unwrap();
    store.stage.0.execute("UPDATE v2_operations SET header=CAST(json_set(header,'$.dirty.generation',?1) AS BLOB)", [generation]).unwrap();
    mark["body"]["expected_generation"] = json!(generation);
    assert_eq!(body(&store.serve(&request(&mark))), *next);
    check(&store.serve(&request(&fixture["input"]["request"])), &fixture["expect"]["ok"]);
    assert!(stored(&store.stage, "SELECT header FROM v2_operations")["journal_root"].is_null());
}

#[test]
fn occupied_reservation_never_charges_the_second_operation() {
    let schedule = prefix("clean-abort", "wire/reserve-capacity");
    let fixture = case("wire/reservation-collision");
    let occupied = &fixture["input"]["before"]["occupied"];
    let store = &schedule.store;
    let reserve = request(&case("wire/reserve-capacity")["input"]["request"]);
    let debit = store.send(&store.begin(&reserve));
    assert_eq!(debit.status, 202);
    let db = &store.stage;
    assert_eq!(
        db.0.execute(
            "UPDATE v2_capacity SET operation=?1 WHERE reservation=?2",
            params![occupied["operation"].as_str().unwrap(), occupied["id"].as_str().unwrap()]
        )
        .unwrap(),
        1
    );
    let used = || scalar::<i64>(db, "SELECT used FROM v2_capacity_pool");
    let prior = used();
    check(&store.serve(&request(&fixture["input"]["request"])), &fixture["expect"]["ok"]);
    assert_eq!(used(), prior);
}
