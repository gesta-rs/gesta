use super::*;
use crate::{server::Database, v2::objects::digest};

#[test]
fn secondary_edge_requires_the_frozen_list_and_a_definitive_failure() -> Result<(), String> {
    run().map_err(|e| match e {
        Failure::Sql(e) => e.0,
        Failure::Refused(r) => String::from_utf8_lossy(&r.body).into_owned(),
    })
}

fn run() -> Result<()> {
    let sql = Database::open();
    journal::schema(&sql)?;
    sql.exec("CREATE TABLE v2_dispatches(operation TEXT, dispatch TEXT, resource TEXT, instance TEXT, action TEXT, requires_id TEXT, intent TEXT, PRIMARY KEY(operation,dispatch))", &[])?;
    schema(&sql)?;
    resolution::project(&sql)?;
    let op = "a".repeat(32);
    let primary = "1".repeat(32);
    let secondary = "2".repeat(32);
    let unrelated = "3".repeat(32);
    let consumer = "4".repeat(32);
    let instance = "abcdefghijklmnop";
    let dependencies = [&primary, &secondary];
    let commitment =
        json!(["gesta-prerequisites-v1", op, consumer, instance, "create", dependencies]);
    let child = digest(commitment.to_string().as_bytes())[..32].to_owned();
    for (resource, id, requires) in [
        (&primary, &primary, Value::Null),
        (&secondary, &secondary, Value::Null),
        (&unrelated, &unrelated, Value::Null),
        (&consumer, &child, Value::text(&primary)),
    ] {
        sql.exec(
            "INSERT INTO v2_dispatches VALUES(?1,?2,?3,?4,'create',?5,'intent')",
            &[
                Value::text(&op),
                Value::text(id),
                Value::text(resource),
                Value::text(instance),
                requires,
            ],
        )?;
    }
    sql.exec(
        "INSERT INTO v2_resolutions VALUES(?1,?2,?3)",
        &[
            Value::text(&op),
            Value::text(&primary),
            Value::Text(json!({"mode":"satisfied","action":"noop"}).to_string()),
        ],
    )?;
    for (id, outcome) in [(&secondary, "unknown"), (&unrelated, "failed")] {
        sql.exec("INSERT INTO v2_journal(operation,dispatch,resource,entry,started) VALUES(?1,?2,?2,?3,1)", &[Value::text(&op),Value::text(id),Value::Text(json!({"outcome":outcome}).to_string())])?;
    }
    let entries = [
        json!({"key":secondary,"value":{"dispatch":secondary,"reason":"failed"}}),
        json!({"key":unrelated,"value":{"dispatch":unrelated,"reason":"failed"}}),
        json!({"key":consumer,"value":{"dispatch":null,"reason":"blocked"}}),
    ];
    let forged = json!({(child.clone()): [unrelated, [primary, unrelated]]});
    assert!(matches!(prove_edges(&sql, &op, &forged), Err(Failure::Refused(_))));
    let proof = json!({(child.clone()): [secondary, dependencies]});
    prove_edges(&sql, &op, &proof)?;
    let mut ambiguous = entries.clone();
    ambiguous[0]["value"]["reason"] = json!("unknown");
    assert!(matches!(validate(&sql, &op, &ambiguous), Err(Failure::Refused(_))));
    sql.exec(
        "UPDATE v2_journal SET entry=?3 WHERE operation=?1 AND dispatch=?2",
        &[
            Value::text(&op),
            Value::text(&secondary),
            Value::Text(json!({"outcome":"failed"}).to_string()),
        ],
    )?;
    assert_eq!(
        validate(&sql, &op, &entries)?,
        vec![(
            child,
            json!({"action":"create","mode":"blocked","instance":instance,"intent":"intent"})
                .to_string()
        )]
    );
    Ok(())
}
