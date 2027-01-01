use super::*;
use crate::server::Database;

const V9: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../../docs/superpowers/fixtures/m32-1/v9");

fn fixture(file: &str, case: &str) -> Result<Json> {
    let data = std::fs::read_to_string(format!("{V9}/{file}.jsonl"))
        .map_err(|e| SqlError(e.to_string()))?;
    let prefix = format!("{{\"case\":\"{case}\",");
    let line = data
        .lines()
        .find(|line| line.starts_with(&prefix))
        .ok_or_else(|| SqlError(format!("missing {file}/{case}")))?;
    serde_json::from_str(line).map_err(|e| SqlError(e.to_string()).into())
}

fn at<'a>(value: &'a Json, path: &str) -> Result<&'a Json> {
    value.pointer(path).ok_or_else(|| SqlError(format!("missing {path}")).into())
}

fn describe(error: Failure) -> String {
    match error {
        Failure::Sql(error) => error.0,
        Failure::Refused(reply) => {
            format!("{}: {}", reply.status, String::from_utf8_lossy(&reply.body))
        }
    }
}

fn refused(result: Result<Json>, code: &str) -> Result<()> {
    match result {
        Err(Failure::Refused(reply)) => {
            assert_eq!(reply.status, 409);
            assert_eq!(reply.body, bytes(&json!({"error":code}))?);
            Ok(())
        }
        Err(error) => Err(error),
        Ok(reply) => Err(SqlError(format!("expected {code}, got {reply}")).into()),
    }
}

fn seed(sql: &Database, mut state: Transfer) -> Result<Transfer> {
    schema(sql)?;
    let root = [pages::Page::root(&state.root)?];
    state.reserve_pages(&root)?;
    let [stage, op] = state.key();
    sql.exec(
        "INSERT INTO v2_owner_transfers(stage,operation,state,published) VALUES(?1,?2,?3,0)",
        &[stage, op, encode(&state)?],
    )?;
    state.push(sql, &root)?;
    Ok(state)
}

fn trusted_root(stage: &str, operation: &str, root: &str) -> Transfer {
    Transfer {
        stage: stage.into(),
        operation: operation.into(),
        root: root.into(),
        manifest: String::new(),
        generation: 1,
        installation: Json::Null,
        expanded_root: false,
        next_batch: 0,
        leaf_index: 0,
        offset: 0,
        pending: 0,
        budget: Budget { cache: 65_536, shadow: 65_536, frontier: 4096, receipts: 4096 },
        receipt: None,
    }
}

fn restart(sql: &Database, state: &Transfer) -> Result<Transfer> {
    load(sql, &state.stage, &state.operation)?.ok_or_else(|| corrupt().into())
}

fn split_seed(sql: &Database, initial: &Json) -> Result<Transfer> {
    let decision = at(initial, "/decision")?;
    let mut state = trusted_root(
        text(decision, "stage")?,
        text(decision, "operation")?,
        text(initial, "expected_leaf")?,
    );
    state.manifest = text(decision, "manifest")?.into();
    state.generation = number(initial, "gate_sequence")?;
    state.installation = decision.clone();
    let state = seed(sql, state)?;
    assert_eq!(&state.progress(), at(initial, "/shadow")?);

    // Only reservations cross into the registry. The first message must prove the leaf.
    sql.exec(
        "CREATE TABLE v2_claims(resource TEXT PRIMARY KEY NOT NULL, operation TEXT NOT NULL,
         instance TEXT UNIQUE NOT NULL, stage TEXT NOT NULL, status TEXT NOT NULL,
         owner_generation INTEGER NOT NULL)",
        &[],
    )?;
    for entry in at(initial, "/source_delta/entries")?.as_array().ok_or_else(bad_request)? {
        let after = at(entry, "/value/after")?;
        sql.exec(
            "INSERT INTO v2_claims VALUES(?1,?2,?3,?4,'reserved',?5)",
            &[
                Value::text(text(entry, "key")?),
                Value::text(text(after, "operation")?),
                Value::text(text(at(after, "/instances/0")?, "id")?),
                Value::text(text(after, "stage")?),
                Value::int(number(after, "owner_generation")?),
            ],
        )?;
    }
    Ok(state)
}

fn split(case: &str, suffix: &str, counts: (usize, usize)) -> Result<()> {
    let scenario = fixture("scenarios", case)?;
    let initial = at(&scenario, "/input/initial")?;
    let entries = at(initial, "/source_delta/entries")?.as_array().ok_or_else(bad_request)?;
    let participant = |name: &str| fixture("participants", &format!("wide-{name}{suffix}"));
    let first = participant("batch-0")?;
    let second = participant("batch-1")?;
    let publish = participant("owners")?;
    let resume = fixture("steps", &format!("wide-resume{suffix}"))?;
    let batch0 = at(&first, "/input/message")?;
    let batch1 = at(&second, "/input/message")?;
    let flip = at(&publish, "/input/message")?;
    assert_eq!(at(batch0, "/entries")?.as_array().map(Vec::len), Some(counts.0));
    assert_eq!(at(batch1, "/entries")?.as_array().map(Vec::len), Some(counts.1));

    let sql = Database::open();
    let mut state = split_seed(&sql, initial)?;
    state.batch(&sql, batch0)?;
    let mut state = restart(&sql, &state)?;
    assert_eq!(&state.progress(), at(&resume, "/expect/ok")?);
    assert_eq!(state.first(&sql)?.id, state.root);
    for entry in entries {
        assert_eq!(current_owner(&sql, &state.stage, text(entry, "key")?)?, None);
    }
    assert_eq!(&state.batch(&sql, batch0)?, at(&first, "/expect/ok")?);
    assert_eq!(&restart(&sql, &state)?.progress(), at(&resume, "/expect/ok")?);
    refused(state.publish(&sql, flip), "incomplete")?;
    assert_eq!(&state.batch(&sql, batch1)?, at(&second, "/expect/ok")?);
    let mut state = restart(&sql, &state)?;
    for entry in entries {
        assert_eq!(current_owner(&sql, &state.stage, text(entry, "key")?)?, None);
    }
    let ack = state.publish(&sql, flip)?;
    assert_eq!(&ack, at(&scenario, "/expect/ok/registry_ack")?);
    assert_eq!(restart(&sql, &state)?.publish(&sql, flip)?, ack);
    assert_eq!(entries.len() as u64, number(at(&scenario, "/expect/ok")?, "owner_count")?);
    for entry in entries {
        let owner = current_owner(&sql, &state.stage, text(entry, "key")?)?;
        assert_eq!(owner.as_ref(), Some(at(entry, "/value/after")?));
    }
    Ok(())
}

#[test]
fn split_one_leaf_replays_64_then_publishes_65() -> Result<(), String> {
    split("split-one-leaf", "", (64, 1)).map_err(describe)
}

#[test]
fn split_bytes_replays_27_then_publishes_40() -> Result<(), String> {
    split("split-bytes", "-bytes", (27, 13)).map_err(describe)
}

#[test]
fn forged_slice_preserves_the_cached_leaf_and_cursor() -> Result<(), String> {
    forged_slice().map_err(describe)
}

fn forged_slice() -> Result<()> {
    let scenario = fixture("scenarios", "split-bytes")?;
    let first = fixture("participants", "wide-batch-0-bytes")?;
    let second = fixture("participants", "wide-batch-1-bytes")?;
    let sql = Database::open();
    let mut state = split_seed(&sql, at(&scenario, "/input/initial")?)?;
    let progress = state.batch(&sql, at(&first, "/input/message")?)?;
    let valid = at(&second, "/input/message")?;
    let mut forged = valid.clone();
    // Keep the reserved id and generation valid, but substitute the last evidence id.
    let evidence = forged
        .pointer_mut("/entries/12/value/after/instances/0/evidence")
        .ok_or_else(bad_request)?;
    *evidence = at(valid, "/entries/0/value/after/instances/0/evidence")?.clone();
    refused(restart(&sql, &state)?.batch(&sql, &forged), "batch_conflict")?;
    let mut state = restart(&sql, &state)?;
    assert_eq!(state.progress(), progress);
    assert_eq!(&state.batch(&sql, valid)?, at(&second, "/expect/ok")?);
    Ok(())
}

#[test]
fn branch_skipped_keeps_the_expected_branch_and_its_sibling() -> Result<(), String> {
    branch().map_err(describe)
}

fn branch() -> Result<()> {
    let skipped = fixture("participants", "branch-skipped")?;
    let expected = fixture("participants", "branch-expected")?;
    let before = at(&skipped, "/input/before")?;
    assert_eq!(before, at(&expected, "/input/before")?);
    let root = text(before, "root")?;
    let data = std::fs::read(format!("{V9}/objects.json")).map_err(|e| SqlError(e.to_string()))?;
    let objects: Json = serde_json::from_slice(&data).map_err(|e| SqlError(e.to_string()))?;
    let sql = Database::open();
    let mut state = seed(
        &sql,
        trusted_root(text(at(before, "/active")?, "stage")?, text(before, "operation")?, root),
    )?;
    let pending = state.expand(&sql, objects.get(root).ok_or_else(bad_request)?)?;
    assert_eq!(pending.get("pending"), before.get("pending"));
    refused(
        state.expand(&sql, at(&skipped, "/input/message/page")?),
        text(at(&skipped, "/expect")?, "error")?,
    )?;
    let page = at(&expected, "/input/message/page")?;
    let reply = restart(&sql, &state)?.expand(&sql, page)?;
    assert_eq!(&reply, at(&expected, "/expect/ok")?);
    assert_eq!(restart(&sql, &state)?.expand(&sql, page)?, reply);
    Ok(())
}
