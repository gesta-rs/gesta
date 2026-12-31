use super::*;
use crate::sql::Value;
use storage::{decode, encode};

pub(super) fn corrupt() -> SqlError {
    SqlError("invalid capacity record".into())
}

pub(super) fn schema(sql: &impl Sql) -> Result<()> {
    // Each authority has its own database: the stage's pool is local, the
    // registry's pool covers all stages. A reservation id cannot be recycled.
    sql.exec(
        "CREATE TABLE IF NOT EXISTS v2_capacity_pool (
        singleton INTEGER PRIMARY KEY CHECK(singleton=1), used INTEGER NOT NULL
    )",
        &[],
    )?;
    sql.exec("INSERT OR IGNORE INTO v2_capacity_pool VALUES (1, 0)", &[])?;
    sql.exec(
        "CREATE TABLE IF NOT EXISTS v2_capacity_void(stage TEXT NOT NULL,operation TEXT NOT NULL,
        reservation TEXT NOT NULL,PRIMARY KEY(stage,operation))",
        &[],
    )?;
    sql.exec(
        "CREATE TABLE IF NOT EXISTS v2_capacity (
        store TEXT NOT NULL, stage TEXT NOT NULL, operation TEXT NOT NULL,
        reservation TEXT NOT NULL, quote BLOB NOT NULL, summary BLOB, membership_generation INTEGER NOT NULL,
        remaining INTEGER NOT NULL, released INTEGER NOT NULL DEFAULT 0, PRIMARY KEY(store, stage, operation),
        UNIQUE(store, reservation)
    )",
        &[],
    )?;
    Ok(())
}

pub(super) struct Debit {
    pub quote: Quote,
    pub summary: Option<Summary>,
    pub membership_generation: u64,
}

impl Debit {
    pub(super) fn matches(&self, quote: &Quote) -> Result<()> {
        check_id(&self.quote.reservation.id, &quote.reservation.id)?;
        if &self.quote != quote {
            return Err(conflict("reservation_conflict"));
        }
        Ok(())
    }

    pub(super) fn check_summary(&self, grant: &Grant, summary: &Summary) -> Result<()> {
        if grant.fence.stage != summary.stage
            || self.quote.reservation.id != summary.capacity
            || self.summary.as_ref().is_some_and(|old| old != summary)
        {
            return Err(conflict("ack_mismatch"));
        }
        Ok(())
    }
}

pub(super) fn load(sql: &impl Sql, grant: &Grant, operation: &str) -> Result<Option<Debit>> {
    let rows = sql.query(
        "SELECT quote, summary, membership_generation FROM v2_capacity
        WHERE store=?1 AND stage=?2 AND operation=?3",
        &[Value::text(&grant.fence.store), Value::text(&grant.fence.stage), Value::text(operation)],
    )?;
    let Some(row) = rows.first() else { return Ok(None) };
    let [quote, summary, generation] = row.as_slice() else { return Err(corrupt().into()) };
    Ok(Some(Debit {
        quote: decode(quote)?,
        membership_generation: generation.as_u64().ok_or_else(corrupt)?,
        summary: if *summary == Value::Null { None } else { Some(decode(summary)?) },
    }))
}

pub(super) fn debit(
    sql: &impl Sql,
    grant: &Grant,
    operation: &str,
    quote: &Quote,
    authority: Authority,
) -> Result<()> {
    quote.validate()?;
    let r = &quote.reservation;
    let (bytes, limit, remaining) = match authority {
        Authority::Stage => (r.stage_bytes, STAGE_LIMIT, quote.bounds.engine_bytes),
        Authority::Registry => (r.index_bytes, INDEX_LIMIT, 0),
    };
    let key = [Value::text(&grant.fence.store), Value::text(&r.id)];
    if !sql.query("SELECT 1 FROM v2_capacity WHERE store=?1 AND reservation=?2", &key)?.is_empty() {
        return Err(conflict("id_collision"));
    }
    // A stage has one opening slot. The next quote must fit alongside all
    // previously retained data, even after the work pool was refunded.
    if authority == Authority::Stage {
        crate::v2::objects::retention::schema(sql)?;
        if sql
            .query(
                "SELECT 1 FROM v2_retained_usage WHERE singleton=1 AND used<=?1-?2",
                &[Value::int(4 * STAGE_LIMIT), Value::int(bytes)],
            )?
            .is_empty()
        {
            return Err(refuse(507, "capacity"));
        }
    }
    if sql
        .query(
            "UPDATE v2_capacity_pool SET used=used+?1
        WHERE singleton=1 AND used<=?2-?1 RETURNING used",
            &[Value::int(bytes), Value::int(limit)],
        )?
        .is_empty()
    {
        return Err(refuse(507, "capacity"));
    }
    // Only SQL failures may follow the successful debit, so the transaction
    // can never commit a pool change without its receipt and promotion fence.
    let [store, id] = key;
    let args = [
        store,
        Value::text(&grant.fence.stage),
        Value::text(operation),
        id,
        encode(quote)?,
        Value::int(remaining),
        Value::int(grant.fence.membership_generation),
    ];
    sql.exec(
        "INSERT INTO v2_capacity(store, stage, operation, reservation, quote, remaining, membership_generation)
        VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
        &args,
    )?;
    if sql
        .query(
            "UPDATE v2_writer_work SET reservations=reservations+1
        WHERE stage=?1 RETURNING reservations",
            &args[1..2],
        )?
        .is_empty()
    {
        return Err(corrupt().into());
    }
    Ok(())
}

pub(super) fn pin(sql: &impl Sql, grant: &Grant, summary: &Summary) -> Result<()> {
    sql.exec(
        "UPDATE v2_capacity SET summary=?4 WHERE store=?1 AND stage=?2 AND operation=?3",
        &[
            Value::text(&grant.fence.store),
            Value::text(&summary.stage),
            Value::text(&summary.operation),
            encode(summary)?,
        ],
    )?;
    Ok(())
}

/// Called after staging validation and deduplication, in the insert transaction.
pub(in super::super) fn charge_upload(
    sql: &impl Sql,
    grant: &Grant,
    operation: &str,
    bytes: u64,
) -> Result<()> {
    // One digest's framing per immutable admission, in addition to exact payload bytes.
    let cost = bytes.checked_add(64).ok_or_else(|| conflict("overflow"))?;
    if sql
        .query(
            "UPDATE v2_capacity SET remaining=remaining-?4
        WHERE store=?1 AND stage=?2 AND operation=?3 AND remaining>=?4 RETURNING remaining",
            &[
                Value::text(&grant.fence.store),
                Value::text(&grant.fence.stage),
                Value::text(operation),
                Value::int(cost),
            ],
        )?
        .is_empty()
    {
        return Err(refuse(507, "capacity"));
    }
    Ok(())
}
