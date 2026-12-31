//! An in-place update can clear its own unavailable producers. It cannot
//! change an unrelated producer, its ownership generation, or its evidence.
use super::*;

pub(in super::super) fn only_updates(sql: &impl Sql, op: &str) -> Result<bool> {
    Ok(sql
        .query(
            "SELECT 1 FROM v2_effective_dispatches WHERE operation=?1 AND action NOT IN ('update','noop') LIMIT 1",
            &[Value::text(op)],
        )?
        .is_empty())
}

pub(super) fn frozen(sql: &impl Sql, ck: &Json) -> Result<()> {
    let stage = ck["stage"].as_str().ok_or_else(corrupt)?;
    let op = ck["operation"].as_str().ok_or_else(corrupt)?;
    let prior = recovery::predecessor(sql, ck)?;
    let roots = prior.get("roots").ok_or_else(corrupt)?;
    if ck.get("evidence_root") != roots.get("evidence") {
        return Err(conflict("missing_evidence"));
    }
    let edge = |value: &Json| value.as_str().map_or(Value::Null, Value::text);
    // No-op plans can still name existing dependencies in affected. All
    // other plans must cover exactly the producers whose calls succeeded.
    let mismatch=sql.query(
        "WITH RECURSIVE pages(role,kind,id) AS (
           VALUES('affected','affected',?3),('owner','ownership',?4),
                 ('old','availability',?5),('new','availability',?6)
           UNION ALL SELECT q.role,p.kind,p.child FROM pages q JOIN v2_object_paths p
             ON p.stage=?1 AND p.kind=q.kind AND p.page=q.id WHERE p.child IS NOT NULL
         ), leaves AS (
           SELECT q.role,p.minimum AS resource,json_extract(CAST(p.entry AS TEXT),'$.value') AS generation
           FROM pages q JOIN v2_object_paths p ON p.stage=?1 AND p.kind=q.kind AND p.page=q.id
           WHERE p.child IS NULL
         ), updates AS (
           SELECT d.resource,d.action,json_extract(j.entry,'$.outcome') AS outcome FROM v2_effective_dispatches d
           LEFT JOIN v2_journal j USING(operation,dispatch) WHERE d.operation=?2
         ), expected AS (
           SELECT resource FROM leaves WHERE role='old' EXCEPT SELECT resource FROM updates WHERE action='update'
         ), candidate AS (SELECT resource FROM leaves WHERE role='new')
         SELECT resource FROM updates WHERE action='update' AND outcome IS NOT 'observed'
         UNION ALL SELECT resource FROM updates WHERE resource NOT IN (SELECT resource FROM leaves WHERE role='affected')
         UNION ALL SELECT a.resource FROM leaves a LEFT JOIN leaves o ON o.role='owner' AND o.resource=a.resource
           WHERE a.role='affected' AND (a.generation IS NOT o.generation OR
             (?7 AND a.resource NOT IN (SELECT resource FROM updates)))
         UNION ALL SELECT * FROM (SELECT * FROM expected EXCEPT SELECT * FROM candidate)
         UNION ALL SELECT * FROM (SELECT * FROM candidate EXCEPT SELECT * FROM expected) LIMIT 1",
        &[Value::text(stage),Value::text(op),edge(&ck["affected"]),edge(&roots["ownership"]),edge(&roots["availability"]),edge(&ck["availability"]),Value::int(u64::from(!ck["plan_root"].is_null()))])?;
    if !mismatch.is_empty() {
        return Err(conflict("incomplete"));
    }
    Ok(())
}
