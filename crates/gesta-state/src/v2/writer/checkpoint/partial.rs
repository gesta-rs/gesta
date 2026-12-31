//! Check both directions of each projection. Point checks on a supplied delta
//! cannot detect a successful dispatch that was left out of the delta itself.
use super::*;

fn edge(root: &Json) -> Value {
    root.as_str().map_or(Value::Null, Value::text)
}

pub(super) fn frozen(sql: &impl Sql, ck: &Json) -> Result<()> {
    let stage = ck["stage"].as_str().ok_or_else(corrupt)?;
    let op = ck["operation"].as_str().ok_or_else(corrupt)?;
    let prior = recovery::predecessor(sql, ck)?;
    // Affected includes unstarted work. Availability covers the actual dirty
    // producers, which need not include a transitively blocked declaration.
    let rows = sql.query(
        "WITH RECURSIVE pages(kind,id) AS (
           VALUES('affected',?3),('availability',?4),('ownership',?5)
           UNION ALL SELECT p.kind,p.child FROM pages q JOIN v2_object_paths p
             ON p.stage=?1 AND p.kind=q.kind AND p.page=q.id WHERE p.child IS NOT NULL
         ), leaves AS (
           SELECT p.kind,p.minimum AS resource,json_extract(CAST(p.entry AS TEXT),'$.value') AS generation
           FROM pages q JOIN v2_object_paths p ON p.stage=?1 AND p.kind=q.kind AND p.page=q.id
           WHERE p.child IS NULL
         ), expected(kind,resource,generation) AS (
           SELECT 'affected',d.resource,coalesce(o.generation,1) FROM v2_dispatches d
           LEFT JOIN leaves o ON o.kind='ownership' AND o.resource=d.resource WHERE d.operation=?2
           UNION SELECT 'affected',a.resource,o.generation FROM leaves a
             JOIN leaves o ON o.kind='ownership' AND o.resource=a.resource
             WHERE a.kind='affected'
           UNION SELECT 'availability',resource,1 FROM v2_dirty_members WHERE operation=?2
         ), supplied AS (SELECT * FROM leaves WHERE kind!='ownership')
         SELECT * FROM (SELECT * FROM expected EXCEPT SELECT * FROM supplied)
         UNION ALL SELECT * FROM (SELECT * FROM supplied EXCEPT SELECT * FROM expected) LIMIT 1",
        &[Value::text(stage),Value::text(op),edge(&ck["affected"]),edge(&ck["availability"]),
        edge(prior.pointer("/roots/ownership").ok_or_else(corrupt)?)],
    )?;
    if !rows.is_empty() {
        return Err(conflict("incomplete"));
    }
    Ok(())
}

// Compare admitted, typed index rows, not private frames or client-provided
// counts. Unchanged copies and unrelated subtrees retain their exact slots.
pub(super) fn candidate(
    sql: &impl Sql,
    ck: &Json,
    m: &Json,
    prior: &Json,
    head: &Json,
) -> Result<()> {
    let stage = ck["stage"].as_str().ok_or_else(corrupt)?;
    let op = ck["operation"].as_str().ok_or_else(corrupt)?;
    let before = &prior["roots"];
    let after = &head["roots"];
    let rows = sql.query(
        "WITH RECURSIVE pages(side,kind,id) AS (
           SELECT 0,key,value FROM json_each(json_object('resources',?3,'ownership',?4,'evidence_index',?5))
           UNION ALL SELECT 1,key,value FROM json_each(json_object('resources',?6,'ownership',?7,'evidence_index',?8,'owner_delta',?9))
           UNION ALL SELECT 1,'affected',?10
           UNION ALL SELECT q.side,p.kind,p.child FROM pages q JOIN v2_object_paths p
             ON p.stage=?1 AND p.kind=q.kind AND p.page=q.id WHERE p.child IS NOT NULL
         ), leaves AS (
           SELECT q.side,p.kind,p.minimum AS id,CAST(p.entry AS TEXT) AS entry
           FROM pages q JOIN v2_object_paths p ON p.stage=?1 AND p.kind=q.kind AND p.page=q.id
           WHERE p.child IS NULL
         ), effects AS (
           SELECT d.resource AS id,d.action,d.instance FROM v2_effective_dispatches d JOIN v2_journal j
             USING(operation,dispatch) WHERE d.operation=?2
             AND json_extract(j.entry,'$.outcome') IN ('observed','deleted','deleted_prior')
           UNION ALL SELECT d.resource,d.action,d.instance FROM v2_dispatches d JOIN v2_resolutions r
             USING(operation,dispatch) WHERE d.operation=?2 AND d.action='retain'
             AND json_extract(r.entry,'$.mode')='approved'
         ), delta AS (
           SELECT id,json_extract(entry,'$.value.before') AS old_owner,
                     json_extract(entry,'$.value.after') AS new_owner
           FROM leaves WHERE kind='owner_delta'
         ), copies(side,id) AS (
           SELECT 0,json_extract(c.value,'$.evidence') FROM delta d,json_each(d.old_owner,'$.instances') c
           UNION ALL SELECT 1,json_extract(c.value,'$.evidence') FROM delta d,json_each(d.new_owner,'$.instances') c
         ), metadata AS (
           SELECT a.id FROM leaves a JOIN leaves o ON o.id=a.id AND o.kind='ownership' AND o.side=0
           WHERE a.kind='affected' AND json_extract(a.entry,'$.value')=json_extract(o.entry,'$.value')
             AND NOT EXISTS (SELECT 1 FROM v2_dispatches d WHERE d.operation=?2 AND d.resource=a.id)
             AND (SELECT count(*) FROM leaves r WHERE r.kind='resources' AND r.id=a.id)=2
         ), unchanged AS (
           SELECT side,kind,id,entry FROM leaves l WHERE
             (kind='resources' AND NOT EXISTS (SELECT 1 FROM effects e WHERE e.id=l.id)
               AND NOT EXISTS (SELECT 1 FROM metadata m WHERE m.id=l.id)) OR
             (kind='ownership' AND NOT EXISTS (SELECT 1 FROM delta d WHERE d.id=l.id)) OR
             (kind='evidence_index' AND NOT EXISTS (SELECT 1 FROM copies c WHERE c.side=l.side AND c.id=l.id))
         )
         SELECT id FROM unchanged GROUP BY kind,id,entry HAVING count(*)<>2
         UNION ALL SELECT id FROM copies GROUP BY side,id HAVING count(*)<>1
         UNION ALL SELECT id FROM delta d WHERE NOT EXISTS (SELECT 1 FROM effects e WHERE e.id=d.id)
         UNION ALL SELECT e.id FROM effects e LEFT JOIN delta d USING(id)
           WHERE (e.action!='update' AND d.id IS NULL)
              OR (e.action='create' AND (d.old_owner IS NOT NULL OR d.new_owner IS NULL
                  OR json_extract(d.new_owner,'$.kind')!='provider'
                  OR json_extract(d.new_owner,'$.instances[0].id') IS NOT e.instance))
              OR (e.action='delete' AND d.new_owner IS NOT NULL)
              OR (e.action IN ('cleanup','retain','delete') AND d.old_owner IS NULL)
              OR (e.action='cleanup' AND d.new_owner IS NULL)
              OR (e.action IN ('create_replacement','replace_create_first') AND
                   (d.old_owner IS NULL OR json_extract(d.new_owner,'$.instances[0].id') IS NOT e.instance))
              OR (e.action='update' AND NOT EXISTS (
                  SELECT 1 FROM leaves l WHERE l.side=1 AND l.kind='resources' AND l.id=e.id))
         LIMIT 1",
        &[Value::text(stage),Value::text(op),edge(&before["resources"]),edge(&before["ownership"]),
          edge(&before["evidence"]),edge(&after["resources"]),edge(&after["ownership"]),
          edge(&after["evidence"]),edge(&m["delta_root"]),edge(&ck["affected"])],
    )?;
    if !rows.is_empty() {
        return Err(conflict("incomplete"));
    }
    Ok(())
}
