use super::*;

pub(super) struct Plan<'a> {
    op: &'a str,
    resource: &'a str,
    dispatch: &'a str,
    pub(super) instance: String,
    pub(super) action: String,
    pub(super) intent: String,
    pub(super) reduced: bool,
    requires: Option<String>,
}

pub(super) fn plan<'a>(
    sql: &impl Sql,
    op: &'a str,
    dispatch: &'a str,
    resource: &'a str,
) -> Result<Plan<'a>> {
    let Some(row) = sql
        .query(
            "SELECT instance,action,intent,requires_id,reduced FROM v2_effective_dispatches
         WHERE operation=?1 AND dispatch=?2 AND resource=?3",
            &[Value::text(op), Value::text(dispatch), Value::text(resource)],
        )?
        .pop()
    else {
        return Err(conflict("not_admitted"));
    };
    let [Value::Text(instance), Value::Text(action), Value::Text(intent), requires, reduced] =
        <[Value; 5]>::try_from(row).map_err(|_| corrupt())?
    else {
        return Err(corrupt().into());
    };
    let requires = match requires {
        Value::Null => None,
        Value::Text(id) => Some(id),
        _ => return Err(corrupt().into()),
    };
    Ok(Plan {
        op,
        resource,
        dispatch,
        instance,
        action,
        intent,
        requires,
        reduced: reduced.as_u64() == Some(1),
    })
}

#[cfg(test)]
#[test]
fn no_call_edges_require_confirmed_release_or_complete_retention_ancestry()
-> std::result::Result<(), String> {
    let run = || -> Result<()> {
        let sql = crate::server::Database::open();
        schema(&sql)?;
        sql.exec("CREATE TABLE v2_dispatches(operation TEXT, dispatch TEXT, resource TEXT, instance TEXT, action TEXT, requires_id TEXT, intent TEXT, PRIMARY KEY(operation,dispatch))",&[])?;
        resolution::project(&sql)?;
        sql.exec("INSERT INTO v2_dispatches VALUES('op','leaf','a','x','replace_create_first',NULL,'intent'),('op','copy','b','y','retain','leaf','intent'),('op','top','c','z','delete','copy','intent')",&[])?;
        let plan = plan(&sql, "op", "top", "c")?;
        let blocked = || matches!(plan.prerequisite(&sql), Err(Failure::Refused(_)));
        assert!(blocked());
        sql.exec(
            "INSERT INTO v2_resolutions VALUES('op','copy',?1)",
            &[Value::Text(json!({"mode":"approved","action":"retain"}).to_string())],
        )?;
        assert!(blocked());
        sql.exec(
            "INSERT INTO v2_reductions VALUES('op','leaf','a',NULL,?1,?2)",
            &[
                Value::Text(json!({"mode":"satisfied","action":"noop"}).to_string()),
                storage::encode(&json!({"state":"pending"}))?,
            ],
        )?;
        assert!(blocked());
        sql.exec(
            "UPDATE v2_reductions SET receipt=?1",
            &[storage::encode(&json!({"state":"confirmed"}))?],
        )?;
        plan.prerequisite(&sql)?;
        sql.exec("DELETE FROM v2_reductions", &[])?;
        sql.exec("INSERT INTO v2_journal(operation,resource,dispatch,entry,started) VALUES('op','a','leaf',?1,1)",&[Value::Text(json!({"outcome":"failed"}).to_string())])?;
        assert!(blocked());
        sql.exec(
            "UPDATE v2_journal SET entry=?1",
            &[Value::Text(json!({"outcome":"deleted"}).to_string())],
        )?;
        plan.prerequisite(&sql)
    };
    run().map_err(|e| match e {
        Failure::Sql(e) => e.0,
        Failure::Refused(r) => String::from_utf8_lossy(&r.body).into_owned(),
    })
}

impl Plan<'_> {
    fn dirty(&self, sql: &impl Sql, grant: &Grant, header: &Json, body: &Json) -> Result<()> {
        let generation =
            body["dirty_generation"].as_u64().filter(|&n| n <= MAX).ok_or_else(bad_request)?;
        if header.pointer("/dirty/generation").and_then(Json::as_u64) != Some(generation) {
            return Err(conflict("stale_dirty"));
        }
        let Some(root) = header.pointer("/dirty/root").and_then(Json::as_str) else {
            return Err(conflict("not_dirty"));
        };
        if sql
            .query(
                "SELECT 1 FROM v2_dirty WHERE stage=?1 AND generation=?2 AND root=?3",
                &[Value::text(&grant.fence.stage), Value::int(generation), Value::text(root)],
            )?
            .is_empty()
        {
            return Err(conflict("stale_dirty"));
        }
        if sql
            .query(
                "SELECT 1 FROM v2_dirty_members WHERE operation=?1 AND resource=?2",
                &[Value::text(self.op), Value::text(self.resource)],
            )?
            .is_empty()
        {
            return Err(conflict("not_dirty"));
        }
        Ok(())
    }

    fn prerequisite(&self, sql: &impl Sql) -> Result<()> {
        let Some(required) = &self.requires else {
            return if self.action == "create_replacement" {
                Err(conflict("blocked"))
            } else {
                Ok(())
            };
        };
        let Some(entry) = slot(sql, self.op, required)? else {
            // A retention never calls a provider. Follow its own prerequisites
            // back to a completed journal or a confirmed replacement refund.
            if self.action != "create_replacement"
                && !sql
                    .query(
                        "WITH RECURSIVE chain(id) AS (
                   SELECT ?2 UNION SELECT d.requires_id FROM chain c
                   JOIN v2_dispatches d ON d.operation=?1 AND d.dispatch=c.id
                   JOIN v2_resolutions r USING(operation,dispatch)
                   WHERE d.action='retain' AND json_extract(r.entry,'$.mode')='approved'
                 ) SELECT 1 FROM chain c WHERE c.id IS NULL OR EXISTS (
                   SELECT 1 FROM v2_journal j WHERE j.operation=?1 AND j.dispatch=c.id
                   AND json_extract(j.entry,'$.outcome') IN ('observed','deleted')) OR EXISTS (
                   SELECT 1 FROM v2_reductions r WHERE r.operation=?1 AND r.dispatch=c.id
                   AND json_extract(r.entry,'$.mode')='satisfied'
                   AND json_extract(CAST(r.receipt AS TEXT),'$.state')='confirmed') LIMIT 1",
                        &[Value::text(self.op), Value::text(required)],
                    )?
                    .is_empty()
            {
                return Ok(());
            }
            return Err(conflict("blocked"));
        };
        let outcome = entry.get("outcome").and_then(Json::as_str);
        let satisfied = if self.action == "create_replacement" {
            outcome == Some("deleted_prior")
                && entry.get("resource").and_then(Json::as_str) == Some(self.resource)
        } else {
            matches!(outcome, Some("observed" | "deleted" | "deleted_prior"))
        };
        if !satisfied {
            return Err(conflict("blocked"));
        }
        Ok(())
    }

    fn claim(&self, sql: &impl Sql) -> Result<()> {
        let args = [Value::text(self.op), Value::text(self.resource), Value::text(&self.instance)];
        let valid = match self.action.as_str() {
            "create" => !sql.query("SELECT 1 FROM v2_declarations
                WHERE operation=?1 AND resource=?2 AND instance=?3 AND status='reserved' AND confirmed=1",
                &args)?.is_empty(),
            "replace_create_first" | "create_replacement" | "replace_delete_first" | "update" | "delete" | "cleanup" => {
                let rows = sql.query("SELECT instance FROM v2_declarations WHERE resource=?1 AND status='published'", &args[1..2])?;
                let Some(prior) = rows.first().and_then(|row| row.first()).and_then(Value::as_str) else {
                    return Err(conflict("not_admitted"));
                };
                match self.action.as_str() {
                    "replace_create_first" | "create_replacement" => {
                        claim::replacement(sql, self.op, self.resource, &self.instance)?;
                        self.instance != prior
                    }
                    "replace_delete_first" => {
                        // The paired creation's reservation must already exist before
                        // deleting the old copy. Freeze guarantees exactly one pair.
                        let pair = sql.query("SELECT instance FROM v2_dispatches WHERE operation=?1
                            AND resource=?2 AND requires_id=?3 AND action='create_replacement'",
                            &[Value::text(self.op),Value::text(self.resource),Value::text(self.dispatch)])?;
                        let new = pair.first().and_then(|row| row.first()).and_then(Value::as_str)
                            .ok_or_else(|| conflict("not_admitted"))?;
                        claim::replacement(sql, self.op, self.resource, new)?;
                        self.instance == prior && new != prior
                    }
                    // A cleanup targets the frozen superseded copy, not the current instance.
                    "cleanup" => self.instance != prior,
                    _ => self.instance == prior,
                }
            }
            _ => false,
        };
        if !valid {
            return Err(conflict("not_admitted"));
        }
        Ok(())
    }

    pub(super) fn check(
        &self,
        sql: &impl Sql,
        grant: &Grant,
        header: &Json,
        body: &Json,
        pending: bool,
        owners: &claim::existing::Owners,
    ) -> Result<()> {
        self.dirty(sql, grant, header, body)?;
        self.prerequisite(sql)?;
        if grant.mode == Mode::RecoveryOnly {
            // A deletion's reserved successor and a confirmed reduction already
            // have durable approvals even before their pending record exists.
            if !pending && self.action != "create_replacement" && !self.reduced {
                return Err(conflict("recovery_only"));
            }
            if !sql.query(
                "SELECT 1 FROM v2_journal WHERE operation=?1 AND dispatch<>?2
                 AND unresolved_by IS NOT NULL AND (started=1 OR json_extract(entry,'$.outcome')='unknown') LIMIT 1",
                &[Value::text(self.op), Value::text(self.dispatch)],
            )?.is_empty() {
                return Err(conflict("outcome_unknown"));
            }
        }
        let rows = sql.query(
            "SELECT entry FROM v2_resolutions WHERE operation=?1 AND dispatch=?2",
            &[Value::text(self.op), Value::text(self.dispatch)],
        )?;
        if pending || self.reduced {
            let Some([Value::Text(entry)]) = rows.first().map(Vec::as_slice) else {
                return Err(conflict("resolution_conflict"));
            };
            let resolution: Json = serde_json::from_str(entry).map_err(|_| corrupt())?;
            let mode = if self.reduced { "reduced" } else { "approved" };
            let field = |key: &str| resolution.get(key).and_then(Json::as_str);
            if field("mode") != Some(mode)
                || field("instance") != Some(&self.instance)
                || field("action") != Some(&self.action)
                || field("intent") != Some(&self.intent)
            {
                return Err(conflict("resolution_conflict"));
            }
        } else if !rows.is_empty() {
            return Err(conflict("resolution_conflict"));
        }
        self.claim(sql)?;
        if self.action != "create" {
            owners.check_copy(sql, header, self.resource, &self.instance, &self.action)?;
        }
        Ok(())
    }
}
