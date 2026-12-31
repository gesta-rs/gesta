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
        let entry = slot(sql, self.op, required)?.ok_or_else(|| conflict("blocked"))?;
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
        if grant.mode == Mode::RecoveryOnly
            && !sql
                .query(
                    "SELECT 1 FROM v2_journal WHERE operation=?1 AND unresolved_by<>?2 AND dispatch<>?3 LIMIT 1",
                    &[Value::text(self.op), Value::int(grant.fence.writer_generation),Value::text(self.dispatch)],
                )?
                .is_empty()
        {
            return Err(conflict("outcome_unknown"));
        }
        if !self.reduced {
            let resolved = !sql
                .query(
                    "SELECT 1 FROM v2_resolutions WHERE operation=?1 AND dispatch=?2",
                    &[Value::text(self.op), Value::text(self.dispatch)],
                )?
                .is_empty();
            if resolved != pending {
                return Err(conflict("resolution_conflict"));
            }
        }
        self.claim(sql)?;
        if self.action != "create" {
            owners.check_copy(sql, header, self.resource, &self.instance, &self.action)?;
        }
        Ok(())
    }
}
