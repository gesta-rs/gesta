//! Compare the complete published claim, not just the numeric generation.
//! Only opaque resource ids and claim digests cross the private writer check.
use super::*;
use crate::v2::objects::{Objects, digest};
use std::collections::BTreeMap;

#[derive(Debug, Default, Serialize, Deserialize)]
pub(in super::super) struct Owners {
    epoch: Option<u64>,
    pub(super) claims: BTreeMap<String, String>,
}

pub(super) fn hash(owner: &Json) -> Result<String> {
    Ok(digest(&serde_json::to_vec(owner).map_err(|_| SqlError("invalid owner".into()))?))
}

pub(in super::super) fn sample(
    sql: &impl Sql,
    grant: &Grant,
    resources: &[(String, String)],
) -> Result<Owners> {
    if resources.is_empty() {
        return Ok(Owners::default());
    }
    let stage = &grant.fence.stage;
    let epoch = publication::open_epoch(sql, stage)?;
    // A resume can legitimately need the closed gate to finish a registry
    // decision. Only a stage-local swap requires an open epoch.
    if epoch.is_none() && !resources.iter().any(|(key, _)| key == "publication") {
        return Err(conflict("fenced"));
    }
    let mut claims = BTreeMap::new();
    if resources.iter().any(|(key, _)| key == "owner") {
        shadow::schema(sql)?;
    }
    for (key, id) in resources {
        if key == "owner"
            && let Some(owner) = shadow::visible_change(sql, stage, id)?.filter(|v| !v.is_null())
        {
            claims.insert(id.clone(), hash(&owner)?);
        }
    }
    Ok(Owners { epoch, claims })
}

impl Owners {
    pub(in super::super) fn check_epoch(&self, header: &Json) -> Result<()> {
        let epoch = self.epoch.ok_or_else(|| conflict("fenced"))?;
        if header["ownership_epoch"] != epoch {
            return Err(conflict("stale_owner"));
        }
        Ok(())
    }

    pub(in super::super) fn check_copy(
        &self,
        sql: &impl Sql,
        header: &Json,
        resource: &str,
        instance: &str,
        action: &str,
    ) -> Result<()> {
        let stale = || conflict("stale_owner");
        let stage = header["stage"].as_str().ok_or_else(stale)?;
        let head = header["predecessor_head"].as_str().ok_or_else(stale)?;
        let live = self.claims.get(resource).ok_or_else(stale)?;
        self.check_epoch(header)?;
        let rows = sql.query(
            "SELECT p.delta,d.token,d.instance FROM v2_declarations d JOIN v2_published_members p USING(operation,resource)
             WHERE d.resource=?1 AND d.status='published' AND d.confirmed=1",
            &[Value::text(resource)],
        )?;
        let Some([delta, Value::Text(token), Value::Text(current)]) =
            rows.first().map(Vec::as_slice)
        else {
            return Err(stale());
        };
        let delta: Json = storage::decode(delta)?;
        let owner = delta.get("after").ok_or_else(stale)?;
        let proposed = matches!(action, "replace_create_first" | "create_replacement");
        let copies = owner["instances"].as_array().ok_or_else(stale)?;
        if *live != hash(owner)?
            || owner["stage"] != stage
            || owner["resource"] != resource
            || owner["kind"] != "provider"
            || owner["type"] != *token
            || owner.pointer("/instances/0/id").and_then(Json::as_str) != Some(current)
            || (matches!(action, "update" | "delete" | "replace_delete_first")
                && current != instance)
            || (action == "delete" && copies.len() != 1)
            || (current == instance
                && (action == "cleanup" || action == "retain" && copies.len() != 1))
            || copies.iter().any(|c| c["id"] == instance) == proposed
        {
            return Err(stale());
        }
        let objects = Objects::open(sql, stage)?;
        let roots = objects.entry("head", head, "")?.ok_or_else(stale)?;
        let ownership = checkpoint::lookup(
            &objects,
            "ownership",
            roots.get("ownership").ok_or_else(stale)?,
            resource,
        )?
        .ok_or_else(stale)?;
        if ownership.get("value") != owner.get("owner_generation")
            || checkpoint::lookup(
                &objects,
                "resources",
                roots.get("resources").ok_or_else(stale)?,
                resource,
            )?
            .is_none()
        {
            return Err(stale());
        }
        for copy in copies {
            let id = copy["evidence"].as_str().ok_or_else(stale)?;
            if checkpoint::lookup(
                &objects,
                "evidence_index",
                roots.get("evidence").ok_or_else(stale)?,
                id,
            )?
            .is_none()
            {
                return Err(conflict("missing_evidence"));
            }
        }
        Ok(())
    }
}
