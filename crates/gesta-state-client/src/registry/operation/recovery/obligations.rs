use super::*;
use gesta_iac::dispatch::{Obligation, ObligationEntry, ObligationReason, ObligationUpdate};
use std::collections::BTreeMap;

// A fixed-width v9 obligation always fits the 256-entry leaf limit before the
// byte limit. A complete public POST fits in 64 KiB, hence at most one branch.
fn root(entries: &[ObligationEntry]) -> Result<Option<String>, Error> {
    let leaf = |rows: &[ObligationEntry]| {
        let value = json!({"entries":rows,"kind":"leaf"});
        transport::canonical(&value).map(|bytes| digest(&bytes)).map_err(|_| Error::InvalidResponse)
    };
    if entries.is_empty() {
        return Ok(None);
    }
    if entries.len() <= 256 {
        return leaf(entries).map(Some);
    }
    let mut children = Vec::with_capacity(entries.len().div_ceil(256));
    for rows in entries.chunks(256) {
        let first = rows.first().ok_or(Error::InvalidResponse)?.key;
        children.push(json!({"first":first,"page":leaf(rows)?}));
    }
    let value = json!({"children":children,"kind":"branch"});
    let bytes = transport::canonical(&value).map_err(|_| Error::InvalidResponse)?;
    Ok(Some(digest(&bytes)))
}

// Require an explicit null dispatch for a blocked resource, not a missing field.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Entry {
    key: ResourceId,
    value: Slot,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Slot {
    #[serde(deserialize_with = "Option::deserialize")]
    dispatch: Option<DispatchId>,
    reason: ObligationReason,
}

impl Operation<'_> {
    /// Replace the complete obligation set only if phase and both roots still match.
    pub async fn record_obligations(
        &self,
        update: &ObligationUpdate,
        request: OperationId,
    ) -> Result<Option<String>, Error> {
        self.record_with_proofs(update, request, &BTreeMap::new()).await
    }

    pub(in crate::registry::operation) async fn record_with_proofs(
        &self,
        update: &ObligationUpdate,
        request: OperationId,
        proofs: &BTreeMap<DispatchId, (DispatchId, Vec<DispatchId>)>,
    ) -> Result<Option<String>, Error> {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Reply {
            #[serde(deserialize_with = "Option::deserialize")]
            root: Option<String>,
        }
        if update.operation != self.open.operation {
            return Err(Refusal::WrongOperation.into());
        }
        if !valid_roots(&[&update.expected_journal, &update.expected_root])
            || !update.entries.is_sorted_by(|a, b| a.key < b.key)
        {
            return Err(Refusal::BadRequest.into());
        }
        let mut body = json!({"phase":update.phase,"expected_journal":update.expected_journal,"expected_root":update.expected_root,"entries":update.entries});
        if !proofs.is_empty() {
            body.as_object_mut().ok_or(Refusal::BadRequest)?.insert("proofs".into(), json!(proofs));
        }
        let reply: Reply = self.post("obligations", request, body).await?;
        if root(&update.entries)? != reply.root {
            return Err(Error::InvalidResponse);
        }
        Ok(reply.root)
    }

    pub async fn recover_obligations(
        &self,
        root: &str,
        after: Option<ResourceId>,
        limit: usize,
        request: OperationId,
    ) -> Result<RecoveryPage<ObligationEntry, ResourceId>, Error> {
        if !(1..=256).contains(&limit) {
            return Err(Refusal::InvalidLimit.into());
        }
        let page: RecoveryPage<Entry, ResourceId> = self
            .send(
                self.recovery("obligations"),
                request,
                json!({"root":root,"after":after,"limit":limit}),
            )
            .await?;
        if page.entries.len() > limit
            || page.next.is_some()
                && (page.entries.len() != limit || page.next != page.entries.last().map(|e| e.key))
        {
            return Err(Error::InvalidResponse);
        }
        let mut prior = after;
        let entries = page
            .entries
            .into_iter()
            .map(|entry| {
                let Slot { dispatch, reason } = entry.value;
                if prior.is_some_and(|key| key >= entry.key)
                    || (reason == ObligationReason::Blocked) != dispatch.is_none()
                {
                    return Err(Error::InvalidResponse);
                }
                prior = Some(entry.key);
                Ok(ObligationEntry { key: entry.key, value: Obligation { dispatch, reason } })
            })
            .collect::<Result<Vec<_>, Error>>()?;
        Ok(RecoveryPage { entries, next: page.next })
    }
}
