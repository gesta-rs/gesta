//! A deploy, a rollback past the view it added, and the next deploy: a rewrite never says that it is
//! done while that view may hold copies.

use gesta_core::{Aggregate, View};
use gesta_host::{DomainExt, RunState};

use super::scaling::{ended, sales, sold, takings, till};
use super::{Outcome, ensure, ids, read, read_after, read_until};
use crate::fixture::till::{Anonymize, Buyer, Takings, Till};
use crate::{Harness, failure};

/// The full build: two tills sell, and `Takings` hears of it.
pub(crate) async fn rollback_fed<H: Harness>(harness: &H) -> Outcome {
    let id = ids(harness, "rollback");
    for key in [id("t"), id("u")] {
        let last = sales(harness, &key, &[1, 2], &id("ann")).await?;
        let shown = read_after(harness, &takings(&key), &last.token).await?;
        ensure(shown.state == sold(2, 3, &[(&id("ann"), 3)]), || format!("two sales: {shown:?}"))?;
        // A sale on its way to a view when a rollback removes it is dead-lettered.
        harness.drain(&till(&key)).await?;
    }
    Ok(())
}

/// The build before `Takings`: a rewrite or a delete of a till it heard is refused with `503`,
/// naming it, and changes nothing. The till sells on. A till it never heard is deleted.
pub(crate) async fn rollback_refused<H: Harness>(harness: &H) -> Outcome {
    let id = ids(harness, "rollback");
    let key = id("t");
    let buyer = Buyer { buyer: id("ann") };
    let before = read(harness, &till(&key)).await?;
    ensure(before.version == 2, || format!("the first build's sales are there: {before:?}"))?;
    let view = format!("view:{}", <Takings as View>::NAME);
    for refused in [
        harness.rewrite::<Anonymize>(&key, &buyer, &id("r1")).await.map_err(failure),
        harness.delete::<Till>(&key, &id("d1")).await.map_err(failure),
    ] {
        match refused {
            Err(refused) if refused.status == 503 && refused.error.contains(&view) => {}
            other => return Err(format!("expected 503 naming {view}, got {other:?}")),
        }
    }
    ensure(read(harness, &till(&key)).await? == before, || "nothing changed".into())?;
    let last = sales(harness, &key, &[4], &id("ann")).await?;
    ensure(last.version == 3, || format!("the till sells on: {last:?}"))?;

    let other = id("since");
    sales(harness, &other, &[1], &id("ann")).await?;
    ended(harness, &other, None, &id("d2")).await?;

    // A run counts the tills it could not rewrite as failed, naming the view.
    let input = serde_json::to_value(&buyer).map_err(|e| e.to_string())?;
    let run = id("run").replace(|c: char| !c.is_ascii_alphanumeric(), "-");
    let name = <Anonymize as gesta_core::Rewrite>::NAME;
    harness.rewrite_run(name, &run, &input).await?;
    for _ in 0..harness.patience().max(1) {
        harness.settle().await?;
        let status = harness.rewrite_run_status(name, &run).await?;
        if status.state != RunState::Complete {
            continue;
        }
        let named =
            |key: &str| status.failures.iter().any(|f| f.id == key && f.error.contains(&view));
        return ensure(named(&key) && named(&id("u")), || {
            format!(
                "both of the {}s must be listed as failed: {status:?}",
                <Till as Aggregate>::NAME
            )
        });
    }
    Err(format!("run {run} never completed"))
}

/// The full build again: the ids refused are free, and what they do reaches `Takings`, which also
/// hears, already rewritten, of the sale made while it was away.
pub(crate) async fn rollback_erased<H: Harness>(harness: &H) -> Outcome {
    let id = ids(harness, "rollback");
    let key = id("t");
    let buyer = Buyer { buyer: id("ann") };
    ended(harness, &key, Some(&buyer), &id("r1")).await?;
    let anonymous = sold(3, 7, &[("", 7)]);
    read_until(harness, &takings(&key), |shown| shown.state == anonymous).await?;
    for (key, delete) in [(key, id("d1")), (id("u"), id("d3"))] {
        ended(harness, &key, None, &delete).await?;
        read_until(harness, &takings(&key), |shown| shown.state == sold(0, 0, &[])).await?;
    }
    Ok(())
}
