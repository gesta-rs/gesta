//! Postgres projections (the `postgres` build): each ledger event reaches Postgres once, its
//! batch fenced as on D1, however often deliveries fail or lose their answer.

use gesta_core::Projection;
use gesta_host::{DomainExt, Token};
use serde_json::json;

use super::{Outcome, accepted, credit, ensure, ids, ledger, request, send};
use crate::fixture::Balances;
use crate::{Harness, failure};

/// Credit ledger `id` with each of `amounts`, then debit it `debit` if not 0; the last token.
async fn trade<H: Harness>(
    harness: &H,
    id: &str,
    amounts: &[u64],
    debit: u64,
) -> Result<Token, String> {
    let mut token = String::new();
    for amount in amounts {
        let command_id = format!("{id}-c{amount}");
        token = accepted(send(harness, &ledger(id), &credit(&command_id, *amount)).await?)?.token;
    }
    if debit > 0 {
        let debit = request(&format!("{id}-d"), "Debit", json!({ "amount": debit }));
        token = accepted(send(harness, &ledger(id), &debit).await?)?.token;
    }
    Token::decode(&token).map_err(|e| format!("token: {e}"))
}

/// Settle and ask until Postgres holds every event `token` lists for [`Balances`].
async fn caught_up_until<H: Harness>(harness: &H, token: &Token) -> Outcome {
    for _ in 0..harness.patience().max(1) * 6 {
        harness.settle().await?;
        let read = harness.caught_up::<Balances>(token).await.map_err(failure)?;
        ensure(read.skipped.is_empty(), || format!("nothing is skipped: {read:?}"))?;
        if read.caught_up {
            return Ok(());
        }
    }
    Err(format!("{} never caught up", Balances::NAME))
}

pub(crate) async fn postgres_applies_each_event_once<H: Harness>(harness: &H) -> Outcome {
    let id = ids(harness, "postgres");
    let (a, b) = (id("a"), id("b"));
    let token_a = trade(harness, &a, &[1, 2, 3, 4, 5, 6], 5).await?;
    let token_b = trade(harness, &b, &[1, 2, 3], 0).await?;
    caught_up_until(harness, &token_a).await?;
    caught_up_until(harness, &token_b).await?;
    for (id, expected) in [
        (&a, json!({ "credited": 21, "debited": 5, "entries": 7 })),
        (&b, json!({ "credited": 6, "debited": 0, "entries": 3 })),
    ] {
        let row = harness.balances(id).await?;
        ensure(row.as_ref() == Some(&expected), || format!("{id} holds {row:?}, not {expected}"))?;
    }
    Ok(())
}
