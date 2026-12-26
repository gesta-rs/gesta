//! The bank's authenticated reads and permissions on both HTTP fronts.

use gesta_core::{Aggregate, DELETE_REWRITE, Json, Statement, StreamId, View};
use gesta_host::{Domain, DomainError, Revealed};
use serde_json::json;

use crate::{Account, Payments};

pub fn reveal_view<R>(_: &R, view: &str, _: &str) -> bool {
    view == Payments::NAME
}

pub fn watch_aggregate<R>(_: &R, aggregate: &str, _: &str) -> bool {
    aggregate == Account::NAME
}

pub fn rewrite<R>(_: &R, aggregate: &str, _: &str, rewrite: &str) -> bool {
    aggregate == Account::NAME && rewrite == DELETE_REWRITE
}

/// The access key allows projection reads for all streams in a verified token.
pub fn projection_read<R>(_: &R, _: &str, _: &[StreamId]) -> bool {
    true
}

pub enum Query {
    Ledger(Statement),
    Holder(Statement),
    Compacted(StreamId),
    Postgres(Statement),
}

/// Additional GET routes. Only a front with the Postgres binding serves `Postgres`.
pub fn query(path: &str, param: impl Fn(&str) -> Option<String>) -> Option<Query> {
    match path {
        "/accounts" => Some(Query::Ledger(match param("id") {
            Some(id) => Statement::new(
                "SELECT id, owner, balance, transactions, holder FROM accounts WHERE id = ?1",
                [id.into()],
            ),
            None => Statement::new(
                "SELECT id, owner, balance, transactions, holder FROM accounts
                 ORDER BY id DESC LIMIT 100",
                [],
            ),
        })),
        "/alerts" => Some(Query::Ledger(Statement::new(
            "SELECT id, account, amount FROM alerts ORDER BY id DESC LIMIT 100",
            [],
        ))),
        "/movements" => Some(Query::Ledger(Statement::new(
            "SELECT account, seq, kind, amount, counterparty, note FROM movements
             WHERE account = ?1 ORDER BY seq",
            [param("account").unwrap_or_default().into()],
        ))),
        "/pg/accounts" => Some(Query::Postgres(Statement::new(
            "SELECT id, owner, balance, transactions, holder FROM pg_accounts WHERE id = $1",
            [param("id").unwrap_or_default().into()],
        ))),
        _ => {
            let account = path.strip_prefix("/accounts/")?;
            if let Some(id) = account.strip_suffix("/holder") {
                return Some(Query::Holder(Statement::new(
                    "SELECT holder FROM accounts WHERE id = ?1",
                    [id.into()],
                )));
            }
            let id = account.strip_suffix("/compacted")?;
            Some(Query::Compacted(StreamId::new(Account::NAME, id)))
        }
    }
}

/// Open only the requested holder, not the other sealed columns in a listing.
pub async fn holder(client: &impl Domain, rows: &[Json]) -> Result<Json, (u16, String)> {
    let boxed = rows.first().and_then(|row| row.get("holder")).and_then(Json::as_str);
    let Some(Ok(sealed)) = boxed.map(serde_json::from_str::<Json>) else {
        return Err((404, "no such account, or it has no holder".into()));
    };
    let answers = client.reveal(&[sealed]).await.map_err(|e| (e.status(), e.to_string()))?;
    match answers.into_iter().next() {
        Some(Ok(Revealed::Value(name))) => Ok(json!({ "holder": name })),
        Some(Ok(Revealed::Forgotten)) => Ok(json!({ "forgotten": true })),
        Some(Err(error)) => Err((502, error.to_string())),
        None => Err((502, "the vault gave no answer".into())),
    }
}
