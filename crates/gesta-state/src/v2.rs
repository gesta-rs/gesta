//! Protocol 2 uses an explicitly initialized registry, independent of lease discovery.

pub(crate) mod inventory;

use crate::http::{Request, Response};
use crate::sql::{Sql, SqlError};

/// Answer an authenticated protocol 2 inventory request in one index transaction.
/// The caller must roll back on `Err`, including failure to persist a receipt.
pub fn inventory(sql: &impl Sql, req: &Request) -> Result<Response, SqlError> {
    inventory::handle(sql, req).or_else(inventory::Failure::into_response)
}
