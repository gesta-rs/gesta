//! The bank's accounts in Postgres ([`bank_domain::PgAccounts`]), on memory's test Postgres
//! server (Docker):
//!
//! ```text
//! cargo test -p bank-domain --features postgres,gesta-memory/postgres --test postgres
//! ```
//!
//! Postgres holds what the ledger's `accounts` holds, each event applied once, whatever fails.

use std::sync::atomic::{AtomicU64, Ordering};

use bank_domain::{Deposit, LEDGER, MIGRATIONS, Open, PG, Transfer, Withdraw};
use gesta_core::{Address, Command, DELETE_REWRITE, SendMeta};
use gesta_host::{CommandRequest, CommandResponse, RewriteRequest, RewriteResponse};
use gesta_memory::{Faults, Memory, postgres};
use serde_json::{Value, json};

fn account(id: &str) -> Address {
    Address::aggregate("Account", id)
}

fn send(memory: &Memory, id: &str, command: &str, payload: Value) {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let command_id = format!("{command}-{id}-{}", NEXT.fetch_add(1, Ordering::Relaxed));
    let meta = SendMeta { command_id, ..SendMeta::default() };
    let request = CommandRequest { command: command.into(), payload, meta };
    let response = memory.send(&account(id), &request).unwrap();
    assert!(matches!(response, CommandResponse::Accepted { .. }), "{response:?}");
}

fn bank() -> Memory {
    let memory = Memory::new(bank_domain::model());
    memory.migrate(LEDGER.name(), MIGRATIONS).unwrap();
    memory
}

/// Ann and Bob open accounts, deposit, withdraw and transfer.
fn trade(memory: &Memory) {
    for (id, owner) in [("ann.1", "ann"), ("bob.1", "bob"), ("cy.1", "cy")] {
        send(memory, id, Open::NAME, json!({ "owner": owner }));
    }
    // The welcome bonuses land first, so Bob can withdraw.
    memory.settle().unwrap();
    for amount in [40, 25] {
        send(memory, "ann.1", Deposit::NAME, json!({ "amount": amount }));
    }
    send(memory, "bob.1", Withdraw::NAME, json!({ "amount": 5 }));
    send(memory, "ann.1", Transfer::NAME, json!({ "to": "bob.1", "amount": 30 }));
}

/// The same accounts, as D1's ledger and as Postgres hold them.
fn both(memory: &Memory) -> (Vec<Value>, Vec<Value>) {
    let sql = "SELECT id, owner, balance, transactions FROM {} ORDER BY id";
    let d1 = memory.query(LEDGER.name(), &sql.replace("{}", "accounts"), []).unwrap();
    let pg = memory.query(PG.name(), &sql.replace("{}", "pg_accounts"), []).unwrap();
    (d1, pg)
}

// ANCHOR: postgres-story
#[test]
fn postgres_holds_every_account_once_under_failed_deliveries_and_lost_acknowledgements() {
    let _server = postgres::hold().unwrap_or_else(|error| panic!("{error}"));
    for seed in 0..4 {
        let memory = bank();
        memory.set_fault_targets(["pg:"]);
        memory.set_faults(Faults { fail_delivery: 0.3, lose_ack: 0.3, seed, ..Faults::default() });
        trade(&memory);
        memory.settle().unwrap();
        let (d1, pg) = both(&memory);
        assert_eq!(pg.len(), 3, "seed {seed}: {pg:?}");
        assert_eq!(pg, d1, "seed {seed}");
        for id in ["ann.1", "bob.1", "cy.1"] {
            assert_eq!(memory.dead_letters(&account(id)).unwrap(), [], "seed {seed}: {id}");
        }
    }
}
// ANCHOR_END: postgres-story

#[test]
fn a_deleted_account_leaves_postgres() {
    let _server = postgres::hold().unwrap_or_else(|error| panic!("{error}"));
    let memory = bank();
    trade(&memory);
    memory.settle().unwrap();
    let delete =
        RewriteRequest { id: "d1".into(), rewrite: DELETE_REWRITE.into(), input: json!(null) };
    let answer = memory.rewrite(&account("cy.1"), &delete).unwrap();
    assert!(matches!(answer, RewriteResponse::Done { .. }), "{answer:?}");
    memory.settle().unwrap();
    let (d1, pg) = both(&memory);
    let ids: Vec<&Value> = pg.iter().map(|row| &row["id"]).collect();
    assert_eq!(ids, [&json!("ann.1"), &json!("bob.1")]);
    assert_eq!(pg, d1);
}
