//! The bank under every schedule: the explorer runs a scenario under each order of its deliveries
//! and background steps within bounds, with delivery faults and crashes, and checks each outcome.

use bank_domain::{LEDGER, MIGRATIONS, WELCOME_BONUS, model};
use crucible_core::{Address, SendMeta};
use crucible_host::{CommandRequest, CommandResponse};
use crucible_memory::{Bounds, Explorer, Memory};
use serde_json::{Value, json};

fn account(id: &str) -> Address {
    Address::aggregate("Account", id)
}

fn request(command: &str, id: &str, payload: Value) -> CommandRequest {
    let meta = SendMeta { command_id: format!("{command}-{id}"), ..SendMeta::default() };
    CommandRequest { command: command.into(), payload, meta }
}

fn accepted(response: CommandResponse) {
    assert!(matches!(response, CommandResponse::Accepted { .. }), "{response:?}");
}

fn balance(memory: &Memory, id: &str) -> Result<u64, String> {
    let snapshot = memory.read(&account(id)).map_err(|e| e.to_string())?;
    snapshot.state["balance"].as_u64().ok_or_else(|| format!("{id}: {snapshot:?}"))
}

// ANCHOR: explore-transfer
#[test]
fn a_transfer_moves_money_once_under_every_schedule() {
    let explored = Explorer::new(model())
        .bounds(Bounds { deviations: 1, faults: 1, crashes: 0, depth: 200 })
        .check(|memory| {
            let (ann, bob) = (balance(memory, "ann.1")?, balance(memory, "bob.1")?);
            if (ann, bob) != (WELCOME_BONUS + 70, WELCOME_BONUS + 30) {
                return Err(format!("ann has {ann}, bob has {bob}"));
            }
            Ok(())
        })
        .explore(|world| {
            // Setup, settled before the schedule starts.
            let memory = world.memory();
            memory.migrate(LEDGER.name(), MIGRATIONS).unwrap();
            for (id, owner) in [("ann.1", "ann"), ("bob.1", "bob")] {
                accepted(
                    memory
                        .send(&account(id), &request("Open", id, json!({ "owner": owner })))
                        .unwrap(),
                );
            }
            accepted(
                memory
                    .send(&account("ann.1"), &request("Deposit", "ann.1", json!({ "amount": 100 })))
                    .unwrap(),
            );
            memory.settle().unwrap();
            // The schedule: the transfer and everything it causes, in every order.
            let transfer = request("Transfer", "ann.1", json!({ "to": "bob.1", "amount": 30 }));
            accepted(world.send(&account("ann.1"), &transfer).unwrap());
        })
        .unwrap();
    println!("{explored}");
    assert!(explored.schedules > 10, "{explored}");
}
// ANCHOR_END: explore-transfer
