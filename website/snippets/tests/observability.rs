use bank_domain::{Account, Deposit, LEDGER, MIGRATIONS, Open, model};
use gesta_core::Address;
use gesta_host::{DomainExt, Sent};
use gesta_memory::Memory;

// ANCHOR: command-observations
use gesta_host::observe::{Fact, Operation, Outcome};

fn check_command(bank: &Memory, expected: Outcome, appended: u64) {
    let mut commands = 0;
    let mut events = 0;
    for observation in bank.take_observations() {
        match observation.fact {
            Fact::Operation { operation: Operation::Command, outcome, .. } => {
                assert_eq!(outcome, expected);
                commands += 1;
            }
            Fact::Commit { events: count, .. } => events += count,
            _ => {}
        }
    }
    assert_eq!(commands, 1);
    assert_eq!(events, appended);
}
// ANCHOR_END: command-observations

#[tokio::test]
async fn a_second_receipt_does_not_mean_a_second_deposit() {
    let bank = Memory::new(model());
    bank.migrate(LEDGER.name(), MIGRATIONS).unwrap();
    let account = "a-1";
    let command = "deposit-1";
    let open = Open { owner: "test".into(), holder: None };
    DomainExt::send::<Account, Open>(&bank, account, &open, "open-1").await.unwrap();
    bank.settle().unwrap();
    let address = Address::aggregate("Account", account);
    let before = bank.read(&address).unwrap().state["balance"].as_u64().unwrap();

    // ANCHOR: repeated-deposit
    let bank = bank.with_observations();
    let deposit = Deposit { amount: 5, note: None };
    for (expected, appended) in [(Outcome::Accepted, 1), (Outcome::Duplicate, 0)] {
        let result =
            DomainExt::send::<Account, Deposit>(&bank, account, &deposit, command).await.unwrap();
        assert!(matches!(result, Sent::Accepted { .. }));
        check_command(&bank, expected, appended);
    }
    assert_eq!(bank.read(&address).unwrap().state["balance"], before + 5);
    // ANCHOR_END: repeated-deposit
}
