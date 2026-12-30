use std::{fs, path::Path, sync::Arc, time::Duration};

use gesta_conformance::fixture::{
    Credit, Later, Ledger,
    settle::{Settle, SettleUp},
};
use gesta_core::{Address, Model};
use gesta_host::{
    CommandRequest, CommandResponse, Domain, DomainExt, Sent, TokenKeys,
    observe::{AlarmPhase, Fact, Operation, Outcome},
};
use tokio::{task::LocalSet, time::timeout};

use crate::{Config, HostError, Native, Stage, storage::registration};

fn open(path: &Path) -> Result<Native, HostError> {
    let model = Arc::new(
        Model::builder("Disk")
            .aggregate::<Ledger>(|a| a.handles::<Credit>().handles::<Later>())
            .decision::<Settle>(|d| d.reads::<Ledger>())
            .build()
            .unwrap(),
    );
    let host = Stage::lock(path, &model)?.open(Config {
        model,
        tokens: TokenKeys::for_tests(),
        vault: None,
        limits: Default::default(),
        read_wait: 100,
        watch_age: 5_000,
        handlers: Default::default(),
        resources: Default::default(),
    })?;
    host.activate()?;
    Ok(host)
}

#[tokio::test]
async fn resends_and_rejections_count_calls_not_events() {
    let temp = tempfile::tempdir().unwrap();
    let host = open(&temp.path().join("data")).unwrap();
    let target = Address::aggregate("Ledger", "a");
    let credit = |amount, id: &str| CommandRequest {
        command: "Credit".into(),
        payload: serde_json::json!({"amount": amount}),
        meta: gesta_core::SendMeta { command_id: id.into(), ..Default::default() },
    };
    host.telemetry.capture();
    for duplicate in [false, true] {
        let answer = host.command(&target, &credit(7, "one")).await.unwrap();
        assert!(
            matches!(answer, CommandResponse::Accepted { receipt } if receipt.duplicate == duplicate)
        );
    }
    assert!(matches!(
        host.command(&target, &credit(9, "one")).await.unwrap(),
        CommandResponse::CommandIdReused { .. }
    ));
    assert!(matches!(
        host.command(&target, &credit(0, "two")).await.unwrap(),
        CommandResponse::Rejected { .. }
    ));
    assert_eq!(host.read(&target).await.unwrap().version, 1);
    let facts = host.telemetry.take();
    let calls: Vec<_> = facts
        .iter()
        .filter_map(|fact| match fact {
            Fact::Operation { operation, target: Some(name), outcome, .. } => {
                Some((*operation, name.name(), *outcome))
            }
            _ => None,
        })
        .collect();
    assert_eq!(
        calls,
        [
            (Operation::Command, "Ledger", Outcome::Accepted),
            (Operation::Command, "Ledger", Outcome::Duplicate),
            (Operation::Command, "Ledger", Outcome::IdReused),
            (Operation::Command, "Ledger", Outcome::Rejected),
            (Operation::Read, "Ledger", Outcome::Succeeded),
        ]
    );
    assert_eq!(
        facts
            .iter()
            .filter_map(|fact| match fact {
                Fact::Commit { events, .. } => Some(*events),
                _ => None,
            })
            .sum::<u64>(),
        1
    );
}

#[tokio::test]
async fn settlement_counts_one_primary_attempt_and_both_committed_parts() {
    let temp = tempfile::tempdir().unwrap();
    let host = open(&temp.path().join("data")).unwrap();
    let credit = Credit { amount: 7, mirror: false, of: None };
    host.send::<Ledger, Credit>("a", &credit, "credit").await.unwrap();
    let transfer = SettleUp { from: "a".into(), to: "b".into(), amount: 5 };
    host.telemetry.capture();
    let sent = DomainExt::decide::<Settle>(&host, &transfer, "settlement").await.unwrap();
    assert!(matches!(sent, Sent::Accepted { .. }));
    for id in ["a", "b"] {
        let name = host.model.object_name(&Address::aggregate("Ledger", id));
        let mut pass = crate::Pass::claim(host.clone(), name, crate::now(), None);
        Box::pin(gesta_host::driver::run(&mut pass, 1, 100)).await.unwrap();
    }
    assert_eq!(
        host.read(&Address::aggregate("Ledger", "b")).await.unwrap().state,
        serde_json::json!({"balance":5})
    );
    let facts = host.telemetry.take();
    let attempts: Vec<_> = facts
        .iter()
        .filter_map(|f| match f {
            Fact::Attempts { recovery, count } => Some((*recovery, *count)),
            _ => None,
        })
        .collect();
    assert_eq!(attempts, [(false, 1)]);
    assert_eq!(
        facts
            .iter()
            .filter(|f| matches!(
                f,
                Fact::Operation { operation: Operation::Decision, outcome: Outcome::Accepted, .. }
            ))
            .count(),
        1
    );
    assert_eq!(
        facts
            .iter()
            .filter_map(|f| match f {
                Fact::Commit { events, .. } => Some(*events),
                _ => None,
            })
            .sum::<u64>(),
        2
    );
}

#[tokio::test]
async fn pinned_files_refuse_a_new_writer_before_allocating() {
    let temp = tempfile::tempdir().unwrap();
    let host = open(&temp.path().join("stage")).unwrap();
    let mut pins: Vec<_> = (0..crate::storage::MAX_OPEN)
        .map(|n| {
            let target = Address::aggregate("Ledger", n.to_string());
            host.slot(&host.model.object_name(&target)).unwrap()
        })
        .collect();
    let target = Address::aggregate("Ledger", "next");
    let command = Credit { amount: 1, mirror: false, of: None };
    let error = host.send::<Ledger, Credit>("next", &command, "id").await.unwrap_err();
    assert!(matches!(error, HostError::Answered { status: 503, retryable: true, .. }));
    assert!(!host.stage.allocated(&host.model.object_name(&target)).unwrap());
    pins.pop();
    let Sent::Accepted { receipt, .. } =
        host.send::<Ledger, Credit>("next", &command, "id").await.unwrap()
    else {
        panic!()
    };
    assert!(!receipt.duplicate);
    assert_eq!(receipt.version, 1);
}

#[test]
fn foreign_directories_and_corrupt_catalogs_are_not_reinitialized() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("data");
    drop(open(&root).unwrap());
    let file = root.join("stage.sqlite");
    fs::write(&file, b"broken").unwrap();
    assert!(open(&root).is_err());
    assert_eq!(fs::read(file).unwrap(), b"broken");
    fs::remove_file(root.join("stage.lock")).unwrap();
    assert!(open(&root).is_err());
    assert!(!root.join("stage.lock").exists());
}

#[tokio::test]
async fn a_full_database_and_a_failed_arm_leave_no_receipt() {
    let temp = tempfile::tempdir().unwrap();
    let host = open(&temp.path().join("data")).unwrap();
    let target = Address::aggregate("Ledger", "a");
    let slot = host.slot(&host.model.object_name(&target)).unwrap();
    let db = slot.db.connection();
    let credit = Credit { amount: 5, mirror: false, of: None };
    db.execute_batch("PRAGMA max_page_count=1").unwrap();
    let error = host.send::<Ledger, Credit>("a", &credit, "credit").await.unwrap_err();
    assert!(error.to_string().contains("full"), "{error}");
    db.execute_batch("PRAGMA max_page_count=10000").unwrap();
    assert_eq!(host.read(&target).await.unwrap().version, 0);
    let Sent::Accepted { receipt, .. } =
        host.send::<Ledger, Credit>("a", &credit, "credit").await.unwrap()
    else {
        panic!()
    };
    assert!(!receipt.duplicate);
    let other = Address::aggregate("Ledger", "b");
    let slot = host.slot(&host.model.object_name(&other)).unwrap();
    let db = slot.db.connection();
    crate::storage::set_wake(&slot.db, Some(crate::now() + 60_000), false).unwrap();
    let before = registration(&slot.db).unwrap();
    db.execute_batch("CREATE TEMP TRIGGER fail_arm BEFORE UPDATE ON native_wake BEGIN SELECT RAISE(ABORT,'failed arm'); END").unwrap();
    host.telemetry.capture();
    let immediate = Later { delay: 0 };
    let error = host.send::<Ledger, Later>("b", &immediate, "now").await.unwrap_err();
    assert!(error.to_string().contains("failed arm"), "{error}");
    let facts = host.telemetry.take();
    assert!(
        facts.iter().any(
            |fact| matches!(fact, Fact::Write { outcome, .. } if *outcome != Outcome::Succeeded)
        )
    );
    assert!(!facts.iter().any(|fact| matches!(fact, Fact::Commit { .. })));
    assert_eq!(registration(&slot.db).unwrap(), before);
    db.execute_batch("DROP TRIGGER fail_arm").unwrap();
    let Sent::Accepted { receipt, .. } =
        host.send::<Ledger, Later>("b", &immediate, "now").await.unwrap()
    else {
        panic!()
    };
    assert!(!receipt.duplicate);
}

#[tokio::test]
async fn failed_replacement_stops_service_and_retains_the_claim() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("data");
    let target = Address::aggregate("Ledger", "a");
    LocalSet::new().run_until(async {
        let host = open(&path).unwrap();
        host.send::<Ledger, Later>("a", &Later { delay: 0 }, "later").await.unwrap();
        let slot = host.slot(&host.model.object_name(&target)).unwrap();
        slot.db.connection().execute_batch("CREATE TEMP TRIGGER fail_finish BEFORE UPDATE ON native_wake WHEN NEW.running=0 BEGIN SELECT RAISE(ABORT,'failed handoff'); END").unwrap();
        host.telemetry.capture();
        let error = timeout(Duration::from_secs(5), host.start()).await.unwrap().unwrap().unwrap_err();
        assert!(error.to_string().contains("failed handoff"));
        let facts = host.telemetry.take();
        assert!(facts.contains(&Fact::AlarmFailure(AlarmPhase::Handoff)));
        assert!(facts.iter().any(|fact| matches!(fact, Fact::Alarm { outcome: Outcome::Failed, lateness: Some(_), .. })));
        assert!(host.read(&target).await.is_err());
        assert!(registration(&slot.db).unwrap().1);
    }).await;
    let host = open(&path).unwrap();
    let slot = host.slot(&host.model.object_name(&target)).unwrap();
    let (due, running) = registration(&slot.db).unwrap();
    assert!(!running && due.unwrap() <= crate::now());
    assert_eq!(host.read(&target).await.unwrap().version, 1);
}

#[test]
fn empty_leaf_passes_leave_no_file_but_close_survives_restart() {
    use gesta_core::{Control, Message};
    use gesta_host::Note;

    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("stage");
    let host = open(&path).unwrap();
    let hash = gesta_core::directory::hash_of("Ledger", "a");
    let leaf = &format!("Disk.dir:Ledger/{}", &hash[..2]);
    let parent = &format!("Disk.dir:Ledger/{}", &hash[..1]);
    let target = "rewrite:Redact.r1";
    let pass = Message::Control {
        control: Control::Pass {
            target: target.into(),
            pass: 1,
            from: parent.into(),
            go: false,
            input: serde_json::Value::Null,
            served: 0,
        },
    };
    let node = host.object(leaf).unwrap();
    for _ in 0..2 {
        let Note::Answered { answers } = host.receive_one(&node, &pass).unwrap() else {
            panic!("missing empty report");
        };
        assert!(matches!(answers.as_slice(), [Control::Report { report }]
            if report.empty && report.from == *leaf && report.target == target && report.pass == 1));
        assert!(!host.stage.allocated(leaf).unwrap());
    }
    let close =
        Message::Control { control: Control::Close { target: target.into(), from: parent.into() } };
    host.receive_one(&node, &close).unwrap();
    assert!(host.stage.allocated(leaf).unwrap());
    drop(host);
    let host = open(&path).unwrap();
    let node = host.object(leaf).unwrap();
    let listing = Message::Control {
        control: Control::List { id: "a".into(), moved: false, holding: vec![], since: 0 },
    };
    host.receive_one(&node, &listing).unwrap();
    assert!(matches!(host.receive_one(&node, &pass), Ok(Note::Duplicate)));
}
