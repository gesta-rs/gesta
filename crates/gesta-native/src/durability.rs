use std::{fs, path::Path, sync::Arc, time::Duration};

use gesta_conformance::fixture::{Credit, Later, Ledger};
use gesta_core::{Address, Model};
use gesta_host::{Domain, DomainExt, Sent, TokenKeys};
use tokio::{task::LocalSet, time::timeout};

use crate::{Config, HostError, Native, Stage, storage::registration};

fn open(path: &Path) -> Result<Native, HostError> {
    let model = Arc::new(
        Model::builder("Disk")
            .aggregate::<Ledger>(|a| a.handles::<Credit>().handles::<Later>())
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
    let immediate = Later { delay: 0 };
    let error = host.send::<Ledger, Later>("b", &immediate, "now").await.unwrap_err();
    assert!(error.to_string().contains("failed arm"), "{error}");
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
        let error = timeout(Duration::from_secs(5), host.start()).await.unwrap().unwrap().unwrap_err();
        assert!(error.to_string().contains("failed handoff"));
        assert!(host.read(&target).await.is_err());
        assert!(registration(&slot.db).unwrap().1);
    }).await;
    let host = open(&path).unwrap();
    let slot = host.slot(&host.model.object_name(&target)).unwrap();
    let (due, running) = registration(&slot.db).unwrap();
    assert!(!running && due.unwrap() <= crate::now());
    assert_eq!(host.read(&target).await.unwrap().version, 1);
}
