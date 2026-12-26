use std::{path::Path, rc::Rc, sync::Arc};

use gesta_core::{Address, Binding, Vault, bindings::Secret, sealed::SEALED};
use gesta_host::{
    KeyAnswer, Revealed, TokenKeys,
    handlers::Handlers,
    vault::{Entropy, RootKey, Roots},
};
use serde_json::json;

use super::*;
use crate::Config;

struct Random;

impl Entropy for Random {
    fn fill(&self, _: &str, bytes: &mut [u8]) -> Result<(), String> {
        getrandom::fill(bytes).map_err(|e| e.to_string())
    }
}

fn open(dir: &Path, active: u8, overlap: bool) -> Result<Native, HostError> {
    let a = Binding::<Secret>::new("ROOT_A");
    let b = Binding::<Secret>::new("ROOT_B");
    let declared = Vault::root(if active == 1 { a } else { b }).older(overlap.then_some(a));
    let model = Arc::new(Model::builder("Test").vault(declared).build().unwrap());
    let older = if overlap { vec![RootKey::from_bytes([1; 32])] } else { vec![] };
    let roots = Roots::new(RootKey::from_bytes([active; 32]), older);
    let vault = Rc::new(Unlocked::new(roots, Box::new(Random)));
    let host = Stage::lock(dir, &model)?.open(Config {
        model,
        tokens: TokenKeys::for_tests(),
        vault: Some(vault),
        limits: Default::default(),
        read_wait: 100,
        watch_age: 1000,
        handlers: Handlers::new(),
        resources: Default::default(),
    })?;
    host.activate()?;
    Ok(host)
}

#[tokio::test(flavor = "current_thread")]
async fn a_lost_visit_ack_replays_without_losing_the_box_or_reviving_a_tombstone() {
    let temp = tempfile::tempdir().unwrap();
    let dir = temp.path().join("stage");
    let host = open(&dir, 1, false).unwrap();
    let name = host.model.object_name(&Address::key("x"));
    let KeyAnswer::Key(wrap) = host.registered(&name, |db, o| o.key_get(db, now())).unwrap() else {
        panic!("missing first key")
    };
    let key = host.unlocked().unwrap().roots().unwrap(&wrap, "Test", "s:x").unwrap();
    let sealed = key.seal("Test", "s:x", b"42", &Random, "site").unwrap();
    let boxes = [json!({ SEALED: {"to": "s:x", "box": sealed} })];
    drop(host);
    assert!(matches!(open(&dir, 2, false), Err(HostError::RotationConflict)));
    let host = open(&dir, 2, true).unwrap();
    let target = host.unlocked().unwrap().roots().active_id().to_owned();
    host.rotate_start(&Start { run: "pass".into(), target, epoch: 0 }).unwrap();
    loop {
        let op = host.control(|db| Pass::new(now(), 0).next(db)).unwrap().unwrap();
        let ids = host.apply_rotation(&op).unwrap();
        if !ids.is_empty() {
            break; // The holder committed; the coordinator never got its reply.
        }
        host.control(|db| op.finish::<HostError>(db, Ok(ids), now()))
            .unwrap()
            .value
            .result
            .unwrap();
    }
    drop(host);
    assert!(matches!(open(&dir, 2, false), Err(HostError::RotationConflict)));
    let host = open(&dir, 2, true).unwrap();
    while host.rotation_due().unwrap() {
        host.rotate_step().await.unwrap();
    }
    let status = host.stage.rotation_status().unwrap();
    assert!(status.complete && !status.inventory_unverified && status.epoch == 1);
    drop(host);
    let host = open(&dir, 2, false).unwrap();
    assert_eq!(host.reveal_boxes(&boxes).unwrap(), [Ok(Revealed::Value(json!(42)))]);
    let subjects = [String::from("s:x")];
    host.seal_keys(&subjects).unwrap();
    host.forget_subject("x").unwrap();
    assert!(matches!(host.seal_keys(&subjects), Err(HostError::Forgotten { .. })));
    drop(host);
    let host = open(&dir, 2, false).unwrap();
    assert_eq!(host.reveal_boxes(&boxes).unwrap(), [Ok(Revealed::Forgotten)]);
    assert!(host.rewrite_keys(&subjects).unwrap().has("s:x"));
}

#[test]
fn a_registered_index_file_must_not_be_recreated_even_when_previously_empty() {
    let temp = tempfile::tempdir().unwrap();
    let dir = temp.path().join("stage");
    let host = open(&dir, 1, false).unwrap();
    let db = host.stage.existing_store(&shard_name(0)).unwrap();
    let path = db.path().unwrap().to_owned();
    drop(db);
    drop(host);
    std::fs::remove_file(&path).unwrap();
    assert!(open(&dir, 1, false).is_err());
    assert!(!Path::new(&path).exists());
}
