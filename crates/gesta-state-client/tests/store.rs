//! State stores: one suite run against `MemoryStore`, `LocalFileStore` and `DurableStateStore`
//! (the state Worker's protocol run in process on rusqlite), then the durable store's leases, its
//! heartbeat, and the engine's crash and fault suites over it.

mod engine;

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use engine::{
    Crashing, SCRIPT, TempDir, World, deploy, every_crash_point_recovers_in,
    every_crash_while_migrating_converges_in, every_provider_failure_recovers_in, program,
    reference_shapes, run, stage, v1, v2, v3,
};
use futures_util::future::LocalBoxFuture;
use gesta_iac::{
    Error, LocalFileStore, MemoryStore, StackAddress, StageAddress, StateStore, StoreError,
};
use gesta_state::http::{Request, Response};
use gesta_state::server::Server;
use gesta_state_client::{Connect, DurableStateStore, StateTransport};
use pollster::FutureExt as _;

const TOKEN: &str = "store-test-token";

// ---- an in-process store, with faults ------------------------------------------------------

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum When {
    /// The request never arrives.
    Before,
    /// The request takes effect, and its answer is lost.
    After,
}

/// Which requests fail: one, or every request from one on (a partition).
#[derive(Default)]
struct Faults {
    seen: usize,
    fail: Option<(usize, When, bool)>,
}

impl Faults {
    /// Whether the next request fails, and how.
    fn next(&mut self) -> Option<When> {
        self.seen += 1;
        match self.fail {
            Some((at, when, true)) if self.seen >= at => Some(when),
            Some((at, when, false)) if self.seen == at => Some(when),
            _ => None,
        }
    }
}

#[derive(Clone)]
struct InProcess {
    server: Arc<Mutex<Server>>,
    faults: Arc<Mutex<Faults>>,
}

impl StateTransport for InProcess {
    fn send<'a>(&'a self, request: &'a Request) -> LocalBoxFuture<'a, Result<Response, String>> {
        let fault = self.faults.lock().unwrap().next();
        let answer = match fault {
            Some(When::Before) => Err("the request was lost".to_owned()),
            Some(When::After) => {
                self.server.lock().unwrap().serve(request);
                Err("the answer was lost".to_owned())
            }
            None => Ok(self.server.lock().unwrap().serve(request)),
        };
        Box::pin(async move { answer })
    }

    fn sleep(&self, _: Duration) -> LocalBoxFuture<'static, ()> {
        Box::pin(async {})
    }
}

/// A store on a fixed clock, and clients of it.
#[derive(Clone)]
struct Store {
    server: Arc<Mutex<Server>>,
}

impl Store {
    fn new() -> Self {
        let server = Server::new(TOKEN);
        server.set_now(1_000_000);
        Self { server: Arc::new(Mutex::new(server)) }
    }

    /// A store that keeps `days` of history.
    fn keeping(days: u32) -> Self {
        let config = gesta_state::stage::Config::with_history_days(days).unwrap();
        let server = Server::new(TOKEN).with_config(config);
        server.set_now(1_000_000);
        Self { server: Arc::new(Mutex::new(server)) }
    }

    /// A store on the system clock, for the heartbeat.
    fn real_time() -> Self {
        Self { server: Arc::new(Mutex::new(Server::new(TOKEN))) }
    }

    fn transport(&self) -> InProcess {
        InProcess { server: self.server.clone(), faults: Arc::default() }
    }

    fn connect(&self) -> Connect {
        let transport = self.transport();
        Arc::new(move || Box::new(transport.clone()))
    }

    /// A client whose requests (not its heartbeat's) fail as `faults` says.
    fn client_with(&self, faults: Arc<Mutex<Faults>>) -> DurableStateStore {
        let transport = InProcess { server: self.server.clone(), faults };
        DurableStateStore::new(transport, self.connect(), TOKEN)
    }

    fn client(&self) -> DurableStateStore {
        self.client_with(Arc::default())
    }

    fn advance(&self, ms: u64) {
        self.server.lock().unwrap().advance(ms);
    }
}

#[test]
fn v1_rejects_other_projects_before_transport_or_lease_lookup() {
    let faults = Arc::new(Mutex::new(Faults::default()));
    let client = Store::new().client_with(faults.clone());
    let other: StageAddress = "other/app/test".parse().unwrap();
    let refusal = other.require_default().unwrap_err();
    assert_eq!(client.summary(&other).block_on().unwrap_err(), refusal);
    assert_eq!(client.outputs(&other).block_on().unwrap_err(), refusal);
    assert_eq!(client.force_unlock(&other).block_on().unwrap_err(), refusal);
    assert!(matches!(client.lock(&other, "test").block_on(), Err(e) if e == refusal));
    assert_eq!(client.put(&other, "web", b"row").block_on().unwrap_err(), refusal);
    assert_eq!(faults.lock().unwrap().seen, 0);
}

// ---- the suite, on every store ---------------------------------------------------------------

fn rows_and_the_keyring_round_trip(store: &impl StateStore) {
    let stage = stage();
    let lock = store.lock(&stage, "suite").block_on().unwrap();
    assert!(store.list(&stage).block_on().unwrap().is_empty());
    assert_eq!(store.keyring(&stage).block_on().unwrap(), None);
    let mut expected = BTreeMap::new();
    for i in 0..300 {
        let (fqn, bytes) = (format!("api/worker-{i:03}"), format!("row {i}").into_bytes());
        store.put(&stage, &fqn, &bytes).block_on().unwrap();
        expected.insert(fqn, bytes);
    }
    store.put(&stage, "web", b"v1").block_on().unwrap();
    store.put(&stage, "web", b"v2").block_on().unwrap();
    expected.insert("web".into(), b"v2".to_vec());
    assert_eq!(store.list(&stage).block_on().unwrap(), expected);
    store.delete(&stage, "web").block_on().unwrap();
    store.delete(&stage, "never-written").block_on().unwrap();
    expected.remove("web");
    assert_eq!(store.list(&stage).block_on().unwrap(), expected);
    store.put_keyring(&stage, b"{\"keyring\":1}").block_on().unwrap();
    assert_eq!(store.keyring(&stage).block_on().unwrap().as_deref(), Some(&b"{\"keyring\":1}"[..]));
    drop(lock);
}

fn the_outputs_record_is_kept_apart_from_the_rows(store: &impl StateStore) {
    let stage = stage();
    let lock = store.lock(&stage, "suite").block_on().unwrap();
    assert_eq!(store.outputs(&stage).block_on().unwrap(), None);
    store.delete_outputs(&stage).block_on().unwrap();
    store.put(&stage, "web", b"row").block_on().unwrap();
    store.put_outputs(&stage, b"record 1").block_on().unwrap();
    store.put_outputs(&stage, b"record 2").block_on().unwrap();
    assert_eq!(store.outputs(&stage).block_on().unwrap().as_deref(), Some(&b"record 2"[..]));
    let rows: Vec<String> = store.list(&stage).block_on().unwrap().into_keys().collect();
    assert_eq!(rows, ["web"], "the record is not a row");
    store.delete_outputs(&stage).block_on().unwrap();
    assert_eq!(store.outputs(&stage).block_on().unwrap(), None);
    assert_eq!(store.list(&stage).block_on().unwrap().len(), 1);
    drop(lock);
}

fn the_moved_marker_is_kept_apart_from_the_rows(store: &impl StateStore) {
    let stage = stage();
    assert_eq!(store.moved(&stage).block_on().unwrap(), None);
    let lock = store.lock(&stage, "migrate").block_on().unwrap();
    store.put(&stage, "web", b"row").block_on().unwrap();
    store.set_moved(&stage, Some("cloudflare:m9")).block_on().unwrap();
    store.set_moved(&stage, Some("cloudflare:m9")).block_on().unwrap();
    assert_eq!(store.moved(&stage).block_on().unwrap().as_deref(), Some("cloudflare:m9"));
    let rows: Vec<String> = store.list(&stage).block_on().unwrap().into_keys().collect();
    assert_eq!(rows, ["web"], "the marker is not a row");
    store.set_moved(&stage, None).block_on().unwrap();
    store.set_moved(&stage, None).block_on().unwrap();
    assert_eq!(store.moved(&stage).block_on().unwrap(), None);
    store.set_moved(&stage, Some("local")).block_on().unwrap();
    drop(lock);
    // The marker outlives the lock, and a lock can still be taken: migrating back clears it.
    assert_eq!(store.moved(&stage).block_on().unwrap().as_deref(), Some("local"));
    drop(store.lock(&stage, "migrate back").block_on().unwrap());
}

fn a_locked_stage_refuses_a_second_lock(store: &impl StateStore) {
    let lock = store.lock(&stage(), "first run").block_on().unwrap();
    match store.lock(&stage(), "second run").block_on() {
        Err(StoreError::Locked { holder, .. }) => assert_eq!(holder, "first run"),
        other => panic!("expected Locked, got {other:?}"),
    }
    drop(lock);
    let again = store.lock(&stage(), "second run").block_on().unwrap();
    again.close().block_on().unwrap();
    drop(store.lock(&stage(), "third run").block_on().unwrap());
}

fn unlock_names_the_holder_it_removed(store: &impl StateStore) {
    std::mem::forget(store.lock(&stage(), "a run that died").block_on().unwrap());
    let holder = store.force_unlock(&stage()).block_on().unwrap();
    assert_eq!(holder.as_deref(), Some("a run that died"));
    assert_eq!(store.force_unlock(&stage()).block_on().unwrap(), None);
    drop(store.lock(&stage(), "next run").block_on().unwrap());
}

/// The suite's tests for one kind of store: `$make` gives the store and what must outlive it.
macro_rules! store_suite {
    ($module:ident, $make:expr) => {
        mod $module {
            use super::*;

            #[test]
            fn rows_and_the_keyring_round_trip() {
                let (store, _keep) = $make;
                super::rows_and_the_keyring_round_trip(&store);
            }

            #[test]
            fn the_outputs_record_is_kept_apart_from_the_rows() {
                let (store, _keep) = $make;
                super::the_outputs_record_is_kept_apart_from_the_rows(&store);
            }

            #[test]
            fn the_moved_marker_is_kept_apart_from_the_rows() {
                let (store, _keep) = $make;
                super::the_moved_marker_is_kept_apart_from_the_rows(&store);
            }

            #[test]
            fn a_locked_stage_refuses_a_second_lock() {
                let (store, _keep) = $make;
                super::a_locked_stage_refuses_a_second_lock(&store);
            }

            #[test]
            fn unlock_names_the_holder_it_removed() {
                let (store, _keep) = $make;
                super::unlock_names_the_holder_it_removed(&store);
            }
        }
    };
}

store_suite!(memory, (MemoryStore::new(), ()));
store_suite!(local, {
    let dir = TempDir::new("store-suite");
    (LocalFileStore::new(dir.join("state")), dir)
});
store_suite!(durable, {
    let store = Store::new();
    (store.client(), store)
});

// ---- leases ----------------------------------------------------------------------------------

#[test]
fn two_machines_share_a_stage() {
    let store = Store::new();
    let (a, b) = (store.client(), store.client());
    let lock = a.lock(&stage(), "machine a").block_on().unwrap();
    a.put(&stage(), "web", b"from a").block_on().unwrap();
    lock.close().block_on().unwrap();
    let rows = b.list(&stage()).block_on().unwrap();
    assert_eq!(rows.get("web").map(Vec::as_slice), Some(&b"from a"[..]));
    let lock = b.lock(&stage(), "machine b").block_on().unwrap();
    b.delete(&stage(), "web").block_on().unwrap();
    drop(lock);
    assert!(a.list(&stage()).block_on().unwrap().is_empty());
}

#[test]
fn a_run_whose_lease_was_taken_over_cannot_write() {
    let store = Store::new();
    let (a, b) = (store.client(), store.client());
    let paused = a.lock(&stage(), "paused run").block_on().unwrap();
    // The paused run's heartbeat never fired: its lease expired, and another run took over.
    store.advance(60_001);
    let lock = b.lock(&stage(), "next run").block_on().unwrap();
    b.put(&stage(), "web", b"next").block_on().unwrap();
    match a.put(&stage(), "web", b"stale").block_on() {
        Err(StoreError::LeaseLost { holder, .. }) => {
            assert_eq!(holder.as_deref(), Some("next run"))
        }
        other => panic!("expected LeaseLost, got {other:?}"),
    }
    let error = a.put(&stage(), "web", b"stale").block_on().unwrap_err().to_string();
    assert!(error.contains("was taken over by next run"), "{error}");
    // Releasing the old lease leaves the new one alone.
    drop(paused);
    b.put(&stage(), "db", b"next").block_on().unwrap();
    drop(lock);
    let rows = a.list(&stage()).block_on().unwrap();
    assert_eq!(rows.get("web").map(Vec::as_slice), Some(&b"next"[..]));
}

#[test]
fn unlock_breaks_a_live_lease() {
    let store = Store::new();
    let (a, b) = (store.client(), store.client());
    let lock = a.lock(&stage(), "running").block_on().unwrap();
    assert_eq!(b.force_unlock(&stage()).block_on().unwrap().as_deref(), Some("running"));
    match a.put(&stage(), "web", b"v").block_on() {
        Err(StoreError::LeaseLost { holder: None, .. }) => {}
        other => panic!("expected LeaseLost, got {other:?}"),
    }
    drop(lock);
}

#[test]
fn a_lost_answer_to_a_take_or_a_write_takes_effect_once() {
    let store = Store::new();
    for (request, when) in
        [(1, When::After), (1, When::Before), (2, When::After), (2, When::Before)]
    {
        let faults = Arc::new(Mutex::new(Faults { seen: 0, fail: Some((request, when, false)) }));
        let client = store.client_with(faults.clone());
        let lock = client.lock(&stage(), "retrying").block_on().unwrap();
        client.put(&stage(), "web", format!("{request} {when:?}").as_bytes()).block_on().unwrap();
        assert_eq!(faults.lock().unwrap().seen, 3, "the fault was retried once");
        lock.close().block_on().unwrap();
    }
    let rows = store.client().list(&stage()).block_on().unwrap();
    assert_eq!(rows.get("web").map(Vec::as_slice), Some(&b"2 Before"[..]));
}

/// The retried unlock still names the lease it broke, rather than reporting the stage unlocked.
#[test]
fn a_lost_answer_to_an_unlock_still_names_the_holder() {
    let store = Store::new();
    let running = store.client();
    let lock = running.lock(&stage(), "running").block_on().unwrap();
    let faults = Arc::new(Mutex::new(Faults { seen: 0, fail: Some((1, When::After, false)) }));
    let unlocking = store.client_with(faults.clone());
    assert_eq!(unlocking.force_unlock(&stage()).block_on().unwrap().as_deref(), Some("running"));
    assert_eq!(faults.lock().unwrap().seen, 2, "the unlock was retried once");
    // Another unlock is another request: nothing is held now.
    assert_eq!(unlocking.force_unlock(&stage()).block_on().unwrap(), None);
    drop(lock);
}

#[test]
fn a_wrong_token_or_protocol_is_reported() {
    let store = Store::new();
    let wrong = DurableStateStore::new(store.transport(), store.connect(), "not-the-token");
    assert_eq!(wrong.list(&stage()).block_on(), Err(StoreError::Unauthorized));

    /// Answers every request as a store of protocol 2 would.
    struct Newer;
    impl StateTransport for Newer {
        fn send<'a>(&'a self, _: &'a Request) -> LocalBoxFuture<'a, Result<Response, String>> {
            let body = gesta_state::wire::ErrorBody {
                protocol: Some(2),
                ..gesta_state::wire::ErrorBody::new("protocol", "")
            };
            Box::pin(async move { Ok(Response::error(426, &body)) })
        }
        fn sleep(&self, _: Duration) -> LocalBoxFuture<'static, ()> {
            Box::pin(async {})
        }
    }
    let newer = DurableStateStore::new(Newer, store.connect(), TOKEN);
    let error = newer.list(&stage()).block_on().unwrap_err();
    assert_eq!(error, StoreError::Protocol { ours: 1, theirs: Some(2) });
    assert!(error.to_string().contains("upgrade gesta"), "{error}");
}

#[test]
fn closing_or_dropping_a_lock_frees_the_stage_at_once() {
    let store = Store::new();
    let (a, b) = (store.client(), store.client());
    a.lock(&stage(), "a").block_on().unwrap().close().block_on().unwrap();
    drop(b.lock(&stage(), "b").block_on().unwrap());
    drop(a.lock(&stage(), "a again").block_on().unwrap());
}

/// The run blocks its own thread for three TTLs, as worker-build or a prompt does; its heartbeat
/// thread keeps the lease.
#[test]
fn a_blocked_run_keeps_its_lease() {
    let store = Store::real_time();
    let ttl = Duration::from_secs(1);
    let (a, b) = (store.client().with_ttl(ttl), store.client().with_ttl(ttl));
    let lock = a.lock(&stage(), "blocked run").block_on().unwrap();
    std::thread::sleep(3 * ttl);
    match b.lock(&stage(), "another run").block_on() {
        Err(StoreError::Locked { holder, .. }) => assert_eq!(holder, "blocked run"),
        other => panic!("the lease lapsed: {other:?}"),
    }
    a.put(&stage(), "web", b"v").block_on().unwrap();
    lock.close().block_on().unwrap();
    drop(b.lock(&stage(), "another run").block_on().unwrap());
}

// ---- the engine's suites on the durable store ------------------------------------------------

/// A world whose state lives in its own in-process store.
fn durable_world() -> World<DurableStateStore> {
    World::on(Store::new().client())
}

fn durable_sealed_world() -> World<DurableStateStore> {
    World::sealed_on(Store::new().client())
}

#[test]
fn every_crash_point_recovers_on_the_durable_store() {
    // The engine suite's counts: the script's row writes, its outputs records, and the keyring.
    let writes = (6 + 1) + (9 + 1) + 3 + (1 + 6);
    assert_eq!(every_crash_point_recovers_in(durable_world), writes);
    assert_eq!(every_crash_point_recovers_in(durable_sealed_world), writes + 1);
}

#[test]
fn every_provider_failure_recovers_on_the_durable_store() {
    assert_eq!(every_provider_failure_recovers_in(durable_world), 2 * (3 + 5 + 2 + 3));
}

/// Fail each of the store's requests in every step of the script, before it takes effect and
/// after (the answer lost): retried, every run succeeds and builds what an unfaulted run does.
/// Then cut the store off from that request on: the run fails, and the next run converges.
#[test]
fn every_store_request_fault_converges() {
    let shapes = reference_shapes();
    let (mut retried, mut partitions) = (0, 0);
    for (i, step) in SCRIPT.iter().enumerate() {
        // Count the step's requests in an unfaulted run.
        let counted = Arc::new(Mutex::new(Faults::default()));
        {
            let world = World::on(Store::new().client_with(counted.clone()));
            for earlier in &SCRIPT[..i] {
                run(&world.engine(), program(earlier)).unwrap();
            }
            counted.lock().unwrap().seen = 0;
            run(&world.engine(), program(step)).unwrap();
        }
        let requests = counted.lock().unwrap().seen;
        for request in 1..=requests {
            for when in [When::Before, When::After] {
                for partition in [false, true] {
                    let at = format!("step {i}, request {request} failing {when:?}");
                    let store = Store::new();
                    let faults = Arc::new(Mutex::new(Faults::default()));
                    let world = World::on(store.client_with(faults.clone()));
                    for earlier in &SCRIPT[..i] {
                        run(&world.engine(), program(earlier)).unwrap();
                    }
                    *faults.lock().unwrap() =
                        Faults { seen: 0, fail: Some((request, when, partition)) };
                    let outcome = run(&world.engine(), program(step));
                    if partition {
                        assert!(
                            matches!(&outcome, Err(Error::Store(_))),
                            "{at}, partitioned: {outcome:?}"
                        );
                        partitions += 1;
                        *faults.lock().unwrap() = Faults::default();
                        // A lease the failed run took without hearing so expires.
                        store.advance(60_001);
                        let (_, report) = run(&world.engine(), program(step)).unwrap();
                        assert!(report.succeeded(), "{at}: {report:#?}");
                    } else {
                        let (_, report) = outcome.unwrap_or_else(|e| panic!("{at}: {e}"));
                        assert!(report.succeeded(), "{at}: {report:#?}");
                        retried += 1;
                    }
                    assert_eq!(world.cloud.shape(), shapes[i], "{at}");
                    engine::assert_settled(&world, program(step));
                    for later in &SCRIPT[i + 1..] {
                        run(&world.engine(), program(later)).unwrap();
                    }
                    assert!(world.cloud.shape().is_empty(), "{at}: leaked");
                }
            }
        }
    }
    assert_eq!(retried, partitions);
    assert!(retried > 60, "{retried} requests faulted");
}

#[test]
fn a_crashing_wrapper_works_over_the_durable_store() {
    // The engine's Crashing store wraps any store; a crash leaves the durable stage unlocked.
    let world = durable_world();
    let crashing = Crashing::after(&world.store, 1);
    let outcome = run(&world.engine_on(&crashing), program(&SCRIPT[0]));
    assert!(matches!(outcome, Err(Error::Store(StoreError::Io { .. }))), "{outcome:?}");
    let (_, report) = run(&world.engine(), program(&SCRIPT[0])).unwrap();
    assert!(report.succeeded(), "{report:#?}");
}

// ---- migrate -----------------------------------------------------------------------------------

#[test]
fn every_crash_while_migrating_to_or_from_the_durable_store_converges() {
    // Two markers, the keyring, v1's 3 rows, the outputs record, the migrated entry, the cleared
    // marker, then the source's 3 rows and its outputs record deleted.
    let writes = 7 + 2 * 3;
    let dir = TempDir::new("migrate-durable");
    let n = std::cell::Cell::new(0);
    let local = || {
        n.set(n.get() + 1);
        LocalFileStore::new(dir.join(format!("s{}", n.get())))
    };
    let durable = || Store::new().client();
    let sealed_durable = || World::sealed_on(durable());
    let crashes = every_crash_while_migrating_converges_in(
        || World::sealed_on(local()),
        "local",
        durable,
        "cloudflare:a",
    );
    assert_eq!(crashes, writes, "local to durable");
    let crashes =
        every_crash_while_migrating_converges_in(sealed_durable, "cloudflare:a", local, "local");
    assert_eq!(crashes, writes, "durable to local");
    let crashes = every_crash_while_migrating_converges_in(
        sealed_durable,
        "cloudflare:a",
        durable,
        "cloudflare:b",
    );
    assert_eq!(crashes, writes, "durable to durable");
}

// ---- the version log -------------------------------------------------------------------------

/// The newest seq of the stage's log.
fn latest(store: &impl StateStore) -> u64 {
    let history = store.history(&stage(), None, 1).block_on().unwrap().unwrap();
    history.entries.first().map_or(0, |e| e.seq)
}

#[test]
fn the_durable_store_restores_reseals_its_log_and_keeps_a_window() {
    let store = Store::keeping(1);
    let world = World::sealed_on(store.client());
    deploy(&world, &v1);
    let (after_v1, at_v1) = (world.rows(), latest(&world.store));
    deploy(&world, &v2);
    let engine = world.engine();
    let mut session = engine.open(&stage()).block_on().unwrap();
    let restore = session.plan_restore(at_v1).block_on().unwrap();
    session.restore(&restore).block_on().unwrap();
    assert_eq!(session.rows().block_on().unwrap(), after_v1);

    session.rotate_data_key(&[]).block_on().unwrap();
    let dek = format!(r#""dek":"{}""#, session.keyring().unwrap().active);
    let mut before = None;
    loop {
        let page = world.store.history(&stage(), before, 256).block_on().unwrap().unwrap();
        for entry in page.entries.iter().filter(|e| e.op == gesta_iac::Op::Put) {
            let text = String::from_utf8(entry.bytes.clone().unwrap()).unwrap();
            assert!(text.contains(&dek), "entry {} is under the old key", entry.seq);
            assert!(session.open_entry(entry).is_some(), "entry {} does not open", entry.seq);
        }
        match page.next {
            Some(next) => before = Some(next),
            None => break,
        }
    }
    drop(session);

    // Two days on, v1's entries are outside the window.
    store.advance(2 * 86_400_000);
    deploy(&world, &v3);
    let session = engine.open(&stage()).block_on().unwrap();
    let refused = session.plan_restore(at_v1).block_on().unwrap_err().to_string();
    assert!(refused.contains("older than its window"), "{refused}");
}

// ---- over HTTP: the state Worker under `wrangler dev` ---------------------------------------
//
// (cd crates/gesta-state-worker && npx wrangler@4 dev --port 8797 \
//   --var GESTA_STATE_TOKEN:$GESTA_STATE_TOKEN)
// GESTA_STATE_URL=http://127.0.0.1:8797 cargo test -p gesta-state-client --test store \
//   -- --ignored

/// A store whose stacks are renamed into a namespace of their own, so each test, and each world
/// of a crash suite, starts on empty stages of a Worker that outlives the run.
struct Fresh<S> {
    inner: S,
    prefix: String,
}

impl<S> Fresh<S> {
    fn new(inner: S) -> Self {
        use std::sync::atomic::{AtomicU64, Ordering};
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let since = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap();
        let n = NEXT.fetch_add(1, Ordering::Relaxed);
        Self { inner, prefix: format!("t{}n{n}-", since.as_millis() % 1_000_000_000) }
    }

    /// Another store in the same namespace: a second machine.
    fn beside<T>(&self, inner: T) -> Fresh<T> {
        Fresh { inner, prefix: self.prefix.clone() }
    }

    fn at(&self, stage: &StageAddress) -> StageAddress {
        let stack = format!("{}{}", self.prefix, stage.stack_name());
        let stack = StackAddress::new(stage.project(), &stack).unwrap();
        StageAddress::new(stack, stage.stage()).unwrap()
    }
}

impl<S: StateStore> StateStore for Fresh<S> {
    async fn lock(
        &self,
        stage: &StageAddress,
        holder: &str,
    ) -> Result<gesta_iac::Lock<'_>, StoreError> {
        self.inner.lock(&self.at(stage), holder).await
    }
    async fn list(&self, stage: &StageAddress) -> Result<BTreeMap<String, Vec<u8>>, StoreError> {
        self.inner.list(&self.at(stage)).await
    }
    async fn put(&self, stage: &StageAddress, fqn: &str, row: &[u8]) -> Result<(), StoreError> {
        self.inner.put(&self.at(stage), fqn, row).await
    }
    async fn delete(&self, stage: &StageAddress, fqn: &str) -> Result<(), StoreError> {
        self.inner.delete(&self.at(stage), fqn).await
    }
    async fn keyring(&self, stage: &StageAddress) -> Result<Option<Vec<u8>>, StoreError> {
        self.inner.keyring(&self.at(stage)).await
    }
    async fn put_keyring(&self, stage: &StageAddress, keyring: &[u8]) -> Result<(), StoreError> {
        self.inner.put_keyring(&self.at(stage), keyring).await
    }
    async fn outputs(&self, stage: &StageAddress) -> Result<Option<Vec<u8>>, StoreError> {
        self.inner.outputs(&self.at(stage)).await
    }
    async fn put_outputs(&self, stage: &StageAddress, record: &[u8]) -> Result<(), StoreError> {
        self.inner.put_outputs(&self.at(stage), record).await
    }
    async fn delete_outputs(&self, stage: &StageAddress) -> Result<(), StoreError> {
        self.inner.delete_outputs(&self.at(stage)).await
    }
    async fn moved(&self, stage: &StageAddress) -> Result<Option<String>, StoreError> {
        self.inner.moved(&self.at(stage)).await
    }
    async fn set_moved(&self, stage: &StageAddress, to: Option<&str>) -> Result<(), StoreError> {
        self.inner.set_moved(&self.at(stage), to).await
    }
    async fn migrated(&self, stage: &StageAddress, from: &str) -> Result<(), StoreError> {
        self.inner.migrated(&self.at(stage), from).await
    }
    async fn force_unlock(&self, stage: &StageAddress) -> Result<Option<String>, StoreError> {
        self.inner.force_unlock(&self.at(stage)).await
    }
    async fn history(
        &self,
        stage: &StageAddress,
        before: Option<u64>,
        limit: usize,
    ) -> Result<Option<gesta_iac::History>, StoreError> {
        self.inner.history(&self.at(stage), before, limit).await
    }
    async fn reseal_entry(
        &self,
        stage: &StageAddress,
        seq: u64,
        bytes: &[u8],
    ) -> Result<(), StoreError> {
        self.inner.reseal_entry(&self.at(stage), seq, bytes).await
    }
}

/// A client of the Worker at `GESTA_STATE_URL`, with a one-second lease.
fn http() -> DurableStateStore {
    let url = std::env::var("GESTA_STATE_URL").expect("set GESTA_STATE_URL");
    let token = std::env::var("GESTA_STATE_TOKEN").expect("set GESTA_STATE_TOKEN");
    DurableStateStore::http(&url, token).with_ttl(Duration::from_secs(1))
}

/// Run `test` with a runtime whose threads drive reqwest, while the suites block on futures.
fn over_http(test: impl FnOnce()) {
    let runtime =
        tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap();
    let _inside = runtime.enter();
    test();
}

#[test]
#[ignore = "needs the state Worker under wrangler dev"]
fn http_the_store_suite_passes() {
    over_http(|| {
        rows_and_the_keyring_round_trip(&Fresh::new(http()));
        the_moved_marker_is_kept_apart_from_the_rows(&Fresh::new(http()));
        the_outputs_record_is_kept_apart_from_the_rows(&Fresh::new(http()));
        a_locked_stage_refuses_a_second_lock(&Fresh::new(http()));
        unlock_names_the_holder_it_removed(&Fresh::new(http()));
    });
}

#[test]
#[ignore = "needs the state Worker under wrangler dev"]
fn http_a_broken_lease_cannot_write_and_a_blocked_run_keeps_its_own() {
    over_http(|| {
        let a = Fresh::new(http());
        let b = a.beside(http());
        let first = a.lock(&stage(), "first run").block_on().unwrap();
        assert_eq!(b.force_unlock(&stage()).block_on().unwrap().as_deref(), Some("first run"));
        let next = b.lock(&stage(), "next run").block_on().unwrap();
        match a.put(&stage(), "web", b"stale").block_on() {
            Err(StoreError::LeaseLost { holder, .. }) => {
                assert_eq!(holder.as_deref(), Some("next run"))
            }
            other => panic!("expected LeaseLost, got {other:?}"),
        }
        drop(first);
        b.put(&stage(), "web", b"next").block_on().unwrap();
        next.close().block_on().unwrap();

        // Three TTLs with the run's own thread blocked: the heartbeat keeps the lease.
        let lock = a.lock(&stage(), "blocked run").block_on().unwrap();
        std::thread::sleep(Duration::from_secs(3));
        match b.lock(&stage(), "another run").block_on() {
            Err(StoreError::Locked { holder, .. }) => assert_eq!(holder, "blocked run"),
            other => panic!("the lease lapsed: {other:?}"),
        }
        a.put(&stage(), "web", b"v").block_on().unwrap();
        lock.close().block_on().unwrap();
        drop(b.lock(&stage(), "another run").block_on().unwrap());

        // A lease with no heartbeat lapses on the Worker's clock (Date.now()), and the next run
        // takes the stage with a greater token.
        let url = std::env::var("GESTA_STATE_URL").unwrap();
        let token = std::env::var("GESTA_STATE_TOKEN").unwrap();
        let at = a.at(&stage());
        let take = Request::new(
            gesta_state::http::Method::Post,
            format!("/v1/s/{}/{}/lease", at.stack_name(), at.stage()),
        )
        .header("authorization", format!("Bearer {token}"))
        .header(gesta_state::http::PROTOCOL_HEADER, "1")
        .json(&serde_json::json!({"holder": "silent run", "nonce": "silent-1", "ttl_ms": 1000}));
        let transport = gesta_state_client::HttpTransport::new(&url);
        let taken = transport.send(&take).block_on().unwrap();
        assert_eq!(taken.status, 200);
        let silent: serde_json::Value = serde_json::from_slice(&taken.body).unwrap();
        match b.lock(&stage(), "too soon").block_on() {
            Err(StoreError::Locked { holder, .. }) => assert_eq!(holder, "silent run"),
            other => panic!("expected Locked, got {other:?}"),
        }
        std::thread::sleep(Duration::from_millis(1500));
        let next = b.lock(&stage(), "after it lapsed").block_on().unwrap();
        b.put(&stage(), "web", b"after").block_on().unwrap();
        next.close().block_on().unwrap();
        let history = b.history(&stage(), None, 1).block_on().unwrap().unwrap();
        assert_eq!(history.entries[0].holder, "after it lapsed");
        assert!(silent["token"].as_u64().unwrap() >= 1);

        let wrong = Fresh::new(DurableStateStore::http(&url, "not-the-token"));
        assert_eq!(wrong.list(&stage()).block_on(), Err(StoreError::Unauthorized));
    });
}

#[test]
#[ignore = "needs the state Worker under wrangler dev"]
fn http_every_crash_point_recovers() {
    over_http(|| {
        let writes = (6 + 1) + (9 + 1) + 3 + (1 + 6);
        assert_eq!(every_crash_point_recovers_in(|| World::on(Fresh::new(http()))), writes);
        let sealed = || World::sealed_on(Fresh::new(http()));
        assert_eq!(every_crash_point_recovers_in(sealed), writes + 1);
    });
}

/// Deploy v1 and v2, restore v1, rotate the data key, deploy v3; then the log as (op, fqn).
/// The engine runs independent steps concurrently, so their entries are sorted between the
/// points it sequences: each keyring and outputs entry.
fn history_scenario<S: StateStore>(world: &World<S>) -> Vec<(gesta_iac::Op, Option<String>)> {
    deploy(world, &v1);
    let (after_v1, at_v1) = (world.rows(), latest(&world.store));
    deploy(world, &v2);
    let engine = world.engine();
    let mut session = engine.open(&stage()).block_on().unwrap();
    let restore = session.plan_restore(at_v1).block_on().unwrap();
    assert!(restore.outputs.is_some(), "v1 and v2 publish different outputs");
    session.restore(&restore).block_on().unwrap();
    assert_eq!(session.rows().block_on().unwrap(), after_v1);

    session.rotate_data_key(&[]).block_on().unwrap();
    let dek = format!(r#""dek":"{}""#, session.keyring().unwrap().active);
    drop(session);
    deploy(world, &v3);

    let mut log = Vec::new();
    let mut before = None;
    loop {
        let page = world.store.history(&stage(), before, 256).block_on().unwrap().unwrap();
        for entry in &page.entries {
            // Rotation re-sealed every entry; the keyring's hold only metadata.
            if let (Some(bytes), false) = (&entry.bytes, entry.op == gesta_iac::Op::Keyring) {
                let text = String::from_utf8(bytes.clone()).unwrap();
                assert!(text.contains(&dek), "entry {} is under the old key", entry.seq);
            }
            log.push((entry.seq, entry.op, entry.fqn.clone()));
        }
        match page.next {
            Some(next) => before = Some(next),
            None => break,
        }
    }
    log.reverse();
    let seqs: Vec<u64> = log.iter().map(|(seq, ..)| *seq).collect();
    assert_eq!(seqs, (1..=log.len() as u64).collect::<Vec<_>>(), "the log has gaps");
    let (mut out, mut steps) = (Vec::new(), Vec::new());
    for (_, op, fqn) in log {
        use gesta_iac::Op;
        let sequenced = matches!(op, Op::Keyring | Op::Outputs | Op::DeleteOutputs);
        steps.push((format!("{op:?}"), op, fqn));
        if sequenced {
            let boundary = steps.pop();
            steps.sort_by(|a, b| (&a.0, &a.2).cmp(&(&b.0, &b.2)));
            out.extend(steps.drain(..).chain(boundary).map(|(_, op, fqn)| (op, fqn)));
        }
    }
    steps.sort_by(|a, b| (&a.0, &a.2).cmp(&(&b.0, &b.2)));
    out.extend(steps.into_iter().map(|(_, op, fqn)| (op, fqn)));
    out
}

/// The Worker's log equals the in-process store's for the same run, entry for entry: under
/// injected faults, a rolled-back request leaves no entry and a lost answer leaves no duplicate.
#[test]
#[ignore = "needs the state Worker under wrangler dev"]
fn http_history_restores_rotation_reseals_and_the_log_matches_in_process() {
    let expected = history_scenario(&World::sealed_on(Store::new().client()));
    over_http(|| {
        let log = history_scenario(&World::sealed_on(Fresh::new(http())));
        assert_eq!(log, expected);
    });
}
