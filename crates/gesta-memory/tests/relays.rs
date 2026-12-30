//! Relays (M22): the objects that hold a hot view key's watchers. However pushes and joins fail,
//! every watcher ends at the key's last state, and no frame shows a state the key never had.

mod meters;

use gesta_core::{Address, Model};
use gesta_host::watch::{Cursor, Frame, Mode};
use gesta_host::{HostError, Limits, SqlValue, Token};
use gesta_memory::{Bounds, Crash, Explorer, Faults, Memory, MemoryError, Watcher};
use meters::{Load, Meter, Tick, all_ticks, limits, load, memory, meter, tick, ticking, ticks};
use serde_json::json;

fn relayed(relays: u32) -> Model {
    Model::builder("Test")
        .aggregate::<Meter>(|a| a.handles::<Tick>())
        .view::<Load>(|v| v.of::<Meter>().relays(relays))
        .build()
        .unwrap()
}

fn relay(n: u32) -> Address {
    Address::relay("Load", n, "all")
}

/// The relays the key sends its changes to.
fn registered(memory: &Memory) -> Vec<i64> {
    let rows = memory.object_query(&load(), "SELECT relay FROM gesta_relays ORDER BY relay");
    let relay = |row: Vec<SqlValue>| match row.first() {
        Some(SqlValue::Integer(relay)) => *relay,
        other => panic!("relay {other:?}"),
    };
    rows.unwrap_or_default().into_iter().map(relay).collect()
}

fn watch(memory: &Memory) -> Watcher<'_> {
    memory.watch(&load(), Mode::State, None, None).unwrap()
}

/// The versions the watcher is shown until nothing is left to run, each with the state the key
/// had there.
#[track_caller]
fn versions(memory: &Memory, watcher: &mut Watcher<'_>) -> Vec<u64> {
    let mut seen = Vec::new();
    while let Some(frame) = watcher.next_frame().unwrap() {
        let Frame::State { rev, version, state, .. } = frame else { panic!("{frame:?}") };
        assert_eq!(memory.state_at(&load(), rev, version), Some(state), "at {rev}.{version}");
        seen.push(version);
    }
    seen
}

#[test]
fn only_an_active_relay_send_reports_follower_progress() {
    use gesta_host::{
        driver::Job,
        observe::{Fact, Outcome},
    };

    let memory = memory(relayed(1)).with_observations();
    let mut watcher = watch(&memory);
    assert_eq!(versions(&memory, &mut watcher), [0]);
    memory.take_observations();
    ticks(&memory, "a", &[1]);
    assert_eq!(versions(&memory, &mut watcher), [1]);
    memory.settle().unwrap();
    let observations = memory.take_observations();
    let mut sends = observations.iter().filter_map(|record| match record.fact {
        Fact::Progress { job: Job::Followers, outcome, items, .. } => Some((outcome, items)),
        _ => None,
    });
    assert_eq!(sends.next(), Some((Outcome::Succeeded, Some(1))));
    assert_eq!(sends.next(), None);
    assert!(!observations.iter().any(|record| matches!(record.fact, Fact::WatchReplay { .. })));
}

#[test]
fn a_watcher_through_a_relay_is_shown_each_state_and_resumes_at_another() {
    let memory = memory(relayed(2));
    ticks(&memory, "a", &[1]);
    memory.settle().unwrap();
    let mut first = watch(&memory);
    let mut second = watch(&memory);
    assert_eq!(registered(&memory), [0, 1], "each in turn");
    assert_eq!(versions(&memory, &mut first), [1]);
    assert_eq!(versions(&memory, &mut second), [1]);
    ticks(&memory, "a", &[2]);
    ticks(&memory, "b", &[3]);
    assert_eq!(versions(&memory, &mut first), [2, 3]);
    assert_eq!(versions(&memory, &mut second), [2, 3]);

    // Back at the other relay, with its cursor: only what it missed.
    first.reconnect().unwrap();
    assert_eq!(versions(&memory, &mut first), Vec::<u64>::new());
    first.disconnect();
    ticks(&memory, "a", &[4]);
    memory.settle().unwrap();
    first.reconnect().unwrap();
    assert_eq!(versions(&memory, &mut first), [4]);
    assert_eq!(first.cursor(), Some(Cursor::State { rev: 1, version: 4, rewrites: 0 }));
}

/// A relay writes nothing, a watch costs the key one row, and a push none.
#[test]
fn a_relay_stores_nothing_and_a_push_writes_no_row() {
    let memory = memory(relayed(1));
    let mut watcher = watch(&memory);
    assert_eq!(versions(&memory, &mut watcher), [0], "a key never written shows its first state");
    let tables = memory.tables().unwrap();
    let of = |address: &Address| tables.get(&memory.model().object_name(address)).cloned();
    assert_eq!(of(&relay(0)).unwrap_or_default().len(), 0);
    assert_eq!(of(&load()).unwrap().into_iter().collect::<Vec<_>>(), ["gesta_relays"]);

    ticks(&memory, "a", &[1]);
    assert_eq!(versions(&memory, &mut watcher), [1]);
    let changes = || memory.object_query(&load(), "SELECT total_changes()").unwrap();
    let before = changes();
    memory.evict(&load()).unwrap();
    memory.read(&load()).unwrap();
    assert_eq!(changes(), before, "a new instance tells its relays and writes nothing");
}

#[test]
fn a_relay_that_forgot_the_state_hears_the_next_change_and_serves_new_watchers() {
    let memory = memory(relayed(1));
    ticks(&memory, "a", &[1]);
    memory.settle().unwrap();
    let mut old = watch(&memory);
    assert_eq!(versions(&memory, &mut old), [1]);
    memory.evict(&relay(0)).unwrap();
    let mut new = watch(&memory);
    assert_eq!(versions(&memory, &mut new), [1], "it joined again");
    memory.evict(&relay(0)).unwrap();
    ticks(&memory, "a", &[2]);
    assert_eq!(versions(&memory, &mut old), [2]);
    assert_eq!(versions(&memory, &mut new), [2]);
}

#[test]
fn a_relay_without_sockets_leaves_at_the_next_push_and_joins_again() {
    let memory = memory(relayed(1));
    let mut watcher = watch(&memory);
    assert_eq!(versions(&memory, &mut watcher), [0]);
    watcher.disconnect();
    assert_eq!(registered(&memory), [0]);
    ticks(&memory, "a", &[1]);
    memory.settle().unwrap();
    assert_eq!(registered(&memory), Vec::<i64>::new());
    watcher.reconnect().unwrap();
    assert_eq!(registered(&memory), [0]);
    ticks(&memory, "a", &[2]);
    assert_eq!(versions(&memory, &mut watcher), [1, 2]);
}

#[test]
fn a_relay_refuses_sockets_past_its_cap_and_closes_each_at_its_age() {
    let memory = memory(relayed(2));
    let limits = Limits { watch_max_sockets: 2, ..limits() };
    memory.set_limits(limits).unwrap();
    let mut watchers: Vec<Watcher<'_>> = (0..4).map(|_| watch(&memory)).collect();
    let refused = memory.watch(&load(), Mode::State, None, None).err().unwrap();
    assert!(
        matches!(&refused, MemoryError::Host(HostError::TooManyWatchers { limit: 2, .. })),
        "{refused:?}"
    );
    assert_eq!(versions(&memory, &mut watchers[0]), [0]);
    memory.advance(limits.watch_max_age);
    memory.settle().unwrap();
    for watcher in &mut watchers {
        while watcher.next_frame().unwrap().is_some() {}
        assert_eq!(watcher.closed().map(|(code, _)| code), Some(4001));
    }
}

#[test]
fn a_watch_after_a_token_waits_at_the_key() {
    let memory = memory(relayed(2));
    let mut early = watch(&memory);
    let answer = memory.send(&meter("a"), &tick("a-1", &[7])).unwrap();
    let gesta_host::CommandResponse::Accepted { receipt } = answer else { panic!("{answer:?}") };
    let token = Token::decode(&receipt.token).unwrap();
    // The second relay joins for the token; the first holds the state from before it.
    for _ in 0..2 {
        let mut watcher = memory.watch(&load(), Mode::State, None, Some(&token)).unwrap();
        let first = watcher.next_frame().unwrap().unwrap();
        let Frame::State { state, caught_up, .. } = first else { panic!("{first:?}") };
        assert_eq!((state, caught_up), (json!([["a", 7]]), Some(true)));
    }
    assert_eq!(versions(&memory, &mut early).last(), Some(&1));
}

#[test]
fn an_events_watch_goes_to_the_key_itself() {
    let memory = memory(relayed(2));
    ticks(&memory, "a", &[1, 2]);
    memory.settle().unwrap();
    let mut watcher = memory.watch(&load(), Mode::Events, None, None).unwrap();
    let first = watcher.next_frame().unwrap().unwrap();
    assert!(matches!(&first, Frame::Events { entries } if entries.len() == 2), "{first:?}");
    assert_eq!(registered(&memory), Vec::<i64>::new());
}

/// A client: its watch, opened again whenever it fails to open or closes.
struct Client<'a> {
    memory: &'a Memory,
    watcher: Option<Watcher<'a>>,
    last: Option<u64>,
}

impl<'a> Client<'a> {
    fn new(memory: &'a Memory) -> Self {
        Self { memory, watcher: None, last: None }
    }

    /// Open the watch, or resume it, however often that takes.
    fn open(&mut self) {
        for _ in 0..5 {
            match &mut self.watcher {
                Some(watcher) => {
                    if watcher.reconnect().is_ok() {
                        return;
                    }
                }
                None => match self.memory.watch(&load(), Mode::State, None, None) {
                    Ok(watcher) => {
                        self.watcher = Some(watcher);
                        return;
                    }
                    Err(MemoryError::Host(HostError::Unreachable { .. })) => {}
                    Err(error) => panic!("{error}"),
                },
            }
        }
        panic!("the watch never opened");
    }

    #[track_caller]
    fn hear(&mut self, what: &str) {
        let watcher = self.watcher.as_mut().unwrap();
        let seen = versions(self.memory, watcher);
        assert!(seen.is_sorted_by(|a, b| a < b), "{what}: {seen:?}");
        assert!(seen.first().is_none_or(|first| self.last.is_none_or(|last| last < *first)));
        self.last = seen.last().copied().or(self.last);
    }
}

/// Three watchers over two relays, one of which comes and goes while meters tick.
fn session(memory: &Memory, what: &str) {
    let mut clients: Vec<Client<'_>> = (0..3).map(|_| Client::new(memory)).collect();
    clients.iter_mut().for_each(Client::open);
    for n in 1..=6 {
        ticks(memory, ["a", "b"][n % 2], &[n as i64]);
        memory.settle().unwrap();
        match n {
            2 => clients[0].watcher.as_mut().unwrap().disconnect(),
            4 => clients[0].open(),
            5 => memory.evict(&relay(0)).unwrap(),
            _ => {}
        }
        clients[1].hear(what);
    }
    memory.settle().unwrap();
    for (index, client) in clients.iter_mut().enumerate() {
        client.hear(what);
        assert_eq!(client.last, Some(6), "{what}: watcher {index}");
    }
    assert_eq!(memory.read(&load()).unwrap().version, 6, "{what}");
}

#[test]
fn a_crash_at_any_step_leaves_no_watcher_behind() {
    let calm = memory(relayed(2));
    session(&calm, "calm");
    let steps = calm.steps();
    assert!(steps > 40, "{steps}");
    println!("{} crashed runs over {steps} steps", 2 * steps);
    for step in 0..steps {
        for crash in [Crash::Before, Crash::After] {
            let memory = memory(relayed(2));
            memory.crash_at(step, crash);
            session(&memory, &format!("{crash:?} step {step}"));
        }
    }
}

#[test]
fn every_watcher_ends_at_the_last_state_through_faults() {
    for seed in 0..60 {
        let memory = memory(relayed(2));
        memory.set_faults(Faults { fail_delivery: 0.3, lose_ack: 0.3, overloaded: 0.2, seed });
        session(&memory, &format!("seed {seed}"));
    }
}

/// Two watchers of a relayed key while two meters tick: one drops and comes back. Under every
/// schedule each frame shows a state the key had, and both end at its last.
#[test]
fn watchers_through_relays_converge_under_every_schedule() {
    for (faults, crashes) in [(1, 0), (0, 1)] {
        let explored = Explorer::new(ticking::<1>(None, Some(1)))
            .limits(limits())
            .bounds(Bounds { deviations: 1, faults, crashes, depth: 400 }.with_env())
            .check(|memory| {
                let state = memory.read(&all_ticks()).map_err(|e| e.to_string())?;
                match state.version {
                    4 => Ok(()),
                    other => Err(format!("the key ended at {other}")),
                }
            })
            .explore(|world| {
                let first = world.watch(&all_ticks(), Mode::State).expect("watch");
                world.send(&meter("a"), &tick("a-1", &[1])).expect("tick a");
                world.watch(&all_ticks(), Mode::State).expect("watch");
                world.disconnect(first);
                world.send(&meter("b"), &tick("b-1", &[2, 3])).expect("tick b");
                world.reconnect(first).expect("reconnect");
                world.send(&meter("a"), &tick("a-2", &[4])).expect("tick a");
            })
            .unwrap();
        println!("relays, {faults} faults and {crashes} crashes: {explored}");
        assert!(explored.schedules > 20, "{explored}");
    }
}
