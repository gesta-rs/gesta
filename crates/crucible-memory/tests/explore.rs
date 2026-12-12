//! The interleaving explorer, proven on M6's mechanisms: the drain under faults, tokens, a
//! rollout that refolds archived history while commands race it, and archiving through a crash
//! at any step. Then the explorer itself: it finds an order-dependent view and replays its trace.

use crucible_core::{
    Address, Aggregate, Command, Cx, Effects, Envelope, Event, Handles, Json, Keys, Model, Policy,
    PolicyOf, SendMeta, View, ViewOf, directory::Shape,
};
use crucible_host::{CommandRequest, CommandResponse, Token};
use crucible_memory::{Bounds, Explorer, Limits, World};
use serde::{Deserialize, Serialize};
use serde_json::json;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type")]
enum Counted {
    Added { n: u64 },
}

impl Event for Counted {
    fn kind(&self) -> &'static str {
        "Added"
    }
}

#[derive(Debug, Serialize, Deserialize)]
struct Add {
    n: u64,
}

impl Command for Add {
    const NAME: &'static str = "Add";
    type Reply = Json;
    type Rejection = String;
}

struct CounterV1;

impl Aggregate for CounterV1 {
    const NAME: &'static str = "Counter";
    type State = u64;
    type Event = Counted;

    fn initial() -> u64 {
        0
    }

    fn evolve(total: &mut u64, Counted::Added { n }: &Counted) {
        *total += n;
    }
}

impl Handles<Add> for CounterV1 {
    fn decide(_: &u64, add: &Add, _: &Cx<'_>) -> Result<Vec<Counted>, String> {
        Ok(vec![Counted::Added { n: add.n }])
    }

    fn reply(total: &u64, _: &[Counted]) -> Json {
        json!(total)
    }
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
struct Tally {
    total: u64,
    adds: u32,
}

/// A new state shape, `STATE_REV` bumped: stored snapshots are refolded.
struct CounterV2;

impl Aggregate for CounterV2 {
    const NAME: &'static str = "Counter";
    const STATE_REV: u32 = 2;
    type State = Tally;
    type Event = Counted;

    fn initial() -> Tally {
        Tally::default()
    }

    fn evolve(tally: &mut Tally, Counted::Added { n }: &Counted) {
        tally.total += n;
        tally.adds += 1;
    }
}

impl Handles<Add> for CounterV2 {
    fn decide(_: &Tally, add: &Add, _: &Cx<'_>) -> Result<Vec<Counted>, String> {
        Ok(vec![Counted::Added { n: add.n }])
    }

    fn reply(tally: &Tally, _: &[Counted]) -> Json {
        json!(tally)
    }
}

/// Every counter's adds, summed.
struct SumV1;

impl View for SumV1 {
    const NAME: &'static str = "Sum";
    type State = u64;

    fn initial(_: &str) -> u64 {
        0
    }
}

impl ViewOf<CounterV1> for SumV1 {
    fn keys(_: &Envelope<Counted>) -> Keys {
        Keys::one("all")
    }

    fn evolve(sum: &mut u64, e: &Envelope<Counted>) {
        let Counted::Added { n } = e.event;
        *sum += n;
    }
}

struct SumV2;

impl View for SumV2 {
    const NAME: &'static str = "Sum";
    const REV: u32 = 2;
    type State = Tally;

    fn initial(_: &str) -> Tally {
        Tally::default()
    }
}

impl ViewOf<CounterV2> for SumV2 {
    fn keys(_: &Envelope<Counted>) -> Keys {
        Keys::one("all")
    }

    fn evolve(tally: &mut Tally, e: &Envelope<Counted>) {
        CounterV2::evolve(tally, &e.event);
    }
}

/// The order events arrive in, across every counter: depends on the schedule.
struct Trail;

impl View for Trail {
    const NAME: &'static str = "Trail";
    type State = Vec<(String, u64)>;

    fn initial(_: &str) -> Vec<(String, u64)> {
        Vec::new()
    }
}

impl ViewOf<CounterV1> for Trail {
    fn keys(_: &Envelope<Counted>) -> Keys {
        Keys::one("all")
    }

    fn evolve(trail: &mut Vec<(String, u64)>, e: &Envelope<Counted>) {
        trail.push((e.stream.id.clone(), e.seq));
    }
}

/// On `Added { n }` at counter `c{i}` with `n > 0`, adds `n - 1` to counter `c{i+1}`.
struct Relay;

impl Policy for Relay {
    const NAME: &'static str = "Relay";
}

impl PolicyOf<CounterV1> for Relay {
    fn react(e: &Envelope<Counted>, effects: &mut Effects) {
        let Counted::Added { n } = e.event;
        let next = e.stream.id.strip_prefix('c').and_then(|i| i.parse::<u32>().ok());
        if let (true, Some(i)) = (n > 0, next) {
            effects.send::<CounterV1, Add>(&format!("c{}", i + 1), Add { n: n - 1 });
        }
    }
}

const ARCHIVE: crucible_core::Binding<crucible_core::bindings::R2> =
    crucible_core::Binding::new("ARCHIVE");

fn relayed() -> Model {
    Model::builder("Test")
        .aggregate::<CounterV1>(|a| a.handles::<Add>())
        .view::<SumV1>(|v| v.of::<CounterV1>())
        .policy::<Relay>(|p| p.of::<CounterV1>().sends::<CounterV1, Add>())
        .build()
        .unwrap()
}

fn archived() -> Model {
    Model::builder("Test")
        .archive(ARCHIVE)
        .aggregate::<CounterV1>(|a| a.handles::<Add>())
        .view::<SumV1>(|v| v.of::<CounterV1>())
        .build()
        .unwrap()
}

fn archived_v2() -> Model {
    Model::builder("Test")
        .archive(ARCHIVE)
        .aggregate::<CounterV2>(|a| a.handles::<Add>())
        .view::<SumV2>(|v| v.of::<CounterV2>())
        .build()
        .unwrap()
}

fn trailed() -> Model {
    Model::builder("Test")
        .aggregate::<CounterV1>(|a| a.handles::<Add>())
        .view::<Trail>(|v| v.of::<CounterV1>())
        .build()
        .unwrap()
}

fn add(command_id: &str, n: u64) -> CommandRequest {
    CommandRequest {
        command: "Add".into(),
        payload: json!({ "n": n }),
        meta: SendMeta {
            command_id: command_id.into(),
            correlation_id: command_id.into(),
            ..SendMeta::default()
        },
    }
}

fn counter(id: &str) -> Address {
    Address::aggregate("Counter", id)
}

fn sum() -> Address {
    Address::view("Sum", "all")
}

/// The token of an accepted command.
fn token(response: &CommandResponse) -> Token {
    match response {
        CommandResponse::Accepted { receipt } => Token::decode(&receipt.token).unwrap(),
        other => panic!("not accepted: {other:?}"),
    }
}

/// Segments of five rows, two rows kept locally, retries without end: twelve events seal two
/// segments.
/// One directory node: these scenarios are not about the directory, and a merge view's first run
/// walks it.
const ROOT_ONLY: Shape = Shape { depth: 0, leaf: 256 };

fn root_only() -> Limits {
    Limits { directory: ROOT_ONLY, ..Limits::default() }
}

fn small_segments() -> Limits {
    Limits {
        archive_keep: 2,
        segment_rows: 5,
        max_attempts: 1_000,
        directory: ROOT_ONLY,
        ..Limits::default()
    }
}

/// Two chains of relayed adds (1 → 0 from `c1` and from `c5`), then a read of the sum after the
/// second command's token.
fn relay_scenario(world: &World<'_>) {
    world.send(&counter("c1"), &add("a", 1)).unwrap();
    let second = world.send(&counter("c5"), &add("b", 1)).unwrap();
    let read = world.read_after(&sum(), &token(&second)).unwrap();
    assert!(read.caught_up, "a read after a token caught up");
    // The second command's add is in; the first's chain may still be on its way.
    assert!(read.snapshot.state.as_u64().unwrap() >= 1, "{read:?}");
}

/// Crashes are left to the searches below, whose deliveries carry them too: here they multiply
/// the schedules tenfold (`EXPLORE_CRASHES=1` puts them back).
#[test]
fn deliveries_converge_under_every_schedule_with_faults() {
    let explored = Explorer::new(relayed())
        .limits(root_only())
        .bounds(Bounds { deviations: 1, faults: 1, crashes: 0, depth: 300 })
        .check(|memory| {
            let total = memory.read(&sum()).map_err(|e| e.to_string())?;
            // 1 + 0 from c1, 1 + 0 from c5: four adds applied once each.
            if total.state != json!(2) || total.version != 4 {
                return Err(format!("the sum is {total:?}"));
            }
            Ok(())
        })
        .explore(relay_scenario)
        .unwrap();
    println!("relay: {explored}");
    assert!(explored.schedules > 100, "{explored}");
    assert!(explored.pruned > 0, "sleep sets pruned nothing: {explored}");
}

#[test]
fn a_rollout_refolds_archived_history_while_commands_race_it() {
    let explored = Explorer::new(archived())
        .limits(Limits { refold_pages: 1, ..small_segments() })
        .bounds(Bounds { deviations: 1, faults: 0, crashes: 1, depth: 400 })
        .check(|memory| {
            let tally = json!({ "total": 91, "adds": 13 });
            let counter = memory.read(&counter("c")).map_err(|e| e.to_string())?;
            let total = memory.read(&sum()).map_err(|e| e.to_string())?;
            if counter.state != tally || total.state != tally {
                return Err(format!("counter {counter:?}, sum {total:?}"));
            }
            Ok(())
        })
        .explore(|world| {
            // History, archived, before the schedule starts: 12 adds, two segments sealed.
            let memory = world.memory();
            for n in 1..=12 {
                memory.send(&counter("c"), &add(&n.to_string(), n)).unwrap();
            }
            memory.settle().unwrap();
            assert_eq!(memory.segments(&counter("c")).unwrap().len(), 2);
            world.rollout(archived_v2());
            // Refused while the counter refolds, and retried: the client waits it out.
            let added = world.send(&counter("c"), &add("13", 13)).unwrap();
            let read = world.read_after(&sum(), &token(&added)).unwrap();
            assert!(read.caught_up);
        })
        .unwrap();
    println!("rollout: {explored}");
    assert!(explored.schedules > 50, "{explored}");
}

#[test]
fn archiving_converges_through_a_fault_or_a_crash_at_any_step() {
    let explored = Explorer::new(archived())
        .limits(small_segments())
        .bounds(Bounds { deviations: 1, faults: 0, crashes: 1, depth: 600 })
        .check(|memory| {
            // Two segments each for the counter and the sum, and nothing stray.
            let keys = memory.archive_keys();
            if keys.len() != 4 {
                return Err(format!("archive keys {keys:?}"));
            }
            Ok(())
        })
        .explore(|world| {
            for n in 1..=12 {
                world.send(&counter("c"), &add(&n.to_string(), n)).unwrap();
            }
        })
        .unwrap();
    println!("archive: {explored}");
    assert!(explored.schedules > 100, "{explored}");
}

#[test]
fn the_explorer_finds_an_order_dependent_view_and_replays_its_trace() {
    let explorer = Explorer::new(trailed()).limits(root_only()).bounds(Bounds {
        deviations: 1,
        faults: 0,
        crashes: 0,
        depth: 100,
    });
    let scenario = |world: &World<'_>| {
        world.send(&counter("a"), &add("a", 1)).unwrap();
        world.send(&counter("b"), &add("b", 1)).unwrap();
    };
    let failure = explorer.explore(scenario).unwrap_err();
    assert!(failure.message.contains("did not converge"), "{failure}");
    assert!(failure.message.contains("Trail"), "{failure}");
    // One deviation is enough, and the trace names it.
    assert_eq!(failure.trace.split(',').count(), 1, "{failure}");
    println!("{failure}");
    let replayed = explorer.replay(&failure.trace, scenario).unwrap_err();
    assert_eq!(replayed.message, failure.message);
    assert_eq!(replayed.log, failure.log);
    // The default schedule replays cleanly.
    explorer.replay("", scenario).unwrap();
}

#[test]
fn random_walks_find_what_the_search_bounds_miss_and_shrink_it() {
    let scenario = |world: &World<'_>| {
        world.send(&counter("a"), &add("a", 1)).unwrap();
        world.send(&counter("b"), &add("b", 1)).unwrap();
    };
    // No deviations searched: only the default schedule, which passes.
    let none = Bounds { deviations: 0, faults: 0, crashes: 0, depth: 100 };
    let wide = Bounds { deviations: 4, faults: 2, crashes: 2, depth: 100 };
    let failure = Explorer::new(trailed())
        .limits(root_only())
        .bounds(none)
        .walks(200, wide)
        .seed(7)
        .explore(scenario)
        .unwrap_err();
    assert!(failure.message.contains("did not converge"), "{failure}");
    assert!(failure.explored.walks > 0, "{failure}");
    // Shrunk to the one deviation that matters.
    assert_eq!(failure.trace.split(',').count(), 1, "{failure}");

    // Walks of a correct scenario pass, faults and crashes included.
    let explored = Explorer::new(relayed())
        .limits(root_only())
        .bounds(none)
        .walks(40, Bounds { deviations: 3, faults: 2, crashes: 2, depth: 300 })
        .seed(11)
        .explore(relay_scenario)
        .unwrap();
    assert_eq!(explored.walks, 40, "{explored}");
}
