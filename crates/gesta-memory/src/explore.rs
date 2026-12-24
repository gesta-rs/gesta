//! The interleaving explorer: a scenario run under every schedule within bounds.
//!
//! [`Memory`] cuts each alarm into steps: one lane delivered ([`Step::Deliver`]), one
//! transaction or archive call of a background job ([`Step::Background`]), one object moving to
//! a new build ([`Step::Upgrade`]), and the scenario's own next action ([`Step::Client`]). The
//! explorer picks the next step at every point, and any step may carry a [`Fault`].
//!
//! The scenario is a closure, run from scratch for each schedule, as loom does: `Memory` is
//! deterministic, so a schedule is the list of choices that drove it. The search is a bounded
//! depth-first search over those choices, with sleep sets (steps touching disjoint objects
//! commute, so one order of them is explored), iterative deepening (the first failure reported
//! has the fewest deviations, faults and crashes), and optional seeded random walks whose
//! failures are shrunk.
//!
//! Every schedule is checked: it settles within [`Bounds::depth`] steps; every view applies
//! each source's events once and in order; its [`Memory::fingerprint`] equals the default
//! schedule's (convergence); and the scenario's own checks ([`Explorer::check`]) hold. Its
//! invariants ([`Explorer::invariant`]) hold after every step, and so do the watchers' checks
//! ([`World::watch`]): every state frame equals the key's state at its point, and a watcher's
//! events are exactly the stored log, with no gap or repeat. Once settled, every connected
//! watcher holds the key's current point. A failure prints a trace, which
//! [`Explorer::replay`] runs again exactly, and the steps it took.
//!
//! `EXPLORE_DEVIATIONS`, `EXPLORE_FAULTS`, `EXPLORE_CRASHES`, `EXPLORE_DEPTH`, `EXPLORE_WALKS`
//! and `EXPLORE_SEED` override the bounds a test sets, to search wider than `cargo test` does.

use std::{
    any::Any,
    cell::RefCell,
    collections::BTreeMap,
    fmt,
    panic::{AssertUnwindSafe, catch_unwind, resume_unwind},
    sync::Arc,
    time::{Duration, Instant},
};

use gesta_core::{Address, DELETE_REWRITE, Json, Millis, Model, SendMeta, StreamId};
use gesta_host::{
    CommandRequest, CommandResponse, Compacted, DecideRequest, HostError, Limits, ReadAfter,
    RewriteRequest, RewriteResponse, RunStatus, SealKeys, Snapshot, Token, reveal::Answer,
    watch::Mode as WatchMode,
};

use crate::{Memory, WatchId};

/// One thing that can happen next.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Step {
    /// The scenario's next action (a command, a read, a rollout), in script order.
    Client,
    /// One lane of `from`'s outbox: planned, delivered to `to`, completed.
    Deliver { from: String, to: String },
    /// One transaction or archive call of `object`'s background `job` (`refold`, `archive`), or
    /// one step of its local lane `job` (`~timer:{key}`, `~local`).
    Background { object: String, job: String },
    /// `object` moves to the build being rolled out.
    Upgrade { object: String },
    /// Time moves to the earliest pending timer, `object`'s `lane`, which fires: as if every
    /// delivery still in flight were slower than it.
    Fire { object: String, lane: String },
}

impl Step {
    /// The object whose turn it is (the sender of a delivery).
    fn object(&self) -> &str {
        match self {
            Self::Client => "",
            Self::Deliver { from, .. } => from,
            Self::Background { object, .. }
            | Self::Upgrade { object }
            | Self::Fire { object, .. } => object,
        }
    }

    /// The faults this step can carry.
    fn faults(&self) -> &'static [Fault] {
        match self {
            Self::Deliver { .. } => &[Fault::Fail, Fault::LostAck, Fault::CrashAfter],
            Self::Background { job, .. } if job == "follow" => {
                &[Fault::Fail, Fault::LostAck, Fault::CrashBefore, Fault::CrashAfter]
            }
            Self::Background { .. } => &[Fault::CrashBefore, Fault::CrashAfter],
            Self::Client | Self::Upgrade { .. } | Self::Fire { .. } => &[],
        }
    }

    /// Whether the two steps commute: they touch disjoint objects. A client action may touch
    /// anything, moving the clock changes what every object may do, and a decision's step
    /// (`decide`, `ask`) or a push to followers (`follow`) calls an object other than its own.
    fn independent(&self, other: &Self) -> bool {
        let touches = |step: &Self| -> Option<Vec<String>> {
            match step {
                Self::Client | Self::Fire { .. } => None,
                Self::Background { job, .. }
                    if ["decide", "ask", "follow"].contains(&job.as_str()) =>
                {
                    None
                }
                Self::Deliver { from, to } => Some(vec![from.clone(), to.clone()]),
                Self::Background { object, .. } | Self::Upgrade { object } => {
                    Some(vec![object.clone()])
                }
            }
        };
        match (touches(self), touches(other)) {
            (Some(mine), Some(theirs)) => mine.iter().all(|name| !theirs.contains(name)),
            _ => false,
        }
    }
}

impl fmt::Display for Step {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Client => f.write_str("client"),
            Self::Deliver { from, to } => write!(f, "deliver {from} -> {to}"),
            Self::Background { object, job } => write!(f, "{job} {object}"),
            Self::Upgrade { object } => write!(f, "upgrade {object}"),
            Self::Fire { object, lane } => write!(f, "fire {lane} of {object} early"),
        }
    }
}

/// What can go wrong with a step.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Fault {
    /// The delivery fails before the receiver sees it.
    Fail,
    /// The receiver commits, and the sender never hears back.
    LostAck,
    /// The isolate dies before the step: memory dropped, storage kept.
    CrashBefore,
    /// The step takes effect, then the isolate dies before anything learns of it.
    CrashAfter,
}

impl Fault {
    /// Crashes count against [`Bounds::crashes`], other faults against [`Bounds::faults`].
    pub fn is_crash(self) -> bool {
        matches!(self, Self::CrashBefore | Self::CrashAfter)
    }
}

impl fmt::Display for Fault {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Fail => "fails",
            Self::LostAck => "loses its ack",
            Self::CrashBefore => "crashes before",
            Self::CrashAfter => "crashes after",
        })
    }
}

/// How far a search goes. Each schedule may deviate from the default order (client actions
/// first, then the step due longest, then by object name) at `deviations` points, carry
/// `faults` delivery faults and `crashes` crashes, and must settle within `depth` steps.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Bounds {
    pub deviations: usize,
    pub faults: usize,
    pub crashes: usize,
    pub depth: usize,
}

impl Default for Bounds {
    fn default() -> Self {
        Self { deviations: 2, faults: 1, crashes: 1, depth: 500 }
    }
}

fn knob(name: &str) -> Option<usize> {
    std::env::var(name).ok()?.trim().parse().ok()
}

impl Bounds {
    /// These bounds, overridden by any `EXPLORE_*` variable set.
    pub fn with_env(self) -> Self {
        Self {
            deviations: knob("EXPLORE_DEVIATIONS").unwrap_or(self.deviations),
            faults: knob("EXPLORE_FAULTS").unwrap_or(self.faults),
            crashes: knob("EXPLORE_CRASHES").unwrap_or(self.crashes),
            depth: knob("EXPLORE_DEPTH").unwrap_or(self.depth),
        }
    }

    /// Iterative deepening's level `level`: each budget capped at it.
    fn level(self, level: usize) -> Self {
        Self {
            deviations: self.deviations.min(level),
            faults: self.faults.min(level),
            crashes: self.crashes.min(level),
            depth: self.depth,
        }
    }
}

/// One option at a choice point: a step, and the fault it carries.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Opt {
    step: Step,
    fault: Option<Fault>,
}

impl fmt::Display for Opt {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.fault {
            Some(fault) => write!(f, "{} ({fault})", self.step),
            None => write!(f, "{}", self.step),
        }
    }
}

/// The options at a point, default first: each step without a fault (the client, then by the
/// time each fell due, then by object), then each step with each fault it can carry.
fn options(client: bool, mut enabled: Vec<(Step, Millis)>) -> Vec<Opt> {
    enabled.sort_by(|(a, a_at), (b, b_at)| {
        a_at.cmp(b_at).then_with(|| a.object().cmp(b.object())).then_with(|| a.cmp(b))
    });
    let mut steps = Vec::with_capacity(enabled.len() + 1);
    if client {
        steps.push(Step::Client);
    }
    steps.extend(enabled.into_iter().map(|(step, _)| step));
    let mut options: Vec<Opt> =
        steps.iter().map(|step| Opt { step: step.clone(), fault: None }).collect();
    for step in &steps {
        for fault in step.faults() {
            options.push(Opt { step: step.clone(), fault: Some(*fault) });
        }
    }
    options
}

/// Budget spent so far on one schedule.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct Used {
    deviations: usize,
    faults: usize,
    crashes: usize,
}

impl Used {
    /// After taking option `index` of `options`.
    fn after(self, options: &[Opt], index: usize) -> Self {
        let mut used = self;
        let (Some(default), Some(option)) = (options.first(), options.get(index)) else {
            return used;
        };
        if option.step != default.step {
            used.deviations += 1;
        }
        match option.fault {
            Some(fault) if fault.is_crash() => used.crashes += 1,
            Some(_) => used.faults += 1,
            None => {}
        }
        used
    }

    fn within(self, bounds: Bounds) -> bool {
        self.deviations <= bounds.deviations
            && self.faults <= bounds.faults
            && self.crashes <= bounds.crashes
    }
}

/// A choice point on the depth-first search's current path.
struct Node {
    options: Vec<Opt>,
    /// Options asleep on entry: equivalent orders were explored already.
    sleep: Vec<Opt>,
    /// Options explored here so far.
    done: Vec<Opt>,
    chosen: usize,
    /// Budget spent before this point.
    used: Used,
}

impl Node {
    /// The next option to explore here, if any is awake, unexplored and within `bounds`.
    fn next(&self, bounds: Bounds) -> Option<usize> {
        (0..self.options.len()).find(|&index| {
            self.options.get(index).is_some_and(|option| {
                !self.sleep.contains(option)
                    && !self.done.contains(option)
                    && self.used.after(&self.options, index).within(bounds)
            })
        })
    }
}

/// Move the search to its next schedule: the deepest point with an option left. False when the
/// search is exhausted.
fn backtrack(stack: &mut Vec<Node>, bounds: Bounds) -> bool {
    while let Some(node) = stack.last_mut() {
        if let Some(chosen) = node.options.get(node.chosen).cloned() {
            node.done.push(chosen);
        }
        if let Some(next) = node.next(bounds) {
            node.chosen = next;
            return true;
        }
        stack.pop();
    }
    false
}

/// How a run picks at each point.
enum Mode {
    /// The search's current path, extended by the first awake option.
    Search(Vec<Node>),
    /// Given choices by point; the default everywhere else.
    Fixed(BTreeMap<usize, usize>),
    /// Random, seeded: a deviation or a fault now and then.
    Walk(u64),
}

/// SplitMix64.
fn next_random(state: &mut u64) -> u64 {
    *state = state.wrapping_add(0x9E37_79B9_7F4A_7C15);
    let mut z = *state;
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}

/// Why a run stopped before its end.
enum Stop {
    /// Every option was asleep: an equivalent schedule was explored.
    Pruned,
    Failed(String),
}

/// Unwinds out of the scenario when a run stops early; the reason is in [`Run::stop`].
struct Abort;

/// One schedule's state.
struct Run {
    mode: Mode,
    bounds: Bounds,
    /// Choice points so far (points with more than one option): a trace's positions.
    point: usize,
    /// Steps taken so far.
    steps: usize,
    used: Used,
    /// Options asleep now ([`Mode::Search`] only).
    sleep: Vec<Opt>,
    /// The choices that were not the default, by point: the trace.
    choices: Vec<(usize, usize)>,
    log: Vec<String>,
    stop: Option<Stop>,
}

impl Run {
    fn new(mode: Mode, bounds: Bounds) -> Self {
        Self {
            mode,
            bounds,
            point: 0,
            steps: 0,
            used: Used::default(),
            sleep: Vec::new(),
            choices: Vec::new(),
            log: Vec::new(),
            stop: None,
        }
    }

    fn trace(&self) -> String {
        let choices: Vec<String> =
            self.choices.iter().map(|(point, index)| format!("{point}:{index}")).collect();
        choices.join(",")
    }

    /// Pick one of `options`.
    fn choose(&mut self, options: &[Opt]) -> Result<usize, Stop> {
        if self.steps >= self.bounds.depth {
            return Err(Stop::Failed(format!(
                "did not settle within {} steps (a merge or a pass waiting forever?)",
                self.bounds.depth
            )));
        }
        let index = if options.len() < 2 {
            if options.first().is_some_and(|option| self.sleep.contains(option)) {
                return Err(Stop::Pruned);
            }
            self.advance_sleep(options, 0, &[]);
            0
        } else {
            let point = self.point;
            self.point += 1;
            let index = match &mut self.mode {
                Mode::Search(stack) => {
                    let (index, done) = match stack.get(point) {
                        Some(node) => {
                            if node.options != options {
                                return Err(Stop::Failed(format!(
                                    "the scenario is not deterministic: point {point} offered \
                                     different steps when run again"
                                )));
                            }
                            (node.chosen, node.done.clone())
                        }
                        None => {
                            let mut node = Node {
                                options: options.to_vec(),
                                sleep: self.sleep.clone(),
                                done: Vec::new(),
                                chosen: 0,
                                used: self.used,
                            };
                            let Some(index) = node.next(self.bounds) else {
                                return Err(Stop::Pruned);
                            };
                            node.chosen = index;
                            stack.push(node);
                            (index, Vec::new())
                        }
                    };
                    self.advance_sleep(options, index, &done);
                    index
                }
                Mode::Fixed(choices) => {
                    choices.get(&point).copied().filter(|&index| index < options.len()).unwrap_or(0)
                }
                Mode::Walk(state) => {
                    let roll = next_random(state) % 100;
                    let used = self.used;
                    let bounds = self.bounds;
                    let candidates: Vec<usize> = (1..options.len())
                        .filter(|&index| {
                            let fault = options.get(index).and_then(|option| option.fault);
                            let wanted = if roll < 6 { fault.is_some() } else { fault.is_none() };
                            wanted && used.after(options, index).within(bounds)
                        })
                        .collect();
                    if roll < 20 && !candidates.is_empty() {
                        let pick = next_random(state) as usize % candidates.len();
                        candidates.get(pick).copied().unwrap_or(0)
                    } else {
                        0
                    }
                }
            };
            if index != 0 {
                self.choices.push((point, index));
            }
            index
        };
        self.used = self.used.after(options, index);
        self.steps += 1;
        Ok(index)
    }

    /// The sleep set after taking `options[index]` at a point where `done` were explored: what
    /// slept or was explored, and commutes with the step taken.
    fn advance_sleep(&mut self, options: &[Opt], index: usize, done: &[Opt]) {
        if !matches!(self.mode, Mode::Search(_)) {
            return;
        }
        let Some(taken) = options.get(index) else { return };
        let mut sleep: Vec<Opt> = Vec::new();
        for option in self.sleep.iter().chain(done) {
            if option.step.independent(&taken.step) && !sleep.contains(option) {
                sleep.push(option.clone());
            }
        }
        self.sleep = sleep;
    }
}

/// What the scenario runs against: each call is the client's next action, taken when the
/// explorer schedules it. Calls that must wait (a read after a token, a command refused while
/// an object refolds) let other steps run until they can go on.
pub struct World<'a> {
    memory: &'a Memory,
    run: &'a RefCell<Run>,
    invariants: &'a [Check],
}

/// What one scheduling decision did.
enum Next {
    /// The client's turn.
    Client,
    /// A step was taken, or the clock moved.
    Stepped,
    /// Nothing is left to do.
    Quiet,
}

impl World<'_> {
    /// The memory itself, for setup that is not part of the schedule (limits, history settled
    /// with [`Memory::settle`]).
    pub fn memory(&self) -> &Memory {
        self.memory
    }

    fn abort(&self, stop: Stop) -> ! {
        self.run.borrow_mut().stop = Some(stop);
        resume_unwind(Box::new(Abort))
    }

    fn log(&self, line: String) {
        let mut run = self.run.borrow_mut();
        let steps = run.steps;
        run.log.push(format!("{steps:>5}  {line}"));
    }

    /// Make one scheduling decision, the client's turn among the options if `client`.
    fn next(&self, client: bool) -> Next {
        let enabled = match self.memory.enabled() {
            Ok(enabled) => enabled,
            Err(error) => self.abort(Stop::Failed(format!("listing the steps: {error}"))),
        };
        if enabled.is_empty() && !client {
            let before = self.memory.now();
            return match self.memory.wait() {
                Ok(true) => {
                    self.log(format!("clock +{} ms", self.memory.now().saturating_sub(before)));
                    Next::Stepped
                }
                Ok(false) => Next::Quiet,
                Err(error) => self.abort(Stop::Failed(format!("moving the clock: {error}"))),
            };
        }
        let options = options(client, enabled);
        let chosen = self.run.borrow_mut().choose(&options);
        let option = match chosen.map(|index| options.get(index)) {
            Ok(Some(option)) => option,
            Ok(None) => return Next::Quiet,
            Err(stop) => self.abort(stop),
        };
        if option.step == Step::Client {
            return Next::Client;
        }
        self.log(option.to_string());
        if let Err(error) = self.memory.take(&option.step, option.fault) {
            self.abort(Stop::Failed(format!("{option} failed: {error}")));
        }
        match self.memory.watch_violations(false) {
            Ok(violations) if violations.is_empty() => {}
            Ok(violations) => {
                self.abort(Stop::Failed(format!("after {option}: {}", violations.join("; "))))
            }
            Err(error) => {
                self.abort(Stop::Failed(format!("after {option}, reading watches: {error}")))
            }
        }
        for invariant in self.invariants {
            if let Err(message) = invariant(self.memory) {
                self.abort(Stop::Failed(format!("after {option}: {message}")));
            }
        }
        Next::Stepped
    }

    /// Run steps until the explorer gives the client its turn.
    fn turn(&self, action: &str) {
        loop {
            match self.next(true) {
                Next::Client | Next::Quiet => break,
                Next::Stepped => {}
            }
        }
        self.log(format!("client {action}"));
    }

    /// Run steps until nothing is left to do, then read every object (as clients eventually
    /// do), which starts any refold a new build still owes, and run those too.
    fn finish(&self) {
        loop {
            while !matches!(self.next(false), Next::Quiet) {}
            match self.memory.touch_all() {
                Ok(true) => self.log("client reads every object, starting refolds".to_string()),
                Ok(false) => return,
                Err(error) => self.abort(Stop::Failed(format!("reading every object: {error}"))),
            }
        }
    }

    /// The client's action `act`, retried (as a client honouring `Retry-After` does) while it
    /// is refused because an object refolds, rewrites, is full or is held by a decision, as
    /// long as other steps can run.
    fn act<T>(&self, action: &str, act: impl Fn() -> Result<T, HostError>) -> Result<T, HostError> {
        self.act_while(action, |_| false, act)
    }

    /// [`World::act`], also retrying while `more` says so.
    fn act_while<T>(
        &self,
        action: &str,
        more: impl Fn(&HostError) -> bool,
        act: impl Fn() -> Result<T, HostError>,
    ) -> Result<T, HostError> {
        loop {
            self.turn(action);
            match act() {
                Err(
                    error @ (HostError::Refolding { .. }
                    | HostError::Rewriting { .. }
                    | HostError::StorageFull { .. }
                    | HostError::Held { .. }
                    | HostError::Contended { .. }
                    | HostError::Pending { .. }),
                ) if (!matches!(error, HostError::Pending { .. }) || more(&error))
                    && !matches!(self.next(false), Next::Quiet) => {}
                result => return result,
            }
        }
    }

    fn name(&self, target: &Address) -> String {
        self.memory.model().object_name(target)
    }

    /// Watch `target` from its start, as a client does: memory holds the watcher, the
    /// explorer checks what it receives after every step, and [`Memory::watched`] shows it.
    pub fn watch(&self, target: &Address, mode: WatchMode) -> Result<WatchId, HostError> {
        self.act("watch", || self.memory.hold_watch(target, mode))
    }

    /// Drop a watcher's connection, as a lost network does.
    pub fn disconnect(&self, watch: WatchId) {
        self.turn("disconnect");
        self.memory.drop_held(watch);
    }

    /// Open a dropped watcher's socket again, from its cursor.
    pub fn reconnect(&self, watch: WatchId) -> Result<(), HostError> {
        self.act("reconnect", || self.memory.reconnect_held(watch))
    }

    /// Send a command through the front door.
    pub fn send(
        &self,
        target: &Address,
        request: &CommandRequest,
    ) -> Result<CommandResponse, HostError> {
        let request = self.memory.admit_command(request)?;
        let action = format!("sends {} to {}", request.command, self.name(target));
        // A command that seals under named subjects fetches their keys first, as a Worker does
        // before the transaction: a step of its own, so anything may happen in between.
        let named = gesta_host::ingress::plan(&request.payload, usize::MAX)
            .is_ok_and(|plan| plan.named().next().is_some());
        let keys = if named { Some(self.fetch_keys(target, &request.payload)?) } else { None };
        self.act(&action, || self.memory.send_admitted(target, &request, keys.as_ref()))
    }

    /// The first half of a command that seals under named subjects: fetch their keys, as a
    /// Worker does before the transaction ([`Memory::fetch_keys`]).
    pub fn fetch_keys(&self, target: &Address, payload: &Json) -> Result<SealKeys, HostError> {
        let action = format!("fetches the keys a command to {} seals under", self.name(target));
        self.act(&action, || self.memory.fetch_keys(target, payload))
    }

    /// The second half: commit the command with the keys [`World::fetch_keys`] returned.
    pub fn send_with_keys(
        &self,
        target: &Address,
        request: &CommandRequest,
        keys: &SealKeys,
    ) -> Result<CommandResponse, HostError> {
        let request = self.memory.admit_command(request)?;
        let action = format!("sends {} to {}", request.command, self.name(target));
        self.act(&action, || self.memory.send_admitted(target, &request, Some(keys)))
    }

    /// Send a decision until it is answered, as a client honouring `Retry-After` does: each
    /// request is a [`World::decide_once`], and a request answered [`HostError::Pending`] is
    /// sent again once other steps have run. Answers the receipt or the rejection.
    pub fn decide(&self, request: &DecideRequest) -> Result<CommandResponse, HostError> {
        let request = self.memory.admit_decision(request)?;
        let action = format!("decides {} ({})", request.decision, request.meta.command_id);
        self.act_while(&action, |_| true, || self.memory.decide_admitted(&request, true))
    }

    /// Send a decision once: read every participant, then decide and hold at the primary, as
    /// one client action. Each later call (a prepare, the commit or abort) is a step of the
    /// primary's `decide` job, so a request that holds answers [`HostError::Pending`], and a
    /// resend answers the receipt once the attempt has committed. Retried only while an
    /// instance is held.
    pub fn decide_once(&self, request: &DecideRequest) -> Result<CommandResponse, HostError> {
        let request = self.memory.admit_decision(request)?;
        let action = format!("decides {} once ({})", request.decision, request.meta.command_id);
        self.act(&action, || self.memory.decide_admitted(&request, true))
    }

    /// Forget named subject `subject` ([`Memory::forget`]).
    pub fn forget(&self, subject: &str) -> Result<(), HostError> {
        self.act(&format!("forgets {subject}"), || self.memory.forget(subject))
    }

    /// What sealed values hold ([`Memory::reveal`]).
    pub fn reveal(&self, sealed: &[Json]) -> Result<Vec<Answer>, HostError> {
        self.act(&format!("reveals {} sealed values", sealed.len()), || self.memory.reveal(sealed))
    }

    /// Append already-decided events ([`Memory::record`]).
    pub fn record(
        &self,
        stream: &StreamId,
        events: &[Json],
        meta: &SendMeta,
    ) -> Result<CommandResponse, HostError> {
        let meta = self.memory.admit_record(meta)?;
        let action = format!("records {} events on {stream}", events.len());
        self.act(&action, || self.memory.record(stream, events, &meta))
    }

    /// Read an object's state now.
    pub fn read(&self, target: &Address) -> Result<Snapshot, HostError> {
        let action = format!("reads {}", self.name(target));
        self.act(&action, || self.memory.read(target))
    }

    /// Read a view key after `token`: the client waits, and other steps run, until the key has
    /// applied what the token says it was sent. A key that can never catch up fails the
    /// schedule, unless something was dead-lettered or the token overflowed.
    pub fn read_after(&self, target: &Address, token: &Token) -> Result<ReadAfter, HostError> {
        let token = self.memory.verify_token(token)?;
        let name = self.name(target);
        while !token.overflowed() && !self.memory.caught_up(target, &token)? {
            if matches!(self.next(false), Next::Quiet) {
                if self.memory.dead_letter_count()? == 0 {
                    self.abort(Stop::Failed(format!(
                        "a read of {name} after a token never caught up, and nothing was \
                         dead-lettered"
                    )));
                }
                break;
            }
        }
        let action = format!("reads {name} after a token");
        let snapshot = self.act(&action, || self.memory.read_asking(target, &token))?;
        let caught_up = self.memory.caught_up(target, &token)?;
        Ok(ReadAfter { snapshot, caught_up })
    }

    /// Start rolling out `model`: new objects run it at once, and each existing object moves to
    /// it at its own [`Step::Upgrade`], so old and new builds run side by side in between.
    /// Roll back by rolling out the old model again.
    pub fn rollout(&self, model: Model) {
        self.turn("rolls out a new build");
        self.memory.begin_rollout(Arc::new(model));
    }

    /// Rewrite `target`'s history, as a client does ([`Memory::rewrite`]): a short history is
    /// rewritten within the request, a longer one by background steps.
    pub fn rewrite(
        &self,
        target: &Address,
        request: &RewriteRequest,
    ) -> Result<RewriteResponse, HostError> {
        let action = format!("rewrites {} ({} {})", self.name(target), request.rewrite, request.id);
        self.act(&action, || self.memory.rewrite(target, request))
    }

    /// Delete `target` ([`DELETE_REWRITE`]) under rewrite id `id`, as a client does: as
    /// [`World::rewrite`] rewrites it.
    pub fn delete(&self, target: &Address, id: &str) -> Result<RewriteResponse, HostError> {
        let request =
            RewriteRequest { rewrite: DELETE_REWRITE.into(), input: Json::Null, id: id.into() };
        self.act(&format!("deletes {} ({id})", self.name(target)), || {
            self.memory.rewrite(target, &request)
        })
    }

    /// Compact `target`, as a client does ([`Memory::compact`]): the roll-up at once, the removal
    /// by background steps.
    pub fn compact(&self, target: &Address) -> Result<Compacted, HostError> {
        self.act(&format!("compacts {}", self.name(target)), || self.memory.compact(target))
    }

    /// Start the backfill run of `target`, as the admin route does ([`Memory::backfill`]).
    pub fn backfill(&self, target: &str) -> Result<RunStatus, HostError> {
        self.act(&format!("starts the backfill of {target}"), || self.memory.backfill(target))
    }

    /// Start rewrite run `run` of `rewrite` with `input`, as the admin route does
    /// ([`Memory::rewrite_run`]).
    pub fn run_rewrite(
        &self,
        rewrite: &str,
        run: &str,
        input: &Json,
    ) -> Result<RunStatus, HostError> {
        self.act(&format!("starts rewrite run {rewrite}.{run}"), || {
            self.memory.rewrite_run(rewrite, run, input)
        })
    }

    /// Begin closing a completed rewrite run ([`Memory::close_rewrite_run`]).
    pub fn close_rewrite_run(&self, rewrite: &str, run: &str) -> Result<RunStatus, HostError> {
        self.act(&format!("closes rewrite run {rewrite}.{run}"), || {
            self.memory.close_rewrite_run(rewrite, run)
        })
    }

    /// Wait until the rollout has finished: other steps run, every object's
    /// [`Step::Upgrade`] among them, until each runs the build last rolled out.
    pub fn rolled_out(&self) {
        while !self.memory.rolled_out() {
            if matches!(self.next(false), Next::Quiet) {
                self.abort(Stop::Failed("the rollout never finished".into()));
            }
        }
    }

    /// Move the clock forward.
    pub fn advance(&self, millis: Millis) {
        self.turn(&format!("waits {millis} ms"));
        self.memory.advance(millis);
    }
}

/// A check run at the end of every schedule, or after every step.
type Check = Box<dyn Fn(&Memory) -> Result<(), String>>;
/// What convergence compares.
type Fingerprint = Box<dyn Fn(&Memory) -> Result<Json, String>>;

/// What a search covered.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Explored {
    /// Schedules run to the end and checked.
    pub schedules: usize,
    /// Schedules cut short as equivalent to one explored (sleep sets).
    pub pruned: usize,
    /// Random walks run.
    pub walks: usize,
    /// Steps in the longest schedule.
    pub longest: usize,
    pub elapsed: Duration,
}

impl fmt::Display for Explored {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{} schedules ({} pruned, {} walks), up to {} steps, in {:.2?}",
            self.schedules, self.pruned, self.walks, self.longest, self.elapsed
        )
    }
}

/// A schedule that broke a check.
pub struct Failure {
    pub message: String,
    /// The choices that were not the default, as `point:option`, for [`Explorer::replay`].
    pub trace: String,
    /// The steps the schedule took.
    pub log: Vec<String>,
    /// Schedules explored before this one.
    pub explored: Explored,
}

/// Log lines a failure prints (the last ones).
const LOG_LINES: usize = 400;

impl fmt::Display for Failure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        writeln!(f, "{}", self.message)?;
        writeln!(f, "after {}", self.explored)?;
        writeln!(f, "replay with Explorer::replay({:?}, ..)", self.trace)?;
        writeln!(f, "steps:")?;
        let skip = self.log.len().saturating_sub(LOG_LINES);
        if skip > 0 {
            writeln!(f, "  ... {skip} steps before")?;
        }
        for line in self.log.iter().skip(skip) {
            writeln!(f, "{line}")?;
        }
        Ok(())
    }
}

impl fmt::Debug for Failure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self, f)
    }
}

impl std::error::Error for Failure {}

/// How a run ended.
enum Outcome {
    /// Every check held; the run's fingerprint.
    Passed(Json),
    Pruned,
    Failed(String),
}

fn panic_text(panic: &(dyn Any + Send)) -> String {
    if let Some(text) = panic.downcast_ref::<&str>() {
        (*text).to_string()
    } else if let Some(text) = panic.downcast_ref::<String>() {
        text.clone()
    } else {
        "a non-string panic".to_string()
    }
}

/// Where two fingerprints first differ.
fn difference(path: &str, expected: &Json, found: &Json) -> Option<String> {
    match (expected, found) {
        (Json::Object(a), Json::Object(b)) => {
            let mut keys: Vec<&String> = a.keys().chain(b.keys()).collect();
            keys.sort();
            keys.dedup();
            keys.into_iter().find_map(|key| {
                let path = format!("{path}/{key}");
                match (a.get(key), b.get(key)) {
                    (Some(x), Some(y)) => difference(&path, x, y),
                    (x, y) => Some(format!("{path}: expected {x:?}, found {y:?}")),
                }
            })
        }
        (Json::Array(a), Json::Array(b)) if a.len() == b.len() => a
            .iter()
            .zip(b)
            .enumerate()
            .find_map(|(index, (x, y))| difference(&format!("{path}/{index}"), x, y)),
        _ if expected == found => None,
        _ => {
            let clip = |json: &Json| {
                let text = json.to_string();
                if text.len() > 300 {
                    let end = (0..=300).rev().find(|&i| text.is_char_boundary(i)).unwrap_or(0);
                    format!("{}...", text.get(..end).unwrap_or_default())
                } else {
                    text
                }
            };
            Some(format!("{path}: expected {}, found {}", clip(expected), clip(found)))
        }
    }
}

/// Runs a scenario under many schedules. See the [module docs](self).
pub struct Explorer {
    model: Arc<Model>,
    limits: Limits,
    bounds: Bounds,
    walks: usize,
    walk_bounds: Bounds,
    seed: u64,
    checks: Vec<Check>,
    invariants: Vec<Check>,
    fingerprint: Option<Fingerprint>,
}

impl Explorer {
    pub fn new(model: Model) -> Self {
        Self::shared(Arc::new(model))
    }

    pub fn shared(model: Arc<Model>) -> Self {
        Self {
            model,
            limits: Limits::default(),
            bounds: Bounds::default(),
            walks: 0,
            walk_bounds: Bounds::default(),
            seed: 0,
            checks: Vec::new(),
            invariants: Vec::new(),
            fingerprint: None,
        }
    }

    /// Limits for every object in every run.
    pub fn limits(mut self, limits: Limits) -> Self {
        self.limits = limits;
        self
    }

    pub fn bounds(mut self, bounds: Bounds) -> Self {
        self.bounds = bounds;
        self
    }

    /// After the search, `walks` seeded random walks (`EXPLORE_WALKS`), each within `bounds`:
    /// for budgets too large to search exhaustively. A failing walk is shrunk.
    pub fn walks(mut self, walks: usize, bounds: Bounds) -> Self {
        self.walks = walks;
        self.walk_bounds = bounds;
        self
    }

    /// The walks' first seed (`EXPLORE_SEED`); walk `n` uses `seed + n`.
    pub fn seed(mut self, seed: u64) -> Self {
        self.seed = seed;
        self
    }

    /// A check run at the end of every schedule, once it settled.
    pub fn check(mut self, check: impl Fn(&Memory) -> Result<(), String> + 'static) -> Self {
        self.checks.push(Box::new(check));
        self
    }

    /// A check run after every step of every schedule, for what must hold at all times: a
    /// promise made at a moment (a backfill run reported complete) rather than at the end. It
    /// must only read.
    pub fn invariant(
        mut self,
        invariant: impl Fn(&Memory) -> Result<(), String> + 'static,
    ) -> Self {
        self.invariants.push(Box::new(invariant));
        self
    }

    /// What convergence compares, in place of [`Memory::fingerprint`]: for scenarios whose
    /// outcome legitimately depends on the schedule (a view recording arrival order across
    /// sources), the part that must not.
    pub fn fingerprint(
        mut self,
        fingerprint: impl Fn(&Memory) -> Result<Json, String> + 'static,
    ) -> Self {
        self.fingerprint = Some(Box::new(fingerprint));
        self
    }

    /// Run `scenario` under every schedule within the bounds, then the random walks. The first
    /// schedule that breaks a check is returned, with the fewest deviations, faults and crashes
    /// the search could find for it.
    pub fn explore(&self, scenario: impl Fn(&World<'_>)) -> Result<Explored, Failure> {
        let started = Instant::now();
        let bounds = self.bounds.with_env();
        let walks = knob("EXPLORE_WALKS").unwrap_or(self.walks);
        let seed = knob("EXPLORE_SEED").map_or(self.seed, |seed| seed as u64);
        let mut explored = Explored::default();
        let reference =
            self.reference(&scenario, bounds, &mut explored).map_err(|mut failure| {
                failure.explored.elapsed = started.elapsed();
                failure
            })?;
        let top = bounds.deviations.max(bounds.faults).max(bounds.crashes);
        for level in 0..=top {
            let bounds = bounds.level(level);
            let mut stack = Vec::new();
            loop {
                let (outcome, run) =
                    self.run(&scenario, Mode::Search(stack), bounds, Some(&reference));
                explored.count(&outcome, &run);
                if let Outcome::Failed(message) = outcome {
                    explored.elapsed = started.elapsed();
                    return Err(self.failure(&scenario, &reference, message, run, explored));
                }
                let Mode::Search(mut rest) = run.mode else { break };
                if !backtrack(&mut rest, bounds) {
                    break;
                }
                stack = rest;
            }
        }
        let walk_bounds = self.walk_bounds;
        for walk in 0..walks {
            let state = seed.wrapping_add(walk as u64).wrapping_mul(0x2545_F491_4F6C_DD1D);
            let (outcome, run) =
                self.run(&scenario, Mode::Walk(state), walk_bounds, Some(&reference));
            explored.walks += 1;
            explored.count(&outcome, &run);
            if let Outcome::Failed(message) = outcome {
                explored.elapsed = started.elapsed();
                return Err(self.failure(&scenario, &reference, message, run, explored));
            }
        }
        explored.elapsed = started.elapsed();
        Ok(explored)
    }

    /// Run `scenario` under the schedule `trace` describes (from a [`Failure`]), with every
    /// check.
    pub fn replay(&self, trace: &str, scenario: impl Fn(&World<'_>)) -> Result<(), Failure> {
        let bounds = self.bounds.with_env();
        let mut explored = Explored::default();
        let reference = self.reference(&scenario, bounds, &mut explored)?;
        let mut choices = BTreeMap::new();
        for choice in trace.split(',').filter(|choice| !choice.is_empty()) {
            let parsed = choice
                .split_once(':')
                .and_then(|(point, index)| Some((point.parse().ok()?, index.parse().ok()?)));
            let Some((point, index)) = parsed else {
                return Err(Failure {
                    message: format!("{choice:?} is not a trace's choice (point:option)"),
                    trace: trace.to_string(),
                    log: Vec::new(),
                    explored,
                });
            };
            choices.insert(point, index);
        }
        match self.run(&scenario, Mode::Fixed(choices), bounds, Some(&reference)) {
            (Outcome::Failed(message), run) => {
                Err(Failure { message, trace: run.trace(), log: run.log, explored })
            }
            _ => Ok(()),
        }
    }

    /// The default schedule, without faults: what every other schedule must converge to.
    fn reference(
        &self,
        scenario: &dyn Fn(&World<'_>),
        bounds: Bounds,
        explored: &mut Explored,
    ) -> Result<Json, Failure> {
        let (outcome, run) = self.run(scenario, Mode::Fixed(BTreeMap::new()), bounds, None);
        explored.count(&outcome, &run);
        match outcome {
            Outcome::Passed(fingerprint) => Ok(fingerprint),
            Outcome::Pruned => Ok(Json::Null),
            Outcome::Failed(message) => Err(Failure {
                message: format!("the default schedule failed: {message}"),
                trace: String::new(),
                log: run.log,
                explored: *explored,
            }),
        }
    }

    /// A failure, its trace shrunk: each non-default choice dropped while the run still fails.
    fn failure(
        &self,
        scenario: &dyn Fn(&World<'_>),
        reference: &Json,
        message: String,
        run: Run,
        explored: Explored,
    ) -> Failure {
        let bounds = run.bounds;
        let mut best = (message, run);
        let mut index = best.1.choices.len();
        while index > 0 {
            index -= 1;
            let mut fewer = best.1.choices.clone();
            fewer.remove(index);
            let fixed = Mode::Fixed(fewer.into_iter().collect());
            if let (Outcome::Failed(message), run) =
                self.run(scenario, fixed, bounds, Some(reference))
            {
                index = index.min(run.choices.len());
                best = (message, run);
            }
        }
        let (message, run) = best;
        Failure { message, trace: run.trace(), log: run.log, explored }
    }

    /// One schedule, from scratch, with every check.
    fn run(
        &self,
        scenario: &dyn Fn(&World<'_>),
        mode: Mode,
        bounds: Bounds,
        reference: Option<&Json>,
    ) -> (Outcome, Run) {
        let memory = Memory::shared(self.model.clone());
        memory.set_stepwise();
        let run = RefCell::new(Run::new(mode, bounds));
        if let Err(error) = memory.set_limits(self.limits) {
            return (Outcome::Failed(format!("setting limits: {error}")), run.into_inner());
        }
        let world = World { memory: &memory, run: &run, invariants: &self.invariants };
        let ran = catch_unwind(AssertUnwindSafe(|| {
            scenario(&world);
            world.finish();
        }));
        let mut run = run.into_inner();
        let outcome = match ran {
            Ok(()) => self.verify(&memory, reference),
            Err(panic) if panic.is::<Abort>() => match run.stop.take() {
                Some(Stop::Failed(message)) => Outcome::Failed(message),
                Some(Stop::Pruned) | None => Outcome::Pruned,
            },
            Err(panic) => {
                Outcome::Failed(format!("the scenario panicked: {}", panic_text(panic.as_ref())))
            }
        };
        (outcome, run)
    }

    /// The checks every settled schedule must pass.
    fn verify(&self, memory: &Memory, reference: Option<&Json>) -> Outcome {
        match memory.watch_violations(true) {
            Ok(violations) if violations.is_empty() => {}
            Ok(violations) => return Outcome::Failed(violations.join("; ")),
            Err(error) => return Outcome::Failed(format!("reading watches: {error}")),
        }
        match memory.inbox_violations() {
            Ok(violations) if violations.is_empty() => {}
            Ok(violations) => {
                return Outcome::Failed(format!(
                    "a view applied events twice or out of order: {}",
                    violations.join("; ")
                ));
            }
            Err(error) => return Outcome::Failed(format!("reading inboxes: {error}")),
        }
        for check in &self.checks {
            if let Err(message) = check(memory) {
                return Outcome::Failed(message);
            }
        }
        let fingerprint = match &self.fingerprint {
            Some(fingerprint) => fingerprint(memory),
            None => memory.fingerprint().map_err(|error| error.to_string()),
        };
        let fingerprint = match fingerprint {
            Ok(fingerprint) => fingerprint,
            Err(error) => return Outcome::Failed(format!("taking the fingerprint: {error}")),
        };
        if let Some(reference) = reference
            && let Some(difference) = difference("", reference, &fingerprint)
        {
            return Outcome::Failed(format!(
                "did not converge to the default schedule's state: {difference}"
            ));
        }
        Outcome::Passed(fingerprint)
    }
}

impl Explored {
    fn count(&mut self, outcome: &Outcome, run: &Run) {
        match outcome {
            Outcome::Passed(_) | Outcome::Failed(_) => self.schedules += 1,
            Outcome::Pruned => self.pruned += 1,
        }
        self.longest = self.longest.max(run.steps);
    }
}
