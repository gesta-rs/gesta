use gesta_core::ObjectKind;

/// Version of the per-object table layout, stored in `gesta_meta.schema`.
///
/// Which tables an object holds is not part of it: an object creates its kind's eager groups of
/// tables on first touch and each lazy group before its first write to it, every table with
/// `CREATE TABLE IF NOT EXISTS`. Version 13 added the tables of a compaction, and what they say of
/// the ones before: the state of a compacted instance is the fold of the events after its base, so
/// older code, which folds every event stored, must not open it.
pub const SCHEMA_VERSION: u32 = 13;

/// The first version whose objects hold only the groups they need. An older object holds every
/// table of its version, so there a missing one is damage; here it is a group never written.
pub(crate) const GROUPED_SINCE: u32 = 12;

/// May predate the object itself. A rotation fences even an unused registration before
/// acknowledging it. Initialising the object's tables must preserve that fence.
pub(crate) const KEY_FLOOR: &str = "CREATE TABLE IF NOT EXISTS gesta_key_floor (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    model TEXT NOT NULL,
    epoch INTEGER NOT NULL,
    root TEXT NOT NULL
)";

/// A close can reach an empty directory leaf before its first listing.
pub(crate) const CLOSE: &str = "CREATE TABLE IF NOT EXISTS gesta_close (
    target TEXT PRIMARY KEY,
    parent TEXT NOT NULL,
    closed_at INTEGER
)";

/// Tables an object creates together. Durable Objects bill a `CREATE TABLE` as 2 or 3 rows
/// written, so an object creates only the groups its kind uses: some on first touch, the rest
/// before their first write. A read of a group that is not there finds nothing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum TableGroup {
    /// `meta`, `outbox`, `jobs`, `lanes`, `dead`: every object.
    Core,
    /// `events`, `receipts`, `routed`, `held`, `listed`: an aggregate's log, its routes' cursors,
    /// and what a holding route holds (a new instance's first events, for a merged view).
    Log,
    /// `checkpoints`: a consumer's redelivery dedupe.
    Consumer,
    /// `inbox`: a view's applied events.
    Inbox,
    /// `dir`, `barrier`, `run_input`: a directory node.
    Directory,
    /// `pass`, `waits`, `run_failed`: the passes of a directory node or a run.
    Passes,
    /// `run`, `late`, `hot`: a run.
    Run,
    /// `close`, `close_waits`: the close of a rewrite run, at a directory node or the run.
    Close,
    /// `status`, `outages`: a projection's status object.
    Status,
    /// `keys`: data keys of sealed values.
    Keys,
    /// `key_floor`: the epoch a vault rotation last fenced a key holder at. A group of its own:
    /// a rotation creates it on a holder that has no other table yet.
    KeyFloor,
    /// `parked`, `skipped`, `grouped`: deliveries a consumer holds back.
    Park,
    /// `segments`, `garbage`, `segment_sources`: the archive.
    Archive,
    /// `refold`: a refold in progress.
    Refold,
    /// `decisions`, `intents`: an aggregate's part in decisions.
    Decisions,
    /// `rewrites`, `rewrite_changes`, `rewrite_reached`: an aggregate's rewrites.
    Rewrites,
    /// `pokes`, `fed`: an aggregate's backfill of a late consumer.
    Backfill,
    /// `merging`, `feeds`, `gos`, `merge`, `merge_marks`, `feed_rewrites`: a view key's merge.
    Merge,
    /// `rewrite_heard`, `rewrite_pending`, `rewrite_pass`, `rewritten_at`: the rewrites a view key
    /// heard of.
    Heard,
    /// `compaction`, `route_base`, `holders`: an aggregate's compactions.
    Compaction,
    /// `recalls`, `recall_segments`: rewrites a view key applies to copies of events their
    /// instance removed.
    Recalls,
    /// `relays`: the relays a view key sends its changes to.
    Relays,
    /// `split`: how many partitions a partition's key has.
    Split,
    /// `parts`: what a split view's root holds of each partition.
    Parts,
}

impl TableGroup {
    pub(crate) const ALL: [TableGroup; 24] = [
        TableGroup::Core,
        TableGroup::Log,
        TableGroup::Consumer,
        TableGroup::Inbox,
        TableGroup::Directory,
        TableGroup::Passes,
        TableGroup::Run,
        TableGroup::Close,
        TableGroup::Status,
        TableGroup::Keys,
        TableGroup::KeyFloor,
        TableGroup::Park,
        TableGroup::Archive,
        TableGroup::Refold,
        TableGroup::Decisions,
        TableGroup::Rewrites,
        TableGroup::Backfill,
        TableGroup::Merge,
        TableGroup::Heard,
        TableGroup::Compaction,
        TableGroup::Recalls,
        TableGroup::Relays,
        TableGroup::Split,
        TableGroup::Parts,
    ];

    fn bit(self) -> u32 {
        1 << self as u32
    }

    /// The group of `table`, a `gesta_` table's name, if it is one of ours.
    pub(crate) fn of_table(table: &str) -> Option<TableGroup> {
        STATEMENTS.iter().find_map(|(group, statement)| {
            (created_table(statement) == Some(table)).then_some(*group)
        })
    }
}

/// A set of groups.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct TableGroups(u32);

impl TableGroups {
    pub(crate) const NONE: TableGroups = TableGroups(0);

    pub(crate) fn of(groups: &[TableGroup]) -> TableGroups {
        TableGroups(groups.iter().fold(0, |bits, group| bits | group.bit()))
    }

    pub(crate) fn all() -> TableGroups {
        TableGroups::of(&TableGroup::ALL)
    }

    pub(crate) fn has(self, group: TableGroup) -> bool {
        self.0 & group.bit() != 0
    }

    pub(crate) fn with(self, group: TableGroup) -> TableGroups {
        TableGroups(self.0 | group.bit())
    }

    pub(crate) fn union(self, other: TableGroups) -> TableGroups {
        TableGroups(self.0 | other.0)
    }
}

/// The groups an object of `kind` creates on first touch (eager), and those it creates before
/// their first write (lazy). It never creates any other.
pub(crate) fn groups(kind: ObjectKind) -> (TableGroups, TableGroups) {
    use TableGroup::*;
    let (eager, lazy): (&[TableGroup], &[TableGroup]) = match kind {
        ObjectKind::Aggregate => (
            &[Core, Log],
            &[Keys, KeyFloor, Archive, Refold, Decisions, Rewrites, Backfill, Compaction],
        ),
        ObjectKind::View => (
            &[Core, Consumer, Inbox],
            &[Park, Archive, Refold, Merge, Heard, Recalls, Relays, Parts],
        ),
        ObjectKind::Part => {
            (&[Core, Consumer, Inbox, Split], &[Park, Archive, Refold, Merge, Heard, Recalls])
        }
        // Its sockets' attachments and its memory are all it keeps.
        ObjectKind::Relay => (&[], &[]),
        ObjectKind::Policy | ObjectKind::Saga => (&[Core, Consumer], &[Park]),
        ObjectKind::Directory => (&[Core, Directory, Passes], &[Close]),
        ObjectKind::Run => (&[Core, Run, Passes], &[Close]),
        ObjectKind::Key => (&[Core, Keys], &[KeyFloor]),
        ObjectKind::Projection => (&[Core, Status], &[]),
    };
    (TableGroups::of(eager), TableGroups::of(lazy))
}

/// The upgrade statements an object at schema `from` runs, in order: those meant for that
/// version that change a table of a group it holds (`held`). A group created later is created
/// at the current shape, so it never needs them.
pub(crate) fn upgrades(from: u32, held: TableGroups) -> impl Iterator<Item = &'static str> {
    UPGRADES
        .iter()
        .filter(move |(source, _)| source.contains(&from))
        .flat_map(|(_, statements)| statements.iter())
        .filter(move |(group, _)| held.has(*group))
        .map(|(_, statement)| *statement)
}

/// The table a SQL error says is missing, if it is one of ours.
pub(crate) fn missing_table(message: &str) -> Option<&'static str> {
    let (_, rest) = message.split_once("no such table: ")?;
    let name = rest.split(|c: char| !(c.is_ascii_alphanumeric() || c == '_')).next()?;
    STATEMENTS.iter().find_map(|(_, statement)| created_table(statement).filter(|t| *t == name))
}

/// The table a `CREATE TABLE` statement creates.
fn created_table(statement: &str) -> Option<&str> {
    let rest = statement.strip_prefix("CREATE TABLE IF NOT EXISTS ")?;
    rest.split(|c: char| c.is_whitespace() || c == '(').next()
}

/// An entry of [`UPGRADES`].
type Upgrade = (std::ops::Range<u32>, &'static [(TableGroup, &'static str)]);

/// What brings an object at an older schema up to date: (source versions, statements, each with
/// the group of the table it changes). A statement runs only where its group is present: every
/// object created before groups holds every table. The `CREATE` statements below already have the
/// newest layout, so a new object needs none of them.
///
/// Tables an upgrade adds need no statement here: `CREATE TABLE IF NOT EXISTS` runs first.
pub(crate) const UPGRADES: &[Upgrade] = &[
    (
        0..2,
        &[(
            TableGroup::Log,
            "ALTER TABLE gesta_receipts ADD COLUMN token TEXT NOT NULL DEFAULT ''",
        )],
    ),
    // Causal stamps. Events stored before them keep 0, which reads as their `at`.
    (
        0..3,
        &[
            (TableGroup::Core, "ALTER TABLE gesta_meta ADD COLUMN hlc INTEGER NOT NULL DEFAULT 0"),
            (TableGroup::Log, "ALTER TABLE gesta_events ADD COLUMN hlc INTEGER NOT NULL DEFAULT 0"),
            (
                TableGroup::Log,
                "ALTER TABLE gesta_receipts ADD COLUMN hlc INTEGER NOT NULL DEFAULT 0",
            ),
        ],
    ),
    // Catch-up cursors. The upgrade also marks every route of the running build live
    // (`Object::prepare`): history before it reached the consumers that existed then.
    (0..4, &[]),
    // Lanes: every row staged before them is a delivery, in the lane to its target.
    (
        0..5,
        &[
            (TableGroup::Core, "ALTER TABLE gesta_outbox ADD COLUMN lane TEXT NOT NULL DEFAULT ''"),
            (TableGroup::Core, "UPDATE gesta_outbox SET lane = target"),
            (TableGroup::Core, "DROP INDEX IF EXISTS gesta_outbox_target"),
        ],
    ),
    // Keys of sealed values: a new table, created above. A saga's cleanup job, `forget` until
    // then, is `retire`: forgetting is what M12 does to a subject.
    (0..6, &[(TableGroup::Core, "UPDATE gesta_jobs SET name = 'retire' WHERE name = 'forget'")]),
    // Decisions: three new tables, created above, a counter of attempts, the receipt's parts,
    // and each event's decision.
    (
        0..7,
        &[
            (
                TableGroup::Core,
                "ALTER TABLE gesta_meta ADD COLUMN attempts INTEGER NOT NULL DEFAULT 0",
            ),
            (
                TableGroup::Log,
                "ALTER TABLE gesta_receipts ADD COLUMN parts TEXT NOT NULL DEFAULT ''",
            ),
            (TableGroup::Log, "ALTER TABLE gesta_events ADD COLUMN decision TEXT"),
        ],
    ),
    // Rewriting history: nine new tables, created above, an aggregate's floor (a delete's) and a
    // count of the rewrites the state has folded in. `gesta_meta` is the only table old enough
    // to alter: it is as old as schema 1.
    (
        0..8,
        &[
            (
                TableGroup::Core,
                "ALTER TABLE gesta_meta ADD COLUMN floor INTEGER NOT NULL DEFAULT 0",
            ),
            (
                TableGroup::Core,
                "ALTER TABLE gesta_meta ADD COLUMN rewrites INTEGER NOT NULL DEFAULT 0",
            ),
        ],
    ),
    // When a lane's outage began, and whether it was reported. Before v9 there was no
    // gesta_lanes: STATEMENTS just created it with both columns.
    (
        9..11,
        &[
            (TableGroup::Core, "ALTER TABLE gesta_lanes ADD COLUMN unavailable_since INTEGER"),
            (
                TableGroup::Core,
                "ALTER TABLE gesta_lanes ADD COLUMN outage_reported INTEGER NOT NULL DEFAULT 0",
            ),
        ],
    ),
    // A walk that skips empty subtrees: a node waits for its child nodes by bit, and records the
    // ones it skipped. A pass begun before it keeps its wait rows and finishes through them.
    // `gesta_pass` came with v4.
    (
        4..12,
        &[
            (
                TableGroup::Passes,
                "ALTER TABLE gesta_pass ADD COLUMN waiting INTEGER NOT NULL DEFAULT 0",
            ),
            (
                TableGroup::Passes,
                "ALTER TABLE gesta_pass ADD COLUMN skipped INTEGER NOT NULL DEFAULT 0",
            ),
        ],
    ),
];

/// Run after [`STATEMENTS`] and any upgrade, and when a lazy group is first created.
/// Objects already at the current schema pick up new indexes on their next preparation.
pub(crate) const INDEXES: &[(TableGroup, &str)] = &[
    (TableGroup::Core, "CREATE INDEX IF NOT EXISTS gesta_outbox_lane ON gesta_outbox (lane, id)"),
    (TableGroup::Log, "CREATE INDEX IF NOT EXISTS gesta_held_route ON gesta_held (route, id)"),
    (TableGroup::Archive, "CREATE INDEX IF NOT EXISTS gesta_garbage_at ON gesta_garbage (at, key)"),
    (
        TableGroup::Archive,
        "CREATE INDEX IF NOT EXISTS gesta_segments_unsealed ON gesta_segments (log, first)
     WHERE sealed = 0",
    ),
    (
        TableGroup::Heard,
        "CREATE INDEX IF NOT EXISTS gesta_rewritten_at_time ON gesta_rewritten_at (at)",
    ),
    (
        TableGroup::Status,
        "CREATE INDEX IF NOT EXISTS gesta_status_since ON gesta_status (since, stream, lane)",
    ),
    (
        TableGroup::Status,
        "CREATE INDEX IF NOT EXISTS gesta_outages_since ON gesta_outages (since, stream, lane)",
    ),
    // The rewrite in progress, asked by every command and drain: partial, so it holds one row at
    // most. A query uses it only if it repeats this `WHERE` word for word.
    (
        TableGroup::Rewrites,
        "CREATE INDEX IF NOT EXISTS gesta_rewrites_active ON gesta_rewrites (id)
     WHERE state NOT IN ('done', 'failed')",
    ),
    (
        TableGroup::Rewrites,
        "CREATE INDEX IF NOT EXISTS gesta_rewrites_finished ON gesta_rewrites (finished)
     WHERE finished IS NOT NULL",
    ),
];

/// Every table and index, each with its [`TableGroup`]. Run one at a time (Durable Objects bind
/// parameters only to the last statement of a batch).
pub(crate) const STATEMENTS: &[(TableGroup, &str)] = &[
    // Exactly one row: who this object is and its current (snapshot) state.
    (
        TableGroup::Core,
        "CREATE TABLE IF NOT EXISTS gesta_meta (
        id INTEGER PRIMARY KEY CHECK (id = 1),
        schema INTEGER NOT NULL,
        model TEXT NOT NULL,
        kind TEXT NOT NULL,
        name TEXT NOT NULL,
        key TEXT NOT NULL,
        version INTEGER NOT NULL,
        state TEXT NOT NULL,
        state_rev INTEGER NOT NULL,
        hlc INTEGER NOT NULL DEFAULT 0,
        attempts INTEGER NOT NULL DEFAULT 0,
        floor INTEGER NOT NULL DEFAULT 0,
        rewrites INTEGER NOT NULL DEFAULT 0
    )",
    ),
    // Aggregates: the event log. `seq` is the stream position, starting at 1.
    (
        TableGroup::Log,
        "CREATE TABLE IF NOT EXISTS gesta_events (
        seq INTEGER PRIMARY KEY,
        kind TEXT NOT NULL,
        rev INTEGER NOT NULL,
        payload TEXT NOT NULL,
        command_id TEXT NOT NULL,
        correlation_id TEXT NOT NULL,
        at INTEGER NOT NULL,
        hlc INTEGER NOT NULL DEFAULT 0,
        decision TEXT
    )",
    ),
    // Aggregates: accepted commands by id, so a resend returns the original receipt (and its
    // consistency token). Pruned after the retention window. A delete keeps the id, the version
    // and the times, and blanks the rest: a blank `fingerprint` answers `ReceiptDeleted`.
    (
        TableGroup::Log,
        "CREATE TABLE IF NOT EXISTS gesta_receipts (
        command_id TEXT PRIMARY KEY,
        fingerprint TEXT NOT NULL,
        version INTEGER NOT NULL,
        events INTEGER NOT NULL,
        reply TEXT NOT NULL,
        at INTEGER NOT NULL,
        token TEXT NOT NULL DEFAULT '',
        hlc INTEGER NOT NULL DEFAULT 0,
        parts TEXT NOT NULL DEFAULT ''
    )",
    ),
    (TableGroup::Log, "CREATE INDEX IF NOT EXISTS gesta_receipts_at ON gesta_receipts (at)"),
    // Everyone: messages staged in the same transaction as the change that caused them, each in
    // a lane delivered in order (by `id`) and due when its head is (`next_at`). A delivery's lane
    // is its target. Lanes starting with `~` are local: the object runs them itself, one step
    // each. `~timer:{key}` holds one timer, its message for `target` (often the object itself);
    // `~local`, a saga's outcomes. Indexed by `(lane, id)` ([`INDEXES`]).
    (
        TableGroup::Core,
        "CREATE TABLE IF NOT EXISTS gesta_outbox (
        id INTEGER PRIMARY KEY,
        target TEXT NOT NULL,
        body TEXT NOT NULL,
        attempts INTEGER NOT NULL DEFAULT 0,
        next_at INTEGER NOT NULL,
        last_error TEXT,
        lane TEXT NOT NULL DEFAULT ''
    )",
    ),
    // Consumers: highest sequence applied per source stream (redelivery dedupe).
    (
        TableGroup::Consumer,
        "CREATE TABLE IF NOT EXISTS gesta_checkpoints (
        source TEXT PRIMARY KEY,
        seq INTEGER NOT NULL
    )",
    ),
    // Views: every event applied, in arrival order, so a REV bump can refold locally. `id` is the
    // view's version after applying it, so ids are never reused once older rows are archived.
    (
        TableGroup::Inbox,
        "CREATE TABLE IF NOT EXISTS gesta_inbox (
        id INTEGER PRIMARY KEY,
        source TEXT NOT NULL,
        seq INTEGER NOT NULL,
        event TEXT NOT NULL,
        UNIQUE (source, seq)
    )",
    ),
    // Everyone: named jobs multiplexed onto the object's single alarm.
    (
        TableGroup::Core,
        "CREATE TABLE IF NOT EXISTS gesta_jobs (
        name TEXT PRIMARY KEY,
        due_at INTEGER NOT NULL
    )",
    ),
    // Aggregates and views: runs of the oldest log rows (`events` or `inbox`) sealed into the
    // archive. A row is written `pending` before its segment is uploaded and becomes `sealed`, in
    // the same transaction that deletes the rows it holds, once the upload has succeeded.
    (
        TableGroup::Archive,
        "CREATE TABLE IF NOT EXISTS gesta_segments (
        log TEXT NOT NULL,
        first INTEGER NOT NULL,
        last INTEGER NOT NULL,
        count INTEGER NOT NULL,
        key TEXT NOT NULL,
        sha256 TEXT NOT NULL,
        bytes INTEGER NOT NULL,
        sealed INTEGER NOT NULL DEFAULT 0,
        PRIMARY KEY (log, first)
    )",
    ),
    // A refold in progress (after a `STATE_REV` or view `REV` bump too large to refold in one
    // transaction): the state folded so far, through log position `through`, for revision `rev`.
    (
        TableGroup::Refold,
        "CREATE TABLE IF NOT EXISTS gesta_refold (
        id INTEGER PRIMARY KEY CHECK (id = 1),
        rev INTEGER NOT NULL,
        through INTEGER NOT NULL,
        state TEXT NOT NULL
    )",
    ),
    // Aggregates: one catch-up cursor per route (a view or projection this instance delivers to,
    // `view:{Name}` or `projection:{Name}`). `lagging`: history is missing there; discovery has
    // read it through position `through`, and commits drop their deliveries to it. `holding` and
    // `live`: every event through version `seq` has been routed (`holding` keeps those after
    // `through` in `gesta_held`).
    // `staged`: the last outbox row discovery staged for it, until delivered; `discovered`: the
    // events discovery routed to it.
    (
        TableGroup::Log,
        "CREATE TABLE IF NOT EXISTS gesta_routed (
        target TEXT PRIMARY KEY,
        state TEXT NOT NULL,
        seq INTEGER NOT NULL,
        through INTEGER NOT NULL,
        staged INTEGER NOT NULL DEFAULT 0,
        discovered INTEGER NOT NULL DEFAULT 0
    )",
    ),
    // Aggregates: when the instance queued its listing in the directory.
    (
        TableGroup::Log,
        "CREATE TABLE IF NOT EXISTS gesta_listed (
        id INTEGER PRIMARY KEY CHECK (id = 1),
        at INTEGER NOT NULL
    )",
    ),
    // Aggregates: who waits for a report once a route has caught up: a directory node for a run's
    // pass, or (pass 0) the run itself, joined by this instance. `go`: a merge target's go pass
    // (or a `Settled`, sender ''): send `Go` to the keys fed or held for once caught up, and
    // report once each has merged.
    (
        TableGroup::Backfill,
        "CREATE TABLE IF NOT EXISTS gesta_pokes (
        target TEXT NOT NULL,
        pass INTEGER NOT NULL,
        sender TEXT NOT NULL,
        go INTEGER NOT NULL DEFAULT 0,
        PRIMARY KEY (target, pass, sender)
    )",
    ),
    // Aggregates: the keys of a merge target this instance fed history to (`pushed` events, the
    // last `last_pushed`; `more` if it stopped at the feed page), until each answers `Merged`.
    // `go`: `Go` sent.
    (
        TableGroup::Backfill,
        "CREATE TABLE IF NOT EXISTS gesta_fed (
        target TEXT NOT NULL,
        key TEXT NOT NULL,
        pushed INTEGER NOT NULL DEFAULT 0,
        last_pushed INTEGER NOT NULL DEFAULT 0,
        more INTEGER NOT NULL DEFAULT 0,
        go INTEGER NOT NULL DEFAULT 0,
        PRIMARY KEY (target, key)
    )",
    ),
    // Aggregates: deliveries to a merge target's keys made while the route holds, in order. They
    // move to the outbox when the barrier has passed.
    (
        TableGroup::Log,
        "CREATE TABLE IF NOT EXISTS gesta_held (
        id INTEGER PRIMARY KEY,
        route TEXT NOT NULL,
        target TEXT NOT NULL,
        body TEXT NOT NULL
    )",
    ),
    // View keys: where the merge stands (`waiting`, `merging`, `done`; no row: `new`), and
    // whether the run was told the key is hot.
    (
        TableGroup::Merge,
        "CREATE TABLE IF NOT EXISTS gesta_merging (
        id INTEGER PRIMARY KEY CHECK (id = 1),
        state TEXT NOT NULL,
        hot INTEGER NOT NULL DEFAULT 0
    )",
    ),
    // View keys: each source's feed. History through `cursor` was pushed or pulled; `until` (from
    // `FeedEnd`) is where it ends; `more`: history after `cursor` is still to pull.
    (
        TableGroup::Merge,
        "CREATE TABLE IF NOT EXISTS gesta_feeds (
        source TEXT PRIMARY KEY,
        until INTEGER,
        cursor INTEGER NOT NULL DEFAULT 0,
        more INTEGER NOT NULL DEFAULT 0
    )",
    ),
    // View keys: the sources that sent `Go`, to answer `Merged`.
    (
        TableGroup::Merge,
        "CREATE TABLE IF NOT EXISTS gesta_gos (
        source TEXT PRIMARY KEY
    )",
    ),
    // View keys: events buffered for the merge, history (from feeds and pulls) and live (arriving
    // while the key waits or merges), applied in `(hlc, source, seq)` order.
    (
        TableGroup::Merge,
        "CREATE TABLE IF NOT EXISTS gesta_merge (
        source TEXT NOT NULL,
        seq INTEGER NOT NULL,
        hlc INTEGER NOT NULL,
        history INTEGER NOT NULL,
        event TEXT NOT NULL,
        PRIMARY KEY (source, seq)
    )",
    ),
    (
        TableGroup::Merge,
        "CREATE INDEX IF NOT EXISTS gesta_merge_order ON gesta_merge (hlc, source, seq)",
    ),
    // View keys: the marks of buffered live deliveries, applied with them.
    (
        TableGroup::Merge,
        "CREATE TABLE IF NOT EXISTS gesta_merge_marks (
        source TEXT NOT NULL,
        seq INTEGER NOT NULL,
        marks TEXT NOT NULL,
        PRIMARY KEY (source, seq)
    )",
    ),
    // View keys: events parked until their causes are applied (`object::park`), released by
    // stamp.
    (
        TableGroup::Park,
        "CREATE TABLE IF NOT EXISTS gesta_parked (
        source TEXT NOT NULL,
        seq INTEGER NOT NULL,
        hlc INTEGER NOT NULL,
        event TEXT NOT NULL,
        marks TEXT NOT NULL,
        at INTEGER NOT NULL,
        PRIMARY KEY (source, seq)
    )",
    ),
    (
        TableGroup::Park,
        "CREATE INDEX IF NOT EXISTS gesta_parked_order ON gesta_parked (hlc, source, seq)",
    ),
    // View keys: events that will never be applied here, and why: dead-lettered on their way
    // (the source said so), or here, waiting on such an event. Applying one deletes its row.
    (
        TableGroup::Park,
        "CREATE TABLE IF NOT EXISTS gesta_skipped (
        source TEXT NOT NULL,
        seq INTEGER NOT NULL,
        error TEXT NOT NULL,
        PRIMARY KEY (source, seq)
    )",
    ),
    // Directory nodes: per merge target, `asked` (this leaf sent the run `Begin`) or `passed`
    // (the run's barrier has passed).
    (
        TableGroup::Directory,
        "CREATE TABLE IF NOT EXISTS gesta_barrier (
        target TEXT PRIMARY KEY,
        state TEXT NOT NULL
    )",
    ),
    // Runs: keys reported hot.
    (
        TableGroup::Run,
        "CREATE TABLE IF NOT EXISTS gesta_hot (
        key TEXT PRIMARY KEY,
        feeds INTEGER NOT NULL
    )",
    ),
    // Directory nodes: the instances listed here.
    (
        TableGroup::Directory,
        "CREATE TABLE IF NOT EXISTS gesta_dir (
        id TEXT PRIMARY KEY
    )",
    ),
    // Directory nodes and runs: the passes served, where to report them, and what they found.
    // At a directory node, a bit per child node, by its last hex digit: `waiting`, those the pass
    // went to that have not reported; `skipped`, those it did not go to (known empty) and, of a
    // rewrite run's pass, those that answered it empty, until one announces itself and is sent the
    // pass after all.
    (
        TableGroup::Passes,
        "CREATE TABLE IF NOT EXISTS gesta_pass (
        target TEXT NOT NULL,
        pass INTEGER NOT NULL,
        parent TEXT NOT NULL,
        began INTEGER NOT NULL,
        finished INTEGER,
        sources INTEGER NOT NULL DEFAULT 0,
        events INTEGER NOT NULL DEFAULT 0,
        keys INTEGER NOT NULL DEFAULT 0,
        go INTEGER NOT NULL DEFAULT 0,
        waiting INTEGER NOT NULL DEFAULT 0,
        skipped INTEGER NOT NULL DEFAULT 0,
        PRIMARY KEY (target, pass)
    )",
    ),
    // ... and the instances (and, at a run, the roots) each pass still waits for.
    (
        TableGroup::Passes,
        "CREATE TABLE IF NOT EXISTS gesta_waits (
        target TEXT NOT NULL,
        pass INTEGER NOT NULL,
        child TEXT NOT NULL,
        PRIMARY KEY (target, pass, child)
    )",
    ),
    // Runs: the plan and where the run stands; `sources` and `events` count the sources that
    // joined it directly.
    (
        TableGroup::Run,
        "CREATE TABLE IF NOT EXISTS gesta_run (
        id INTEGER PRIMARY KEY CHECK (id = 1),
        plan TEXT NOT NULL,
        state TEXT NOT NULL,
        pass INTEGER NOT NULL,
        began INTEGER NOT NULL,
        finished INTEGER,
        sources INTEGER NOT NULL DEFAULT 0,
        events INTEGER NOT NULL DEFAULT 0,
        keys INTEGER NOT NULL DEFAULT 0
    )",
    ),
    // Runs: sources that joined it and have not reported.
    (
        TableGroup::Run,
        "CREATE TABLE IF NOT EXISTS gesta_late (
        source TEXT PRIMARY KEY
    )",
    ),
    // Directory nodes: a rewrite run's input, kept for instances listed after its pass.
    (
        TableGroup::Directory,
        "CREATE TABLE IF NOT EXISTS gesta_run_input (
        target TEXT PRIMARY KEY,
        input TEXT NOT NULL
    )",
    ),
    // Directory nodes and runs: a rewrite run closed here (`closed_at` once every child has
    // answered), and the child nodes its close still waits for.
    (TableGroup::Close, CLOSE),
    (
        TableGroup::Close,
        "CREATE TABLE IF NOT EXISTS gesta_close_waits (
        target TEXT NOT NULL,
        child TEXT NOT NULL,
        PRIMARY KEY (target, child)
    )",
    ),
    // Directory nodes and runs: a rewrite run's failures, per child that reported any: how many,
    // and the first ones (JSON).
    (
        TableGroup::Passes,
        "CREATE TABLE IF NOT EXISTS gesta_run_failed (
        target TEXT NOT NULL,
        pass INTEGER NOT NULL,
        child TEXT NOT NULL,
        failed INTEGER NOT NULL,
        failures TEXT NOT NULL,
        PRIMARY KEY (target, pass, child)
    )",
    ),
    (TableGroup::KeyFloor, KEY_FLOOR),
    // Aggregates and key objects: the data keys of sealed values, by subject (`o:{object}` or
    // `s:{subject}`), each wrapped by the root key `root` names. A forgotten key keeps its subject
    // and `forgotten_at`, and nothing else: a tombstone, kept for good.
    (
        TableGroup::Keys,
        "CREATE TABLE IF NOT EXISTS gesta_keys (
        subject TEXT PRIMARY KEY,
        root TEXT,
        wrapped TEXT,
        forgotten_at INTEGER
    )",
    ),
    // Aggregates, as a decision's primary: each attempt (`tx`, the object's name and its
    // `attempts` counter) and its plan. `held` until the commit point (`committed`) or an abort
    // (`aborted`), when the plan is blanked: it holds the events of every instance. `waiting`
    // counts the participants not yet told the outcome, and the row goes once it reaches 0. While
    // a row is `held`, the instance is held.
    (
        TableGroup::Decisions,
        "CREATE TABLE IF NOT EXISTS gesta_decisions (
        tx TEXT PRIMARY KEY,
        command_id TEXT NOT NULL,
        decision TEXT NOT NULL,
        plan TEXT NOT NULL,
        state TEXT NOT NULL,
        waiting INTEGER NOT NULL,
        at INTEGER NOT NULL
    )",
    ),
    (
        TableGroup::Decisions,
        "CREATE INDEX IF NOT EXISTS gesta_decisions_command ON gesta_decisions (command_id)",
    ),
    // Aggregates, as a decision's participant: the part it prepared for attempt `tx` of
    // `primary`, at its version `version`, until the outcome. At most one row; while it exists,
    // the instance is held.
    (
        TableGroup::Decisions,
        "CREATE TABLE IF NOT EXISTS gesta_intents (
        tx TEXT PRIMARY KEY,
        primary_name TEXT NOT NULL,
        version INTEGER NOT NULL,
        part TEXT NOT NULL,
        at INTEGER NOT NULL
    )",
    ),
    // View keys: the group of each member of a decision the key holds, parked or buffered by a
    // merge, until the group is applied or dead-lettered.
    (
        TableGroup::Park,
        "CREATE TABLE IF NOT EXISTS gesta_grouped (
        source TEXT NOT NULL,
        seq INTEGER NOT NULL,
        tx TEXT NOT NULL,
        grp TEXT NOT NULL,
        PRIMARY KEY (source, seq)
    )",
    ),
    // Aggregates: rewrites of this instance's history, each kept for the receipt retention window
    // so a resend of its id gets the same answer. The input is blanked once it is done or failed.
    (
        TableGroup::Rewrites,
        "CREATE TABLE IF NOT EXISTS gesta_rewrites (
        id TEXT PRIMARY KEY,
        rewrite TEXT NOT NULL,
        input TEXT,
        fingerprint TEXT,
        state TEXT NOT NULL,
        through INTEGER NOT NULL,
        cursor INTEGER NOT NULL,
        changed INTEGER NOT NULL,
        copying TEXT,
        pending_key TEXT,
        state_json TEXT,
        error TEXT,
        token TEXT,
        at INTEGER NOT NULL,
        finished INTEGER
    )",
    ),
    // Aggregates: the new row of each event the running rewrite changed, by seq, so its copies
    // (outbox, held and dead rows) are rewritten to the very row stored. Cleared when it ends.
    (
        TableGroup::Rewrites,
        "CREATE TABLE IF NOT EXISTS gesta_rewrite_changes (
        seq INTEGER PRIMARY KEY,
        event TEXT NOT NULL
    )",
    ),
    // Aggregates: each view key the running rewrite sent a notice of what it changed, told once
    // more when the rewrite has no more to say. Cleared when it ends.
    (
        TableGroup::Rewrites,
        "CREATE TABLE IF NOT EXISTS gesta_rewrite_reached (
        id INTEGER PRIMARY KEY,
        target TEXT NOT NULL UNIQUE
    )",
    ),
    // Aggregates: the instance's compactions. `base`: the version the latest roll-up was computed
    // at; the state is the fold of the events after it. `rolled`: that roll-up's last position.
    // `removed`: the events handed to the keeper and removed. `attempts`, `error`: the keeper's
    // failures in a row, or why the last automatic roll-up was refused, at version `refused`.
    (
        TableGroup::Compaction,
        "CREATE TABLE IF NOT EXISTS gesta_compaction (
        id INTEGER PRIMARY KEY CHECK (id = 1),
        base INTEGER NOT NULL DEFAULT 0,
        rolled INTEGER NOT NULL DEFAULT 0,
        removed INTEGER NOT NULL DEFAULT 0,
        attempts INTEGER NOT NULL DEFAULT 0,
        refused INTEGER NOT NULL DEFAULT 0,
        error TEXT
    )",
    ),
    // Aggregates: the base each route started from, for a route first seen on an instance already
    // compacted. It never hears an event at or below it, and hears the roll-up computed there.
    (
        TableGroup::Compaction,
        "CREATE TABLE IF NOT EXISTS gesta_route_base (
        target TEXT PRIMARY KEY,
        base INTEGER NOT NULL
    )",
    ),
    // Aggregates: the consumers that hold copies of events the instance removed, each a view key
    // (`view:{View}/{key}`) or a projection (`projection:{Name}`). A rewrite recalls from each.
    (
        TableGroup::Compaction,
        "CREATE TABLE IF NOT EXISTS gesta_holders (
        id INTEGER PRIMARY KEY,
        target TEXT NOT NULL UNIQUE
    )",
    ),
    // View keys: the rewrites of a source to apply to the copies of events it removed, through
    // `through` (`Message::Recall`), in the order heard. `applied`: every copy here was changed,
    // and the segments that may hold others marked. `input` is NULL once nothing is left to
    // change. The row stays while the rewrite is remembered, so one heard again is ignored.
    (
        TableGroup::Recalls,
        "CREATE TABLE IF NOT EXISTS gesta_recalls (
        id INTEGER PRIMARY KEY,
        source TEXT NOT NULL,
        rewrite TEXT NOT NULL,
        name TEXT NOT NULL,
        input TEXT,
        through INTEGER NOT NULL,
        applied INTEGER NOT NULL DEFAULT 0,
        UNIQUE (source, rewrite)
    )",
    ),
    // View keys: the archived inbox segments (`segment`: its `first`) a recall is still to be
    // applied to.
    (
        TableGroup::Recalls,
        "CREATE TABLE IF NOT EXISTS gesta_recall_segments (
        segment INTEGER NOT NULL,
        recall INTEGER NOT NULL,
        PRIMARY KEY (segment, recall)
    )",
    ),
    // Objects with an archive: keys of segment generations nothing refers to any more, deleted
    // by the `garbage` job. A row goes only once the archive confirms the delete.
    (
        TableGroup::Archive,
        "CREATE TABLE IF NOT EXISTS gesta_garbage (
        key TEXT PRIMARY KEY,
        at INTEGER NOT NULL,
        attempts INTEGER NOT NULL DEFAULT 0
    )",
    ),
    // View keys: the sources each archived inbox segment holds, with their lowest and highest
    // seq, written when the segment is planned. A segment with no rows predates schema 8.
    (
        TableGroup::Archive,
        "CREATE TABLE IF NOT EXISTS gesta_segment_sources (
        log TEXT NOT NULL,
        first INTEGER NOT NULL,
        source TEXT NOT NULL,
        low INTEGER NOT NULL,
        high INTEGER NOT NULL,
        PRIMARY KEY (log, first, source)
    )",
    ),
    // View keys: a source's rewritten event (`low` = `high`, `event` its new version) or dropped
    // range (`event` NULL) that archived inbox segment `segment` (its `first`) may hold, until
    // the key's pass rewrites that segment into its next generation.
    (
        TableGroup::Heard,
        "CREATE TABLE IF NOT EXISTS gesta_rewrite_pending (
        segment INTEGER NOT NULL,
        source TEXT NOT NULL,
        low INTEGER NOT NULL,
        high INTEGER NOT NULL,
        event TEXT,
        PRIMARY KEY (segment, source, low, high)
    )",
    ),
    // View keys: the rewrites of each source the key heard of: how many notices with something
    // to patch it heard, how many of those a swapped pass folded, whether it heard the last
    // (`done`), and, for a delete, the seq through which it has dropped the source's events.
    // A rewrite folded whole moves to `gesta_rewritten_at`.
    (
        TableGroup::Heard,
        "CREATE TABLE IF NOT EXISTS gesta_rewrite_heard (
        source TEXT NOT NULL,
        rewrite TEXT NOT NULL,
        heard INTEGER NOT NULL,
        folded INTEGER NOT NULL DEFAULT 0,
        done INTEGER NOT NULL DEFAULT 0,
        dropped INTEGER NOT NULL DEFAULT 0,
        PRIMARY KEY (source, rewrite)
    )",
    ),
    // Merging view keys: the highest ordinal of a rewrite each feed's source sent a notice of.
    // A pull answer from fewer rewrites was read before it, and is dropped. Cleared with the
    // feeds when the merge finishes.
    (
        TableGroup::Merge,
        "CREATE TABLE IF NOT EXISTS gesta_feed_rewrites (
        source TEXT PRIMARY KEY,
        ordinal INTEGER NOT NULL
    )",
    ),
    // View keys: the refold of a rewrite pass, staged while reads keep the old state.
    (
        TableGroup::Heard,
        "CREATE TABLE IF NOT EXISTS gesta_rewrite_pass (
        id INTEGER PRIMARY KEY CHECK (id = 1),
        through INTEGER NOT NULL,
        state TEXT NOT NULL,
        rewrites TEXT NOT NULL
    )",
    ),
    // View keys: each rewrite a swapped pass covered, for tokens that wait on it, pruned after
    // the receipt retention window.
    (
        TableGroup::Heard,
        "CREATE TABLE IF NOT EXISTS gesta_rewritten_at (
        source TEXT NOT NULL,
        rewrite TEXT NOT NULL,
        at INTEGER NOT NULL,
        PRIMARY KEY (source, rewrite)
    )",
    ),
    // Sources: a lane in trouble. `unavailable` counts failures in a row while its target was
    // away (no attempts); `dead_in_row` dead letters in a row with nothing applied between them,
    // and `open_since` when they opened its breaker (`d1:` and `pg:` lanes). No row: all is well.
    (
        TableGroup::Core,
        "CREATE TABLE IF NOT EXISTS gesta_lanes (
        lane TEXT PRIMARY KEY,
        dead_in_row INTEGER NOT NULL DEFAULT 0,
        unavailable INTEGER NOT NULL DEFAULT 0,
        unavailable_since INTEGER,
        outage_reported INTEGER NOT NULL DEFAULT 0,
        open_since INTEGER,
        stopped_id INTEGER,
        stopped_at INTEGER,
        stopped_error TEXT
    )",
    ),
    // An outage can overlap a stop or an open breaker on the same lane.
    (
        TableGroup::Status,
        "CREATE TABLE IF NOT EXISTS gesta_outages (
        stream TEXT NOT NULL,
        lane TEXT NOT NULL,
        since INTEGER NOT NULL,
        PRIMARY KEY (stream, lane)
    )",
    ),
    // Projections' status objects: each source lane in trouble, `stopped` (`seq` its entry) or
    // `open` (a breaker), as its source reported it.
    (
        TableGroup::Status,
        "CREATE TABLE IF NOT EXISTS gesta_status (
        stream TEXT NOT NULL,
        lane TEXT NOT NULL,
        state TEXT NOT NULL,
        seq INTEGER,
        error TEXT NOT NULL,
        since INTEGER NOT NULL,
        PRIMARY KEY (stream, lane)
    )",
    ),
    // View keys: the relays that joined and are sent each change, until one holds no socket.
    (
        TableGroup::Relays,
        "CREATE TABLE IF NOT EXISTS gesta_relays (
        relay INTEGER PRIMARY KEY
    )",
    ),
    // Partitions: how many partitions the key has, fixed at the first write.
    (
        TableGroup::Split,
        "CREATE TABLE IF NOT EXISTS gesta_split (
        id INTEGER PRIMARY KEY CHECK (id = 1),
        parts INTEGER NOT NULL
    )",
    ),
    // Roots of split views: each partition's last report. The root's own version counts the
    // reports it took.
    (
        TableGroup::Parts,
        "CREATE TABLE IF NOT EXISTS gesta_parts (
        part INTEGER PRIMARY KEY,
        parts INTEGER NOT NULL,
        rev INTEGER NOT NULL,
        version INTEGER NOT NULL,
        rewrites INTEGER NOT NULL,
        merging INTEGER NOT NULL,
        state TEXT NOT NULL,
        at INTEGER NOT NULL
    )",
    ),
    // Everyone: messages that could not be delivered.
    (
        TableGroup::Core,
        "CREATE TABLE IF NOT EXISTS gesta_dead (
        id INTEGER PRIMARY KEY,
        target TEXT NOT NULL,
        body TEXT NOT NULL,
        attempts INTEGER NOT NULL,
        error TEXT NOT NULL,
        at INTEGER NOT NULL
    )",
    ),
];

#[cfg(test)]
mod tests {
    use super::*;

    /// Every kind that stores anything.
    const KINDS: [ObjectKind; 9] = [
        ObjectKind::Aggregate,
        ObjectKind::View,
        ObjectKind::Policy,
        ObjectKind::Directory,
        ObjectKind::Run,
        ObjectKind::Saga,
        ObjectKind::Key,
        ObjectKind::Projection,
        ObjectKind::Part,
    ];

    /// The table an index is on.
    fn indexed_table(statement: &str) -> Option<&str> {
        let rest = statement.strip_prefix("CREATE INDEX IF NOT EXISTS ")?;
        let on = rest.split_once(" ON ")?.1;
        on.split(|c: char| c.is_whitespace() || c == '(').next()
    }

    #[test]
    fn every_statement_creates_a_table_or_an_index_of_its_group() {
        for (group, statement) in STATEMENTS.iter().chain(INDEXES) {
            let table = created_table(statement)
                .or_else(|| indexed_table(statement))
                .unwrap_or_else(|| panic!("neither a table nor an index: {statement}"));
            assert_eq!(TableGroup::of_table(table), Some(*group), "{statement}");
        }
    }

    #[test]
    fn every_table_is_created_once() {
        let mut tables: Vec<&str> =
            STATEMENTS.iter().filter_map(|(_, s)| created_table(s)).collect();
        let count = tables.len();
        tables.sort_unstable();
        tables.dedup();
        assert_eq!(tables.len(), count);
    }

    #[test]
    fn every_group_holds_a_table_and_belongs_to_a_kind() {
        for group in TableGroup::ALL {
            assert!(
                STATEMENTS.iter().any(|(g, s)| *g == group && created_table(s).is_some()),
                "{group:?} holds no table"
            );
            assert!(
                KINDS.iter().any(|kind| {
                    let (eager, lazy) = groups(*kind);
                    eager.union(lazy).has(group)
                }),
                "{group:?} belongs to no kind"
            );
        }
    }

    #[test]
    fn a_kind_creates_its_core_on_first_touch_and_each_group_one_way() {
        for kind in KINDS {
            let (eager, lazy) = groups(kind);
            assert!(eager.has(TableGroup::Core), "{kind:?}");
            assert_eq!(eager.0 & lazy.0, 0, "{kind:?}");
        }
    }

    #[test]
    fn an_upgrade_names_the_group_of_the_table_it_changes() {
        for (_, statements) in UPGRADES {
            for (group, statement) in *statements {
                let table = statement
                    .split_whitespace()
                    .find(|word| word.starts_with("gesta_"))
                    .unwrap_or_else(|| panic!("no table: {statement}"));
                let table = if table == "gesta_outbox_target" { "gesta_outbox" } else { table };
                assert_eq!(TableGroup::of_table(table), Some(*group), "{statement}");
            }
        }
    }
    #[test]
    fn an_upgrade_runs_only_on_the_groups_an_object_holds() {
        // A table newer than the object was just created at the current shape.
        let altered = |from: u32, table: &str| {
            upgrades(from, TableGroups::all()).any(|statement| statement.contains(table))
        };
        assert!([0, 8, 11].iter().all(|from| !altered(*from, "gesta_lanes ")));
        assert!([9, 10].iter().all(|from| altered(*from, "gesta_lanes ")));
        assert!((0..4).all(|from| !altered(from, "gesta_pass ")));
        assert!((4..12).all(|from| altered(from, "gesta_pass ")));
        assert_eq!(upgrades(SCHEMA_VERSION, TableGroups::all()).count(), 0);
        // A view holds no log: an upgrade of the log's tables is not its to run.
        let (view, _) = groups(ObjectKind::View);
        let run: Vec<_> = upgrades(0, view).collect();
        assert!(!run.is_empty());
        assert!(run.iter().all(|statement| !statement.contains("gesta_receipts")), "{run:?}");
        let (aggregate, _) = groups(ObjectKind::Aggregate);
        assert!(upgrades(0, aggregate).any(|statement| statement.contains("gesta_receipts")));
    }
}
