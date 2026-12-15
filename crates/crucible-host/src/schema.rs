/// Version of the per-object table layout, stored in `crucible_meta.schema`.
pub const SCHEMA_VERSION: u32 = 7;

/// What brings an object at an older schema up to date: (version reached, statements). The
/// `CREATE` statements below already have the newest layout, so a new object needs none of them.
///
/// Tables an upgrade adds need no statement here: `CREATE TABLE IF NOT EXISTS` runs first.
pub(crate) const UPGRADES: &[(u32, &[&str])] = &[
    (2, &["ALTER TABLE crucible_receipts ADD COLUMN token TEXT NOT NULL DEFAULT ''"]),
    // Causal stamps. Events stored before them keep 0, which reads as their `at`.
    (
        3,
        &[
            "ALTER TABLE crucible_meta ADD COLUMN hlc INTEGER NOT NULL DEFAULT 0",
            "ALTER TABLE crucible_events ADD COLUMN hlc INTEGER NOT NULL DEFAULT 0",
            "ALTER TABLE crucible_receipts ADD COLUMN hlc INTEGER NOT NULL DEFAULT 0",
        ],
    ),
    // Catch-up cursors. The upgrade also marks every route of the running build live
    // (`Object::prepare`): history before it reached the consumers that existed then.
    (4, &[]),
    // Lanes: every row staged before them is a delivery, in the lane to its target.
    (
        5,
        &[
            "ALTER TABLE crucible_outbox ADD COLUMN lane TEXT NOT NULL DEFAULT ''",
            "UPDATE crucible_outbox SET lane = target",
            "DROP INDEX IF EXISTS crucible_outbox_target",
        ],
    ),
    // Keys of sealed values: a new table, created above. A saga's cleanup job, `forget` until
    // then, is `retire`: forgetting is what M12 does to a subject.
    (6, &["UPDATE crucible_jobs SET name = 'retire' WHERE name = 'forget'"]),
    // Decisions: three new tables, created above, a counter of attempts, the receipt's parts,
    // and each event's decision.
    (
        7,
        &[
            "ALTER TABLE crucible_meta ADD COLUMN attempts INTEGER NOT NULL DEFAULT 0",
            "ALTER TABLE crucible_receipts ADD COLUMN parts TEXT NOT NULL DEFAULT ''",
            "ALTER TABLE crucible_events ADD COLUMN decision TEXT",
        ],
    ),
];

/// Run after [`STATEMENTS`] and any upgrade, on every object: what needs the newest columns.
pub(crate) const INDEXES: &[&str] =
    &["CREATE INDEX IF NOT EXISTS crucible_outbox_lane ON crucible_outbox (lane, id)"];

/// Run one at a time (Durable Objects bind parameters only to the last statement of a batch).
pub(crate) const STATEMENTS: &[&str] = &[
    // Exactly one row: who this object is and its current (snapshot) state.
    "CREATE TABLE IF NOT EXISTS crucible_meta (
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
        attempts INTEGER NOT NULL DEFAULT 0
    )",
    // Aggregates: the event log. `seq` is the stream position, starting at 1.
    "CREATE TABLE IF NOT EXISTS crucible_events (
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
    // Aggregates: accepted commands by id, so a resend returns the original receipt (and its
    // consistency token). Pruned after the retention window.
    "CREATE TABLE IF NOT EXISTS crucible_receipts (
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
    "CREATE INDEX IF NOT EXISTS crucible_receipts_at ON crucible_receipts (at)",
    // Everyone: messages staged in the same transaction as the change that caused them, each in
    // a lane delivered in order (by `id`) and due when its head is (`next_at`). A delivery's lane
    // is its target. Lanes starting with `~` are local: the object runs them itself, one step
    // each. `~timer:{key}` holds one timer, its message for `target` (often the object itself);
    // `~local`, a saga's outcomes. Indexed by `(lane, id)` ([`INDEXES`]).
    "CREATE TABLE IF NOT EXISTS crucible_outbox (
        id INTEGER PRIMARY KEY,
        target TEXT NOT NULL,
        body TEXT NOT NULL,
        attempts INTEGER NOT NULL DEFAULT 0,
        next_at INTEGER NOT NULL,
        last_error TEXT,
        lane TEXT NOT NULL DEFAULT ''
    )",
    // Consumers: highest sequence applied per source stream (redelivery dedupe).
    "CREATE TABLE IF NOT EXISTS crucible_checkpoints (
        source TEXT PRIMARY KEY,
        seq INTEGER NOT NULL
    )",
    // Views: every event applied, in arrival order, so a REV bump can refold locally. `id` is the
    // view's version after applying it, so ids are never reused once older rows are archived.
    "CREATE TABLE IF NOT EXISTS crucible_inbox (
        id INTEGER PRIMARY KEY,
        source TEXT NOT NULL,
        seq INTEGER NOT NULL,
        event TEXT NOT NULL,
        UNIQUE (source, seq)
    )",
    // Everyone: named jobs multiplexed onto the object's single alarm.
    "CREATE TABLE IF NOT EXISTS crucible_jobs (
        name TEXT PRIMARY KEY,
        due_at INTEGER NOT NULL
    )",
    // Aggregates and views: runs of the oldest log rows (`events` or `inbox`) sealed into the
    // archive. A row is written `pending` before its segment is uploaded and becomes `sealed`, in
    // the same transaction that deletes the rows it holds, once the upload has succeeded.
    "CREATE TABLE IF NOT EXISTS crucible_segments (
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
    // A refold in progress (after a `STATE_REV` or view `REV` bump too large to refold in one
    // transaction): the state folded so far, through log position `through`, for revision `rev`.
    "CREATE TABLE IF NOT EXISTS crucible_refold (
        id INTEGER PRIMARY KEY CHECK (id = 1),
        rev INTEGER NOT NULL,
        through INTEGER NOT NULL,
        state TEXT NOT NULL
    )",
    // Aggregates: one catch-up cursor per route (a view or projection this instance delivers to,
    // `view:{Name}` or `projection:{Name}`). `lagging`: history is missing there; discovery has
    // read it through position `through`, and commits drop their deliveries to it. `holding` and
    // `live`: every event through version `seq` has been routed (`holding` keeps those after
    // `through` in `crucible_held`).
    // `staged`: the last outbox row discovery staged for it, until delivered; `discovered`: the
    // events discovery routed to it.
    "CREATE TABLE IF NOT EXISTS crucible_routed (
        target TEXT PRIMARY KEY,
        state TEXT NOT NULL,
        seq INTEGER NOT NULL,
        through INTEGER NOT NULL,
        staged INTEGER NOT NULL DEFAULT 0,
        discovered INTEGER NOT NULL DEFAULT 0
    )",
    // Aggregates: when the instance queued its listing in the directory.
    "CREATE TABLE IF NOT EXISTS crucible_listed (
        id INTEGER PRIMARY KEY CHECK (id = 1),
        at INTEGER NOT NULL
    )",
    // Aggregates: who waits for a report once a route has caught up: a directory node for a run's
    // pass, or (pass 0) the run itself, joined by this instance. `go`: a merge target's go pass
    // (or a `Settled`, sender ''): send `Go` to the keys fed or held for once caught up, and
    // report once each has merged.
    "CREATE TABLE IF NOT EXISTS crucible_pokes (
        target TEXT NOT NULL,
        pass INTEGER NOT NULL,
        sender TEXT NOT NULL,
        go INTEGER NOT NULL DEFAULT 0,
        PRIMARY KEY (target, pass, sender)
    )",
    // Aggregates: the keys of a merge target this instance fed history to (`pushed` events, the
    // last `last_pushed`; `more` if it stopped at the feed page), until each answers `Merged`.
    // `go`: `Go` sent.
    "CREATE TABLE IF NOT EXISTS crucible_fed (
        target TEXT NOT NULL,
        key TEXT NOT NULL,
        pushed INTEGER NOT NULL DEFAULT 0,
        last_pushed INTEGER NOT NULL DEFAULT 0,
        more INTEGER NOT NULL DEFAULT 0,
        go INTEGER NOT NULL DEFAULT 0,
        PRIMARY KEY (target, key)
    )",
    // Aggregates: deliveries to a merge target's keys made while the route holds, in order. They
    // move to the outbox when the barrier has passed.
    "CREATE TABLE IF NOT EXISTS crucible_held (
        id INTEGER PRIMARY KEY,
        route TEXT NOT NULL,
        target TEXT NOT NULL,
        body TEXT NOT NULL
    )",
    // View keys: where the merge stands (`waiting`, `merging`, `done`; no row: `new`), and
    // whether the run was told the key is hot.
    "CREATE TABLE IF NOT EXISTS crucible_merging (
        id INTEGER PRIMARY KEY CHECK (id = 1),
        state TEXT NOT NULL,
        hot INTEGER NOT NULL DEFAULT 0
    )",
    // View keys: each source's feed. History through `cursor` was pushed or pulled; `until` (from
    // `FeedEnd`) is where it ends; `more`: history after `cursor` is still to pull.
    "CREATE TABLE IF NOT EXISTS crucible_feeds (
        source TEXT PRIMARY KEY,
        until INTEGER,
        cursor INTEGER NOT NULL DEFAULT 0,
        more INTEGER NOT NULL DEFAULT 0
    )",
    // View keys: the sources that sent `Go`, to answer `Merged`.
    "CREATE TABLE IF NOT EXISTS crucible_gos (
        source TEXT PRIMARY KEY
    )",
    // View keys: events buffered for the merge, history (from feeds and pulls) and live (arriving
    // while the key waits or merges), applied in `(hlc, source, seq)` order.
    "CREATE TABLE IF NOT EXISTS crucible_merge (
        source TEXT NOT NULL,
        seq INTEGER NOT NULL,
        hlc INTEGER NOT NULL,
        history INTEGER NOT NULL,
        event TEXT NOT NULL,
        PRIMARY KEY (source, seq)
    )",
    "CREATE INDEX IF NOT EXISTS crucible_merge_order ON crucible_merge (hlc, source, seq)",
    // View keys: the marks of buffered live deliveries, applied with them.
    "CREATE TABLE IF NOT EXISTS crucible_merge_marks (
        source TEXT NOT NULL,
        seq INTEGER NOT NULL,
        marks TEXT NOT NULL,
        PRIMARY KEY (source, seq)
    )",
    // View keys: events parked until their causes are applied (`object::park`), released by
    // stamp.
    "CREATE TABLE IF NOT EXISTS crucible_parked (
        source TEXT NOT NULL,
        seq INTEGER NOT NULL,
        hlc INTEGER NOT NULL,
        event TEXT NOT NULL,
        marks TEXT NOT NULL,
        at INTEGER NOT NULL,
        PRIMARY KEY (source, seq)
    )",
    "CREATE INDEX IF NOT EXISTS crucible_parked_order ON crucible_parked (hlc, source, seq)",
    // View keys: events that will never be applied here, and why: dead-lettered on their way
    // (the source said so), or here, waiting on such an event. Applying one deletes its row.
    "CREATE TABLE IF NOT EXISTS crucible_skipped (
        source TEXT NOT NULL,
        seq INTEGER NOT NULL,
        error TEXT NOT NULL,
        PRIMARY KEY (source, seq)
    )",
    // Directory nodes: per merge target, `asked` (this leaf sent the run `Begin`) or `passed`
    // (the run's barrier has passed).
    "CREATE TABLE IF NOT EXISTS crucible_barrier (
        target TEXT PRIMARY KEY,
        state TEXT NOT NULL
    )",
    // Runs: keys reported hot.
    "CREATE TABLE IF NOT EXISTS crucible_hot (
        key TEXT PRIMARY KEY,
        feeds INTEGER NOT NULL
    )",
    // Directory nodes: the instances listed here.
    "CREATE TABLE IF NOT EXISTS crucible_dir (
        id TEXT PRIMARY KEY
    )",
    // Directory nodes and runs: the passes served, where to report them, and what they found.
    "CREATE TABLE IF NOT EXISTS crucible_pass (
        target TEXT NOT NULL,
        pass INTEGER NOT NULL,
        parent TEXT NOT NULL,
        began INTEGER NOT NULL,
        finished INTEGER,
        sources INTEGER NOT NULL DEFAULT 0,
        events INTEGER NOT NULL DEFAULT 0,
        keys INTEGER NOT NULL DEFAULT 0,
        go INTEGER NOT NULL DEFAULT 0,
        PRIMARY KEY (target, pass)
    )",
    // ... and the children and instances each pass still waits for.
    "CREATE TABLE IF NOT EXISTS crucible_waits (
        target TEXT NOT NULL,
        pass INTEGER NOT NULL,
        child TEXT NOT NULL,
        PRIMARY KEY (target, pass, child)
    )",
    // Runs: the plan and where the run stands; `sources` and `events` count the sources that
    // joined it directly.
    "CREATE TABLE IF NOT EXISTS crucible_run (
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
    // Runs: sources that joined it and have not reported.
    "CREATE TABLE IF NOT EXISTS crucible_late (
        source TEXT PRIMARY KEY
    )",
    // Aggregates and key objects: the data keys of sealed values, by subject (`o:{object}` or
    // `s:{subject}`), each wrapped by the root key `root` names. A forgotten key keeps its subject
    // and `forgotten_at`, and nothing else: a tombstone, kept for good.
    "CREATE TABLE IF NOT EXISTS crucible_keys (
        subject TEXT PRIMARY KEY,
        root TEXT,
        wrapped TEXT,
        forgotten_at INTEGER
    )",
    // Aggregates, as a decision's primary: each attempt (`tx`, the object's name and its
    // `attempts` counter) and its plan. `held` until the commit point (`committed`) or an abort
    // (`aborted`); `waiting` counts the participants not yet told the outcome, and the row goes
    // once it reaches 0. While a row is `held`, the instance is held.
    "CREATE TABLE IF NOT EXISTS crucible_decisions (
        tx TEXT PRIMARY KEY,
        command_id TEXT NOT NULL,
        decision TEXT NOT NULL,
        plan TEXT NOT NULL,
        state TEXT NOT NULL,
        waiting INTEGER NOT NULL,
        at INTEGER NOT NULL
    )",
    "CREATE INDEX IF NOT EXISTS crucible_decisions_command ON crucible_decisions (command_id)",
    // Aggregates, as a decision's participant: the part it prepared for attempt `tx` of
    // `primary`, at its version `version`, until the outcome. At most one row; while it exists,
    // the instance is held.
    "CREATE TABLE IF NOT EXISTS crucible_intents (
        tx TEXT PRIMARY KEY,
        primary_name TEXT NOT NULL,
        version INTEGER NOT NULL,
        part TEXT NOT NULL,
        at INTEGER NOT NULL
    )",
    // View keys: the group of each member of a decision the key holds, parked or buffered by a
    // merge, until the group is applied or dead-lettered.
    "CREATE TABLE IF NOT EXISTS crucible_grouped (
        source TEXT NOT NULL,
        seq INTEGER NOT NULL,
        tx TEXT NOT NULL,
        grp TEXT NOT NULL,
        PRIMARY KEY (source, seq)
    )",
    // Everyone: messages that could not be delivered.
    "CREATE TABLE IF NOT EXISTS crucible_dead (
        id INTEGER PRIMARY KEY,
        target TEXT NOT NULL,
        body TEXT NOT NULL,
        attempts INTEGER NOT NULL,
        error TEXT NOT NULL,
        at INTEGER NOT NULL
    )",
];
