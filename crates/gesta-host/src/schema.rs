/// Version of the per-object table layout, stored in `gesta_meta.schema`.
pub const SCHEMA_VERSION: u32 = 11;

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

/// What brings an object at an older schema up to date: (source versions, statements). The
/// `CREATE` statements below already have the newest layout, so a new object needs none of them.
///
/// Tables an upgrade adds need no statement here: `CREATE TABLE IF NOT EXISTS` runs first.
pub(crate) const UPGRADES: &[(std::ops::Range<u32>, &[&str])] = &[
    (0..2, &["ALTER TABLE gesta_receipts ADD COLUMN token TEXT NOT NULL DEFAULT ''"]),
    // Causal stamps. Events stored before them keep 0, which reads as their `at`.
    (
        0..3,
        &[
            "ALTER TABLE gesta_meta ADD COLUMN hlc INTEGER NOT NULL DEFAULT 0",
            "ALTER TABLE gesta_events ADD COLUMN hlc INTEGER NOT NULL DEFAULT 0",
            "ALTER TABLE gesta_receipts ADD COLUMN hlc INTEGER NOT NULL DEFAULT 0",
        ],
    ),
    // Catch-up cursors. The upgrade also marks every route of the running build live
    // (`Object::prepare`): history before it reached the consumers that existed then.
    (0..4, &[]),
    // Lanes: every row staged before them is a delivery, in the lane to its target.
    (
        0..5,
        &[
            "ALTER TABLE gesta_outbox ADD COLUMN lane TEXT NOT NULL DEFAULT ''",
            "UPDATE gesta_outbox SET lane = target",
            "DROP INDEX IF EXISTS gesta_outbox_target",
        ],
    ),
    // Keys of sealed values: a new table, created above. A saga's cleanup job, `forget` until
    // then, is `retire`: forgetting is what M12 does to a subject.
    (0..6, &["UPDATE gesta_jobs SET name = 'retire' WHERE name = 'forget'"]),
    // Decisions: three new tables, created above, a counter of attempts, the receipt's parts,
    // and each event's decision.
    (
        0..7,
        &[
            "ALTER TABLE gesta_meta ADD COLUMN attempts INTEGER NOT NULL DEFAULT 0",
            "ALTER TABLE gesta_receipts ADD COLUMN parts TEXT NOT NULL DEFAULT ''",
            "ALTER TABLE gesta_events ADD COLUMN decision TEXT",
        ],
    ),
    // Rewriting history: nine new tables, created above, an aggregate's floor (a delete's) and a
    // count of the rewrites the state has folded in. `gesta_meta` is the only table old enough
    // to alter: it is as old as schema 1.
    (
        0..8,
        &[
            "ALTER TABLE gesta_meta ADD COLUMN floor INTEGER NOT NULL DEFAULT 0",
            "ALTER TABLE gesta_meta ADD COLUMN rewrites INTEGER NOT NULL DEFAULT 0",
        ],
    ),
    // Before v9 there was no gesta_lanes. STATEMENTS just created it with both columns.
    (
        9..11,
        &[
            "ALTER TABLE gesta_lanes ADD COLUMN unavailable_since INTEGER",
            "ALTER TABLE gesta_lanes ADD COLUMN outage_reported INTEGER NOT NULL DEFAULT 0",
        ],
    ),
];

/// Run after [`STATEMENTS`] and any upgrade, on every object: what needs the newest columns.
pub(crate) const INDEXES: &[&str] = &[
    "CREATE INDEX IF NOT EXISTS gesta_outbox_lane ON gesta_outbox (lane, id)",
    // The rewrite in progress, asked by every command and drain: partial, so it holds one row at
    // most. A query uses it only if it repeats this `WHERE` word for word.
    "CREATE INDEX IF NOT EXISTS gesta_rewrites_active ON gesta_rewrites (id)
     WHERE state NOT IN ('done', 'failed')",
];

/// Run one at a time (Durable Objects bind parameters only to the last statement of a batch).
pub(crate) const STATEMENTS: &[&str] = &[
    // Exactly one row: who this object is and its current (snapshot) state.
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
    // Aggregates: the event log. `seq` is the stream position, starting at 1.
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
    // Aggregates: accepted commands by id, so a resend returns the original receipt (and its
    // consistency token). Pruned after the retention window.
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
    "CREATE INDEX IF NOT EXISTS gesta_receipts_at ON gesta_receipts (at)",
    // Everyone: messages staged in the same transaction as the change that caused them, each in
    // a lane delivered in order (by `id`) and due when its head is (`next_at`). A delivery's lane
    // is its target. Lanes starting with `~` are local: the object runs them itself, one step
    // each. `~timer:{key}` holds one timer, its message for `target` (often the object itself);
    // `~local`, a saga's outcomes. Indexed by `(lane, id)` ([`INDEXES`]).
    "CREATE TABLE IF NOT EXISTS gesta_outbox (
        id INTEGER PRIMARY KEY,
        target TEXT NOT NULL,
        body TEXT NOT NULL,
        attempts INTEGER NOT NULL DEFAULT 0,
        next_at INTEGER NOT NULL,
        last_error TEXT,
        lane TEXT NOT NULL DEFAULT ''
    )",
    // Consumers: highest sequence applied per source stream (redelivery dedupe).
    "CREATE TABLE IF NOT EXISTS gesta_checkpoints (
        source TEXT PRIMARY KEY,
        seq INTEGER NOT NULL
    )",
    // Views: every event applied, in arrival order, so a REV bump can refold locally. `id` is the
    // view's version after applying it, so ids are never reused once older rows are archived.
    "CREATE TABLE IF NOT EXISTS gesta_inbox (
        id INTEGER PRIMARY KEY,
        source TEXT NOT NULL,
        seq INTEGER NOT NULL,
        event TEXT NOT NULL,
        UNIQUE (source, seq)
    )",
    // Everyone: named jobs multiplexed onto the object's single alarm.
    "CREATE TABLE IF NOT EXISTS gesta_jobs (
        name TEXT PRIMARY KEY,
        due_at INTEGER NOT NULL
    )",
    // Aggregates and views: runs of the oldest log rows (`events` or `inbox`) sealed into the
    // archive. A row is written `pending` before its segment is uploaded and becomes `sealed`, in
    // the same transaction that deletes the rows it holds, once the upload has succeeded.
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
    // A refold in progress (after a `STATE_REV` or view `REV` bump too large to refold in one
    // transaction): the state folded so far, through log position `through`, for revision `rev`.
    "CREATE TABLE IF NOT EXISTS gesta_refold (
        id INTEGER PRIMARY KEY CHECK (id = 1),
        rev INTEGER NOT NULL,
        through INTEGER NOT NULL,
        state TEXT NOT NULL
    )",
    // Aggregates: one catch-up cursor per route (a view or projection this instance delivers to,
    // `view:{Name}` or `projection:{Name}`). `lagging`: history is missing there; discovery has
    // read it through position `through`, and commits drop their deliveries to it. `holding` and
    // `live`: every event through version `seq` has been routed (`holding` keeps those after
    // `through` in `gesta_held`).
    // `staged`: the last outbox row discovery staged for it, until delivered; `discovered`: the
    // events discovery routed to it.
    "CREATE TABLE IF NOT EXISTS gesta_routed (
        target TEXT PRIMARY KEY,
        state TEXT NOT NULL,
        seq INTEGER NOT NULL,
        through INTEGER NOT NULL,
        staged INTEGER NOT NULL DEFAULT 0,
        discovered INTEGER NOT NULL DEFAULT 0
    )",
    // Aggregates: when the instance queued its listing in the directory.
    "CREATE TABLE IF NOT EXISTS gesta_listed (
        id INTEGER PRIMARY KEY CHECK (id = 1),
        at INTEGER NOT NULL
    )",
    // Aggregates: who waits for a report once a route has caught up: a directory node for a run's
    // pass, or (pass 0) the run itself, joined by this instance. `go`: a merge target's go pass
    // (or a `Settled`, sender ''): send `Go` to the keys fed or held for once caught up, and
    // report once each has merged.
    "CREATE TABLE IF NOT EXISTS gesta_pokes (
        target TEXT NOT NULL,
        pass INTEGER NOT NULL,
        sender TEXT NOT NULL,
        go INTEGER NOT NULL DEFAULT 0,
        PRIMARY KEY (target, pass, sender)
    )",
    // Aggregates: the keys of a merge target this instance fed history to (`pushed` events, the
    // last `last_pushed`; `more` if it stopped at the feed page), until each answers `Merged`.
    // `go`: `Go` sent.
    "CREATE TABLE IF NOT EXISTS gesta_fed (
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
    "CREATE TABLE IF NOT EXISTS gesta_held (
        id INTEGER PRIMARY KEY,
        route TEXT NOT NULL,
        target TEXT NOT NULL,
        body TEXT NOT NULL
    )",
    // View keys: where the merge stands (`waiting`, `merging`, `done`; no row: `new`), and
    // whether the run was told the key is hot.
    "CREATE TABLE IF NOT EXISTS gesta_merging (
        id INTEGER PRIMARY KEY CHECK (id = 1),
        state TEXT NOT NULL,
        hot INTEGER NOT NULL DEFAULT 0
    )",
    // View keys: each source's feed. History through `cursor` was pushed or pulled; `until` (from
    // `FeedEnd`) is where it ends; `more`: history after `cursor` is still to pull.
    "CREATE TABLE IF NOT EXISTS gesta_feeds (
        source TEXT PRIMARY KEY,
        until INTEGER,
        cursor INTEGER NOT NULL DEFAULT 0,
        more INTEGER NOT NULL DEFAULT 0
    )",
    // View keys: the sources that sent `Go`, to answer `Merged`.
    "CREATE TABLE IF NOT EXISTS gesta_gos (
        source TEXT PRIMARY KEY
    )",
    // View keys: events buffered for the merge, history (from feeds and pulls) and live (arriving
    // while the key waits or merges), applied in `(hlc, source, seq)` order.
    "CREATE TABLE IF NOT EXISTS gesta_merge (
        source TEXT NOT NULL,
        seq INTEGER NOT NULL,
        hlc INTEGER NOT NULL,
        history INTEGER NOT NULL,
        event TEXT NOT NULL,
        PRIMARY KEY (source, seq)
    )",
    "CREATE INDEX IF NOT EXISTS gesta_merge_order ON gesta_merge (hlc, source, seq)",
    // View keys: the marks of buffered live deliveries, applied with them.
    "CREATE TABLE IF NOT EXISTS gesta_merge_marks (
        source TEXT NOT NULL,
        seq INTEGER NOT NULL,
        marks TEXT NOT NULL,
        PRIMARY KEY (source, seq)
    )",
    // View keys: events parked until their causes are applied (`object::park`), released by
    // stamp.
    "CREATE TABLE IF NOT EXISTS gesta_parked (
        source TEXT NOT NULL,
        seq INTEGER NOT NULL,
        hlc INTEGER NOT NULL,
        event TEXT NOT NULL,
        marks TEXT NOT NULL,
        at INTEGER NOT NULL,
        PRIMARY KEY (source, seq)
    )",
    "CREATE INDEX IF NOT EXISTS gesta_parked_order ON gesta_parked (hlc, source, seq)",
    // View keys: events that will never be applied here, and why: dead-lettered on their way
    // (the source said so), or here, waiting on such an event. Applying one deletes its row.
    "CREATE TABLE IF NOT EXISTS gesta_skipped (
        source TEXT NOT NULL,
        seq INTEGER NOT NULL,
        error TEXT NOT NULL,
        PRIMARY KEY (source, seq)
    )",
    // Directory nodes: per merge target, `asked` (this leaf sent the run `Begin`) or `passed`
    // (the run's barrier has passed).
    "CREATE TABLE IF NOT EXISTS gesta_barrier (
        target TEXT PRIMARY KEY,
        state TEXT NOT NULL
    )",
    // Runs: keys reported hot.
    "CREATE TABLE IF NOT EXISTS gesta_hot (
        key TEXT PRIMARY KEY,
        feeds INTEGER NOT NULL
    )",
    // Directory nodes: the instances listed here.
    "CREATE TABLE IF NOT EXISTS gesta_dir (
        id TEXT PRIMARY KEY
    )",
    // Directory nodes and runs: the passes served, where to report them, and what they found.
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
        PRIMARY KEY (target, pass)
    )",
    // ... and the children and instances each pass still waits for.
    "CREATE TABLE IF NOT EXISTS gesta_waits (
        target TEXT NOT NULL,
        pass INTEGER NOT NULL,
        child TEXT NOT NULL,
        PRIMARY KEY (target, pass, child)
    )",
    // Runs: the plan and where the run stands; `sources` and `events` count the sources that
    // joined it directly.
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
    // Runs: sources that joined it and have not reported.
    "CREATE TABLE IF NOT EXISTS gesta_late (
        source TEXT PRIMARY KEY
    )",
    // Directory nodes: a rewrite run's input, kept for instances listed after its pass.
    "CREATE TABLE IF NOT EXISTS gesta_run_input (
        target TEXT PRIMARY KEY,
        input TEXT NOT NULL
    )",
    CLOSE,
    "CREATE TABLE IF NOT EXISTS gesta_close_waits (
        target TEXT NOT NULL,
        child TEXT NOT NULL,
        PRIMARY KEY (target, child)
    )",
    // Directory nodes and runs: a rewrite run's failures, per child that reported any: how many,
    // and the first ones (JSON).
    "CREATE TABLE IF NOT EXISTS gesta_run_failed (
        target TEXT NOT NULL,
        pass INTEGER NOT NULL,
        child TEXT NOT NULL,
        failed INTEGER NOT NULL,
        failures TEXT NOT NULL,
        PRIMARY KEY (target, pass, child)
    )",
    KEY_FLOOR,
    // Aggregates and key objects: the data keys of sealed values, by subject (`o:{object}` or
    // `s:{subject}`), each wrapped by the root key `root` names. A forgotten key keeps its subject
    // and `forgotten_at`, and nothing else: a tombstone, kept for good.
    "CREATE TABLE IF NOT EXISTS gesta_keys (
        subject TEXT PRIMARY KEY,
        root TEXT,
        wrapped TEXT,
        forgotten_at INTEGER
    )",
    // Aggregates, as a decision's primary: each attempt (`tx`, the object's name and its
    // `attempts` counter) and its plan. `held` until the commit point (`committed`) or an abort
    // (`aborted`); `waiting` counts the participants not yet told the outcome, and the row goes
    // once it reaches 0. While a row is `held`, the instance is held.
    "CREATE TABLE IF NOT EXISTS gesta_decisions (
        tx TEXT PRIMARY KEY,
        command_id TEXT NOT NULL,
        decision TEXT NOT NULL,
        plan TEXT NOT NULL,
        state TEXT NOT NULL,
        waiting INTEGER NOT NULL,
        at INTEGER NOT NULL
    )",
    "CREATE INDEX IF NOT EXISTS gesta_decisions_command ON gesta_decisions (command_id)",
    // Aggregates, as a decision's participant: the part it prepared for attempt `tx` of
    // `primary`, at its version `version`, until the outcome. At most one row; while it exists,
    // the instance is held.
    "CREATE TABLE IF NOT EXISTS gesta_intents (
        tx TEXT PRIMARY KEY,
        primary_name TEXT NOT NULL,
        version INTEGER NOT NULL,
        part TEXT NOT NULL,
        at INTEGER NOT NULL
    )",
    // View keys: the group of each member of a decision the key holds, parked or buffered by a
    // merge, until the group is applied or dead-lettered.
    "CREATE TABLE IF NOT EXISTS gesta_grouped (
        source TEXT NOT NULL,
        seq INTEGER NOT NULL,
        tx TEXT NOT NULL,
        grp TEXT NOT NULL,
        PRIMARY KEY (source, seq)
    )",
    // Aggregates: rewrites of this instance's history, each kept for the receipt retention window
    // so a resend of its id gets the same answer. The input is blanked once it is done or failed.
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
    // Aggregates: the new row of each event the running rewrite changed, by seq, so its copies
    // (outbox, held and dead rows) are rewritten to the very row stored. Cleared when it ends.
    "CREATE TABLE IF NOT EXISTS gesta_rewrite_changes (
        seq INTEGER PRIMARY KEY,
        event TEXT NOT NULL
    )",
    // Aggregates: each view key the running rewrite sent a notice of what it changed, told once
    // more when the rewrite has no more to say. Cleared when it ends.
    "CREATE TABLE IF NOT EXISTS gesta_rewrite_reached (
        id INTEGER PRIMARY KEY,
        target TEXT NOT NULL UNIQUE
    )",
    // Objects with an archive: keys of segment generations nothing refers to any more, deleted
    // by the `garbage` job. A row goes only once the archive confirms the delete.
    "CREATE TABLE IF NOT EXISTS gesta_garbage (
        key TEXT PRIMARY KEY,
        at INTEGER NOT NULL,
        attempts INTEGER NOT NULL DEFAULT 0
    )",
    // View keys: the sources each archived inbox segment holds, with their lowest and highest
    // seq, written when the segment is planned. A segment with no rows predates schema 8.
    "CREATE TABLE IF NOT EXISTS gesta_segment_sources (
        log TEXT NOT NULL,
        first INTEGER NOT NULL,
        source TEXT NOT NULL,
        low INTEGER NOT NULL,
        high INTEGER NOT NULL,
        PRIMARY KEY (log, first, source)
    )",
    // View keys: a source's rewritten event (`low` = `high`, `event` its new version) or dropped
    // range (`event` NULL) that archived inbox segment `segment` (its `first`) may hold, until
    // the key's pass rewrites that segment into its next generation.
    "CREATE TABLE IF NOT EXISTS gesta_rewrite_pending (
        segment INTEGER NOT NULL,
        source TEXT NOT NULL,
        low INTEGER NOT NULL,
        high INTEGER NOT NULL,
        event TEXT,
        PRIMARY KEY (segment, source, low, high)
    )",
    // View keys: the rewrites of each source the key heard of: how many notices with something
    // to patch it heard, how many of those a swapped pass folded, whether it heard the last
    // (`done`), and, for a delete, the seq through which it has dropped the source's events.
    // A rewrite folded whole moves to `gesta_rewritten_at`.
    "CREATE TABLE IF NOT EXISTS gesta_rewrite_heard (
        source TEXT NOT NULL,
        rewrite TEXT NOT NULL,
        heard INTEGER NOT NULL,
        folded INTEGER NOT NULL DEFAULT 0,
        done INTEGER NOT NULL DEFAULT 0,
        dropped INTEGER NOT NULL DEFAULT 0,
        PRIMARY KEY (source, rewrite)
    )",
    // Merging view keys: the highest ordinal of a rewrite each feed's source sent a notice of.
    // A pull answer from fewer rewrites was read before it, and is dropped. Cleared with the
    // feeds when the merge finishes.
    "CREATE TABLE IF NOT EXISTS gesta_feed_rewrites (
        source TEXT PRIMARY KEY,
        ordinal INTEGER NOT NULL
    )",
    // View keys: the refold of a rewrite pass, staged while reads keep the old state.
    "CREATE TABLE IF NOT EXISTS gesta_rewrite_pass (
        id INTEGER PRIMARY KEY CHECK (id = 1),
        through INTEGER NOT NULL,
        state TEXT NOT NULL,
        rewrites TEXT NOT NULL
    )",
    // View keys: each rewrite a swapped pass covered, for tokens that wait on it, pruned after
    // the receipt retention window.
    "CREATE TABLE IF NOT EXISTS gesta_rewritten_at (
        source TEXT NOT NULL,
        rewrite TEXT NOT NULL,
        at INTEGER NOT NULL,
        PRIMARY KEY (source, rewrite)
    )",
    // Sources: a lane in trouble. `unavailable` counts failures in a row while its target was
    // away (no attempts); `dead_in_row` dead letters in a row with nothing applied between them,
    // and `open_since` when they opened its breaker (`d1:` and `pg:` lanes). No row: all is well.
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
    // An outage can overlap a stop or an open breaker on the same lane.
    "CREATE TABLE IF NOT EXISTS gesta_outages (
        stream TEXT NOT NULL,
        lane TEXT NOT NULL,
        since INTEGER NOT NULL,
        PRIMARY KEY (stream, lane)
    )",
    // Projections' status objects: each source lane in trouble, `stopped` (`seq` its entry) or
    // `open` (a breaker), as its source reported it.
    "CREATE TABLE IF NOT EXISTS gesta_status (
        stream TEXT NOT NULL,
        lane TEXT NOT NULL,
        state TEXT NOT NULL,
        seq INTEGER,
        error TEXT NOT NULL,
        since INTEGER NOT NULL,
        PRIMARY KEY (stream, lane)
    )",
    // Everyone: messages that could not be delivered.
    "CREATE TABLE IF NOT EXISTS gesta_dead (
        id INTEGER PRIMARY KEY,
        target TEXT NOT NULL,
        body TEXT NOT NULL,
        attempts INTEGER NOT NULL,
        error TEXT NOT NULL,
        at INTEGER NOT NULL
    )",
];
