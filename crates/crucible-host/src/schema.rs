/// Version of the per-object table layout, stored in `crucible_meta.schema`.
pub const SCHEMA_VERSION: u32 = 3;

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
];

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
        hlc INTEGER NOT NULL DEFAULT 0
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
        hlc INTEGER NOT NULL DEFAULT 0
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
        hlc INTEGER NOT NULL DEFAULT 0
    )",
    "CREATE INDEX IF NOT EXISTS crucible_receipts_at ON crucible_receipts (at)",
    // Everyone: messages staged in the same transaction as the change that caused them.
    "CREATE TABLE IF NOT EXISTS crucible_outbox (
        id INTEGER PRIMARY KEY,
        target TEXT NOT NULL,
        body TEXT NOT NULL,
        attempts INTEGER NOT NULL DEFAULT 0,
        next_at INTEGER NOT NULL,
        last_error TEXT
    )",
    "CREATE INDEX IF NOT EXISTS crucible_outbox_target ON crucible_outbox (target, id)",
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
