# Errors that quote an erased event

Status: agreed and built, 2026-12-24. Follows `2026-12-24-erased-text-copies-design.md`.

## The gap

A consumer that refuses an event can quote it: a view's panic, a handler's refusal, SQLite's
`bad JSON path: '...'`, Postgres's `invalid input syntax for type integer: "..."`. A rewrite or a delete
patched the event wherever it was kept, and answered done. The error stayed, in ten places:

| Kept by | Where |
|---|---|
| The source | its dead letters (`gesta_dead.error`), a waiting row (`gesta_outbox.last_error`), a stopped lane (`gesta_lanes.stopped_error`), a roll-up that failed (`gesta_compaction.error`), an earlier rewrite that failed (`gesta_rewrites.error`, for 30 days) |
| A view key | the events it will never apply (`gesta_skipped`), and the dead letters of what waited on them |
| D1 or Postgres | the database's own `gesta_skipped` |
| A projection's status object | a stopped lane's error, an open breaker's error |

## Design

### 1. Only the source keeps the reason

`Message::Skipped` tells a view key or a database that an event will never come. It carried the error, and
that is how the error reached three of the places. It now says `see its source's dead letters`. What waited
on the event is dead-lettered with `its cause Diary/a:1 was dead-lettered: see its source's dead letters`,
which names the event to look up.

Rejected: keep the error in every copy and send each a notice. It needs a new message to databases, and
what waited on the event would have to be found as well.

### 2. A rewrite that changed something leaves out the errors at the source

In the step that patches the instance's copies (`rewrite_copies`), and in its transactions. Every error the
instance keeps becomes `left out: the history was rewritten since`. A dead letter keeps its message, target
and attempts. A failed rewrite's error becomes the fixed words for its kind.

All of them, not only those of the events that changed. A view that panics at event 7 can print its whole
state, with event 1 in it. Nor only those of messages that carry events: an aggregate's timer is a command
to itself, and its panic can print the state.

### 3. The status object is told again

If a lane is stopped or its breaker is open, the same transaction reports it again, with the same entry and
time and the new error, which replaces the row. That report is sent until taken, as everything is that
tells a copy of a rewrite. Reports still in the outbox or dead-lettered are patched where they are. The
status object ignores the report that was replaced, if it arrives after.

### 4. A failure that comes late

A delivery sent before the rewrite can fail after it, and bring the text back. A drain's plan carries the
instance's count of rewrites (`Lane::rewrites`), as a compaction's page already did. A failure of an older
plan, or one that comes while a rewrite runs, is recorded without its error. So is a keeper's.

## Limits

- An error at another source. A view key folds many instances. It can refuse diary `b`'s event and print a
  state that holds diary `a`'s text, and the error is then in `b`'s dead letters. Rewriting `a` does not
  reach it. `2026-12-24-cross-instance-errors-design.md` closes this.
- A policy's and a saga's own dead letters: they are not told of rewrites.
- The Worker's log.
- Copies that 0.1 to 0.3 made at view keys and in databases stay, as with the change before this one. What
  the source keeps is left out whoever stored it, by the next rewrite that changes something or by a delete.

No schema change (`SCHEMA_VERSION` stays 13) and no new message. In `gesta-host`, `Lane` and `LaneReport`
gain the public field `rewrites`, and `Object::compact_retry_later` takes the page. Only a platform uses
them.

## Verification

- `crates/gesta-memory/tests/dead_letter_errors.rs`: a view, a policy, D1, a handler, a compaction and a
  timer each refuse a diary's entry and quote it. After a rewrite, and after a delete, `Memory::find` shows
  the text nowhere. The first five failed before the change.
- A view that quotes one event while refusing another, and an earlier rewrite that failed.
- A delivery that fails after each step of a rewrite and of a delete, 17 or 18 points each, on a `d1:` and a
  `sink:` lane, to be retried and for good. A keeper's refusal of a page, after each step.
- Every consumer at once under 30 % failed deliveries and 30 % lost acknowledgements, 12 seeds each, and
  with a crash before and after every background step: the errors left are those of the uncrashed run.
- 20 of 20 mutations fail a named test.
- The workspace's tests (1,572), the feature and Postgres suites, every clippy variant of CI and the site.
- The conformance suite on local workerd, 8 of 8 calm and with 30 % failed deliveries and 30 % lost
  acknowledgements, and the three rollback phases with the same faults.
- Not run: the bank's end-to-end tests, and the real account.
