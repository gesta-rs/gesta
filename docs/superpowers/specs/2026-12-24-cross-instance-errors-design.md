# Errors that quote another instance's events

Status: agreed and built, 2026-12-24. Follows `2026-12-24-dead-letter-errors-design.md`.

## The gap

A view key folds many instances. When it refused an event of diary `b`, its panic could print the state,
which holds diary `a`'s text. The error went back to `b`, which kept it in its dead letters. A rewrite or a
delete of `a` answered done and never reached `b`:

```text
Test.agg:Diary/b gesta_dead   panicked: cannot paste after ["a secret entry"]
```

| Who refuses | How `a`'s text got to `b` |
|---|---|
| A view key | `evolve` panics at `b`'s event and prints the state |
| A partition of a split view | the same |
| A key with `a`'s event parked | `b`'s event releases it, and `evolve` panics at `a`'s |
| A key told by a recall | the same as the first, after `a` compacted the event away |
| A saga that hears both | a handler panics at `b`'s event and prints the state |

Two receivers do not have it. A policy keeps no state, so its panic can only quote the event it was given,
and the source of that event keeps the error. A handler's lane carries one instance's entries.

## Design

### 1. A view key and a saga withhold the reason

An object that folds events of several instances, and refuses a delivery for good, answers the source
`refused: see the Worker's log`. The source dead-letters the event as before. The rule is
`Object::refusal`, in `gesta-host`, so every platform follows it.

An error is passed on as it is if it can quote nothing: one that names only parts of the model, the object
itself and sizes. So is one that is retried, which is the platform's own. The list is of what passes. An
error that is not on it is withheld.

### 2. The platform logs it

The Worker writes the object, the event and the error to its log, where the source logged the same error
before. `Memory` keeps it in its journal (`JournalEntry::Refused`), and a story that fails on the dead
letter prints it.

Nothing is stored, so there is nothing to erase, and no order of a refusal and an erasure matters.

## Rejected

- **The key keeps the reason in its own dead letters.** It would outlive the log, and the key refolds after
  every rewrite, so it could be blanked then. It needs a second transaction for each refusal, one record per
  event that a late delivery cannot replace, and blanking at the refold. Declined: more to get wrong, for a
  message the log has.
- **Tell `b` when `a` is rewritten.** The key would have to remember which instances it refused, and `a`'s
  erasure would wait on theirs.

## Limits

- The reason lasts as long as the Worker's log does.
- A database's error, if the statement reads a row that another instance wrote.
- A policy's or a saga's own dead letters: a command that an aggregate refuses with a panic can quote that
  aggregate. Neither is told of rewrites. The docs say so already.
- A saga's state, which needs a rewrite of its own.
- Errors stored before this change stay at the other instance until it is rewritten or deleted itself. While
  a rollout or a rollback runs an older build at the key, that build answers with the full error.

No schema change (`SCHEMA_VERSION` stays 13), no new message and no new table. `gesta-host` gains
`Object::refusal` and `Refusal`, and `gesta-memory` the variant `JournalEntry::Refused`, which a `match`
over every variant must name.

## Verification

- `crates/gesta-memory/tests/dead_letter_errors.rs`: each row of the table above, after a rewrite and after a
  delete. All five failed before the change, and so did the explorer's search, at its first schedule.
- That search: 109 schedules for a rewrite and 109 for a delete, 100 of each random walks with up to 6
  deviations, a fault and a crash. One order is a refusal after the key heard of the rewrite and before it
  refolded.
- A second diary that is refused joins the suite's fault runs (12 seeds each) and its crashes before and after
  every background step.
- Who withholds, for each kind of object and message, and what passes.
- 14 of 14 mutations fail a named test.
- The workspace's tests, the feature and Postgres suites, every clippy variant of CI and the site.
- The conformance suite on local workerd, 8 of 8 calm and with 30 % failed deliveries and 30 % lost
  acknowledgements. Its scenario of a stuck cause now checks what the source is told, and the Worker's log had
  the reason. The three rollback phases, with the same faults.
- Not run: the bank's end-to-end tests, and the real account.
