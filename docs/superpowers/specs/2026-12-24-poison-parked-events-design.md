# Events a view key holds and cannot apply

Status: built, 2026-12-24.

## The gap

A view key answers `Parked` or `Applied` for an event it only stores: one parked until its causes are
applied, or one buffered for a merge. The source's lane moves on. The key applies the event later, in the
transaction of something else. If the view's `evolve` panics at it, or it does not decode, that whole
transaction rolls back, and whatever else it carried pays for it.

| The key holds | What is refused in its place |
|---|---|
| A parked event past `park_timeout` | Every later event of every source, at its first attempt, for good. So is every `Skipped` |
| A parked event whose cause arrives | The cause, though the view could apply it |
| A member of a decision's group | The member that completes the group, or the cause that does |
| A buffered event | The merge: the key never finishes its backfill, and its sources wait for it |

In the first and last rows the key's alarm fails too, each time. On a Worker the alarm runs the merge, the
archive and rewrites, in that order, so an erasure no longer reaches the key's copies.

Nothing is recorded for the event itself, at the key or at its source.

An event also cannot be applied if the state it makes cannot be stored: it is over `max_value_bytes`, or
holds a plain sealed value. The commit then fails the same way, with the same result.

The likeliest case is an overdue event. It is applied out of order, and an `evolve` that expects what its
cause made panics.

Eleven tests show it, in `tests/parking.rs` and `tests/groups.rs`. All failed before the change.

## Design

One rule: **an event the key holds is the key's to give up. An event being delivered is its source's.**

### 1. The failure is caught at the event

`Object::apply_one` calls domain code in one place, `ConsumerKit::apply`. It gets the state, the event and
its marks, and no SQL. So the host catches the panic around that one call, inside the transaction, as
`Object::recall_event` does for a rewrite's handler. The failure belongs to the event that was passed in.

For an event the key holds, the order becomes: fold, check that the state can be stored, and only then
write its inbox row and checkpoint. A failure leaves nothing in the database to undo. In memory, the state
goes back to what it was before the event.

A delivered event that fails is still an error for the whole transaction, as now. So is a state that the
delivered events made too large: the transaction stores it at its end, fails there, and gives up nothing.

### 2. The key gives the event up

In the same transaction, the key:

- takes the event out of `gesta_parked` or the merge buffer;
- puts it in its own dead letters, as `dead_at_key` does for one whose cause died;
- records it in `gesta_skipped`, so what waits on it is dead-lettered too.

Then it carries on. The delivered event is applied, later events of the poison event's source are released,
and the merge goes on to the next event.

A decision's events are given up together. The members of a group, or of a merge's entry, are folded one
after another over one copy of the state. If one fails, none is written and all are dead-lettered at the
key, whichever arrived last. Today the last one goes back to its source.

An event the key has given up can be delivered again, if its acknowledgement was lost. The key finds it in
`gesta_skipped` and its dead letters, and acknowledges it. A backfill's feed may still bring it, and is
tried.

### 3. The reason is logged, not stored

A panic can print the state, which holds other instances' events, and no rewrite of theirs would find it.
So the dead letter's error is always `refused: see the Worker's log`. The object hands the reason to its
platform (`Object::take_refused`), after the commit:

- The Worker logs the object, the event and the error.
- `Memory` keeps it in its journal (`JournalEntry::Refused`), and a story fails on it.

What waited on the event says `its cause Cell/a:1 was dead-lettered: refused: see the Worker's log`.

`GET /_gesta/dead/view/{name}/{key}` lists the key's dead letters, as before.

### With the branch `erased-text-copies`

That branch, not merged yet, makes a view key answer a refused delivery with the same words
(`Object::refusal`), and logs the reason the same way. The two meet in three places, and neither needs the
other:

- The words. This change keeps them in a constant in `park.rs`. That branch has them in `reasons.rs`.
- `JournalEntry::Refused { object, reason }` has the same name and fields in both. The second to merge
  drops its copy.
- An event refused on delivery. This change leaves it alone: on `main` its source still gets the full error.

## Rejected

- **A second transaction that takes the event out, then delivers again.** The error would have to name the
  event, and each of the five calls that release events would need the retry, on both platforms, with a crash
  possible in between. One transaction has no such step.
- **`SAVEPOINT`.** Durable Objects refuse `BEGIN`, and nothing has to be undone in the database.
- **Leave the event parked, and try it again later.** `evolve` is pure: it fails the same way until the
  code changes, and what waits on it waits for good.
- **Send the failure back to the source.** Its outbox row is gone, and it needs a new message.

## Limits

- A trap is not caught: a stack overflow, memory or CPU running out, or a Worker built without
  `--panic-unwind`. Such an event still stops its key.
- Where to look depends on when the event failed: held, at the key; on delivery, at its source.
- Events that a stuck key refused before this change stay in their sources' dead letters. The key itself
  recovers at its next delivery or alarm.
- The reason lasts as long as the Worker's log does.

`SCHEMA_VERSION` stays 13: no new table, column or message. An older build reads what this one writes.
`gesta-host` gains `Object::take_refused`. `gesta-memory` gains the variant `JournalEntry::Refused`, which
breaks a `match` over every variant, so this goes in 0.4.0.

## Cost

- One more indexed read for each delivered event, at a key that ever parked one.
- One more copy and serialization of the state for each held event. The merge pays it for all history. A
  merge of 1,000 events in memory took 129 ms before and 161 ms after, or 0.03 ms more for each event.

## Verification

- The eleven tests: each row of the table, a delivered batch, the `release` job, `Skipped`, an event that
  does not decode, a state too large, and a merged decision.
- The explorer: a chain whose middle event the view cannot apply, and a backfill over one, under reordered,
  failed and repeated deliveries and a crash. Every schedule must end with the other events applied, the
  event in exactly one dead letter, and nothing parked.
- A crash before and after every background step of a merge that meets one. The release itself is one
  transaction, so it adds no step.
- Fault runs with failed deliveries and lost acknowledgements.
- An instance whose text the panic prints is deleted: `Memory::find` finds the text nowhere.
- Mutations of each mechanism: the catch, the state check, the restore of a group's state, `gesta_skipped`,
  the redelivery check. Each must fail a named test.
- A conformance scenario, in memory and under `wrangler dev`: the catch inside `transactionSync` has to work
  in a real Worker.
- The offline rung. Not the real account.
