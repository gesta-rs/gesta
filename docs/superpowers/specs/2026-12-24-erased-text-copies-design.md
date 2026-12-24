# What a failed erasure leaves behind

Status: approved and built, 2026-12-24. Follows `2026-12-24-failed-deletes-design.md`.

## The gap

A rewrite's input, and the error of one that fails, can quote the very text it was to erase: a handler's
panic, a value that does not decode, a view key. A policy's dead letter for a failed rewrite no longer
holds either. Three other places do. Each was confirmed with a test: the instance was then deleted, and
the text was still there.

| Place | What it keeps | For how long |
|---|---|---|
| A rewrite run's failures (`gesta_run_failed`) | The error, in the run object and in every directory node between it and the instance | For good. Nothing deletes the rows, and closing the run keeps them |
| The dead letter of a saga's step that fails to hear a rewrite | The input, the failure's error, and the step's own error | For good |
| The dead letter of a rewrite its target refused, sent by a policy or a saga (a rollback removed it, or its input does not decode there) | The input, and an error that can quote it | For good |

No later erasure reaches any of them. Dead letters are also logged.

## Design

One rule: **once a rewrite has ended, only the instance it ran on keeps its error**, in its own record, for
the retention window (30 days), and nothing keeps its input. (A run's input is the same for every instance
and names nobody. The directory's nodes keep it until the run is closed.)

### 1. A run's report says why in fixed words

`RunFailure::error` holds one of the four sentences of a policy's dead letter: a handler panicked, an
event would move to other view keys, a consumer that may hold copies is not declared, an event could not
be rewritten. The instance writes the sentence into its report, so the full error never leaves it.

A refusal before the rewrite started keeps its text where that names only parts of the model and the
instance: no such rewrite, or the consumer that is not declared. Any other, such as input that does not
decode, is reported without its text.

To read the full error, run the rewrite on one of the listed instances:
`POST /_gesta/rewrite/{aggregate}/{id}/{rewrite}` answers with it. A small instance runs it inside the
request, so a panic there answers `500` with the panic's text, and any other failure `422`.

Alternative, not taken: keep the full error until the run is closed. A run that is never closed would
keep the text for good.

### 2. Dead letters keep neither

`fail_row`, which every dead letter outside a handler's lane goes through, leaves a rewrite's input and
its failure's error out of the row it writes and of what is logged. What is left names the rewrite, the
instance and the id. The dead letter's own error is in fixed words too, with two exceptions: a refusal that
is word for word one that names no data, and an infrastructure failure (an unreachable object), whose text
is the platform's.

A saga's handler still receives the full error. Other messages are dead-lettered byte for byte as before: a
command's payload is needed to send it again, and sealed values protect what it holds.

The words and the rule are in one module, `object/reasons.rs`.

## Not in this change

- A handler projection's `sink:` lane. An entry that stops it is kept whole, since a replay sends it
  again. Skipped, its dead letter stays: the operator chose that the store keeps its copy.
- The error on a live outbox row. It goes with the row.
- The Worker's log. A panic's message is printed there by the panic hook, and a refused delivery's error
  by the drain. Logs expire; the docs tell handlers to keep personal data out of a panic.
- Rows that released builds (0.1 to 0.3) stored. They stay as they are, and the release notes say so. An
  upgrade step would reach an object only when it is next touched, which a finished run's may never be.

## Verification

- `tests/rewrites.rs`: for each place, the instance is deleted afterwards and `Memory::find` shows the text
  nowhere but in the instance's own record: a run that was closed, a saga's step under failed deliveries
  and lost acknowledgements, and a rewrite refused after a rollback. Each failed before, the run in four
  objects.
- `object/reasons.rs`: each way to stop and to be refused has its words, and a command and its outcome are
  kept whole.
- A run whose input an instance can no longer read, after a deploy that gives it another shape: the refusal
  quotes the input, and the report does not.
- What the platform is told of a dead letter, which Cloudflare logs, equals the row.
- 15 of 15 mutations fail a named test. Two survived at first (a run reporting any refusal's text, a log line
  with the whole body), and the two tests above were added for them.
- The conformance suite on local workerd, 8 of 8 calm and with 30 % failed deliveries and 30 % lost
  acknowledgements, and the three rollback phases with the same faults.
- Not run: the bank's end-to-end tests, and the real account.
