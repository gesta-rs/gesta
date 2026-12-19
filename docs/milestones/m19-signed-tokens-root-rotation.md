# M19: Signed tokens and root-key rotation

✅ Done 2026-12-19. Spec: `docs/superpowers/specs/2026-12-19-m19-signed-tokens-root-rotation-design.md`.

A caller could name arbitrary streams in a consistency token. Dropping its projection marks kept a
forged dependency out of the outbox but lost real dependencies too. A vault could add a root but
could not prove that every data key had stopped using the old one.

## Signed tokens

- The front authenticates `ct3` with HMAC-SHA-256 under a separate 32-byte Worker secret. The MAC
  covers the model and the envelope, including the key id. The empty string means no dependency.
  Unsigned nonempty credentials, raw stamps and raw marks answer 400 before dispatch.
- A receipt, including a duplicate, gets the active signature. The durable receipt keeps its
  claims. No rewrite of old rows is needed. Deploy `GESTA_TOKEN_KEY` before switching clients.
  During overlap, `GESTA_TOKEN_OLDER` lists keys accepted for verification only.
- `Domain::merge_tokens` verifies both operands and signs the union. Overflow keeps the latest
  stamp, never a partial list. The 16 KiB cap includes the signature. The 512-mark limit, the
  projection read hook and the 32-stream fan-out limit still apply.
- Unlike the proposed separate public and internal types, `Token` retains the original credential
  alongside inspectable claims. Editing claims discards the credential. Verification derives the
  trusted claims from the authenticated bytes, not the caller's decoded values.
- A verified projection dependency reaches commands and decisions. An empty participant outbox
  does not prove delivery until the participant has committed through the marked sequence.

## Vault rotation

- Before the first wrap commits, a holder registers its opaque id in one of 64 shards. This includes
  named keys created before a command is rejected, and own keys created during a rewrite.
- A run advances every shard before scanning bounded pages. Each visit fences stale registrations,
  even at an empty holder. It authenticates a live wrap and changes only its root and wrapped key.
  The cursor advances after every holder on the page answers. A lost answer repeats harmlessly.
- `vault rotate start` pins the run, source epoch and target root id. `vault rotate status` reports
  progress and inventory coverage separately. The provider checks live evidence before retirement,
  including on resume. Secrets Store roots must be immutable.
- A fresh namespace gets its provenance at provisioning. A legacy, restored or transferred namespace
  needs an authoritative inventory. A Cloudflare listing can omit holders. Import invalidates prior
  evidence; run another pass before retiring a root.

## Verification

- Offline: formatting, native workspace and wasm Clippy, the affected Rust suites, compiled examples
  and site build passed. The provider checks covered interrupted retirement, stale evidence and a
  restored namespace. Postgres passed 13 memory tests, two conformance tests and two bank tests.
- Memory crashed before and after each registration and rotation step. Repeated passes preserved
  receipts, boxes and tombstones. The tests also covered a removed type, a rejected command's key,
  a bad wrap and an insert delayed until its original root became active again.
- Four isolated mutations failed their checks: reporting a bad tag as a configuration error
  (`no_segment_can_change_or_supply_unsigned_causes`), dropping projection marks
  (`a_projection_waits_for_a_signed_dependency_but_rejects_raw_marks`), ignoring the epoch floor
  (`a_delayed_registration_cannot_insert_after_a_visit_even_when_the_root_returns`) and advancing
  past a failed page (`a_bad_wrap_stops_the_pass_before_the_cursor_moves`).
- Under `wrangler dev`, all seven HTTP conformance tests passed. The bank ran with both keys, then
  with their roles switched, then with only the new keys. The instrumented rollout recorded 15,119
  SQL row writes and 364 alarm schedules, below the 50,000-row budget. These are local counts,
  not production billing figures.
- Live: an older infrastructure binary initially omitted the signer. The Worker refused the request
  before any account opened. The stage was destroyed and checked empty before redeployment.
  The current bank opened two accounts and sent a payment. An independent HMAC implementation
  verified the receipts. The new signer accepted a merge with the old token. Rotation reached epoch
  1 after all 64 shards; repeating start returned the same completion. The retirement deploy removed
  both older bindings. The old token then answered 400. Replaying the original open returned a
  duplicate signed by the new key. The named holder and both copies of the own-subject memo still
  revealed their original values. After destroy, the account API listed zero matching scripts, D1
  databases, queues or R2 buckets.

## Limits

The live check used a fresh namespace and Worker secrets. It did not certify a legacy inventory or
exercise Secrets Store retirement in production. Drain old readers before removing a root. Retain
recovery material for backups that contain old wraps. Rewrapping does not undo prior disclosure.
