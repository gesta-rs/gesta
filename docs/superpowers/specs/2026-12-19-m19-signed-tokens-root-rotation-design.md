# M19 design: signed tokens and root-key rotation

Status: approved for implementation 2026-12-19. [Roadmap](../../PLAN.md), M19. A live deployment requires separate approval.

## Decisions

| Question | Proposal |
|---|---|
| Who signs? | The model's front, on the way out of `Memory` or the Worker's `Client`. `Http` transports opaque tokens. Objects keep their existing receipt payloads. |
| Who merges? | The front verifies both inputs, merges their claims and signs the result. There is no operation that signs caller-supplied claims. |
| Which key? | A separate 32-byte secret per model deployment, independent of the vault. One active signer and a set of verification keys. |
| What counts as a holder? | A named subject's key object or an aggregate with an own-subject key. Register the holder before the first wrap can commit. |
| What proves coverage? | A fenced pass over the registered holders. A pre-M19 vault also needs an inventory of its existing holders. A Cloudflare listing alone cannot certify that inventory. |
| What changes on rotation? | Only the wrap and root id of a live key. The data key, sealed values, fingerprints, history and tombstones stay as they were. |

## Signed tokens

### Trust boundary

Today `Token` serves as both claims and client credential. `SendCommand::after` and the decision builder flatten it into `SendMeta`. `Http` reconstructs a token with `Token::from_causes`. That round trip loses rewrite marks and cannot carry a signature. Changing `Token::encode` alone would leave a second way to supply unsigned marks.

Split the types in `gesta-host`:

- `Token` is the exact encoded string clients can store, forward and compare. Parsing a string does not vouch for its contents. The empty string means no dependency.
- `Claims` holds the existing ordered maps, rewrite set, overflow bit and stamp. The object protocol uses its existing storage codec. Only the host can turn a verified external token into trusted claims. No public constructor for verified claims, including through serde.
- The front accepts the credential separately from command metadata. Client requests cannot supply raw causal marks or a causal clock alongside it. The host derives both after verification. Model-generated messages keep their internal path. A valid token does not make a client a model sender: reserved ids, sealing and all payload checks still apply.

Verify before looking up a named key, reading participants, handing streams to the projection hook, contacting a stream, advancing virtual time or accepting a watch. Cover raw `Domain` calls, both typed builders, `Watch`, the explorer and the router. The router passes the original credential to `Client`. The hook gets the verified stream list. Never trust a caller-supplied verification flag. `record` remains a trusted import for already-decided events, not a client command path.

The front may issue a token from a successful command, decision, rewrite or delete receipt returned by the object protocol. Use the same path on duplicate success. Read the stored payload, never the request's `after` value. Keep `gesta_receipts`, pending decision plans, rewrite results and saga outcomes independent of signing keys. Replaying an old receipt needs no former signing key. The represented commit stays the same even if the token bytes change. A corrupt stored token is a storage error, not an empty token.

### Wire format and bounds

`ct3.<kid>.<payload>.<tag>` uses ASCII. `kid` is 16 lowercase hex digits from the first eight bytes of SHA-256 over `gesta-token-key-v1`, a zero byte and the key. Reject duplicate ids at load. `payload` is the unpadded base64url of the existing compact JSON claims, including projection and rewrite marks. `tag` is unpadded base64url of the full HMAC-SHA-256 output. Use the existing RustCrypto crates and `Mac::verify_slice`.

Authenticate, in order, the bytes `gesta-token-v1`, a zero byte, the model name's UTF-8 byte length as a big-endian u32, its UTF-8 bytes, then the exact ASCII `ct3.<kid>.<payload>`. Different stages must use independent secrets. This protects integrity, not confidentiality, authorisation, tenancy or freshness. Tokens may be replayed. Keep the projection read hook and the 32-stream limit.

1. Bound the entire string at 16 KiB. Check the version, segment count, id shape, alphabet and canonical unpadded encoding, including unused trailing bits. Select one key by id. Check the tag before parsing JSON or allocating mark maps.
2. Apply the existing structural checks, 512 total marks and command clock drift bound. A malformed, unknown-key, unsigned or altered nonempty credential gets the same invalid-token error, HTTP 400. Do not print the token. Missing server configuration fails closed, not as a client error.
3. On issue, count the envelope in the byte budget. When either limit would be exceeded, sign just the maximum stamp and the overflow flag. Derive `Receipt::token_overflowed` from what actually leaves the front. A signed overflow still orders a command and never reports a caught-up read.

### Merge and ordering

Add `Domain::merge_tokens(left, right)` and `POST /_gesta/tokens/merge` with body `{"left":"…","right":"…"}` and response `{"token":"…"}`. Apply the model's normal client access checks. Bound the body before decoding. Verify both operands even when one is empty or overflowed. Use `Claims::merge`: maximum stamp, maximum sequence per route and source, union of rewrite marks, sticky overflow. Sign once with the active key. Two empty operands return empty. Reject the entire request if either fails.

For repeated `.after()` calls retain the operands until await. Forward a single operand unchanged. Fold multiple operands through the same operation before sending. Do not send the command if merging fails. Replace local client merges in the conformance scenarios, examples and compiled snippets. `Http` must not hold a secret or rebuild an envelope from `SendMeta`.

Pass verified projection causes through both command and decision ingress. Keep the model's route matching and same-stream exclusion. Ordered SQL projections wait on their existing checkpoint guards. A handler's delivery mark remains usable for a read, not a new cross-stream ordering guarantee. Preserve unordered routes, the view parking timeout, dead-letter handling and backfill rules. A signature cannot make a missing cause arrive.

A decision can commit at the primary before a participant installs its events. `Object::projected` currently treats an unwritten stream or an empty outbox as evidence that no work remains. For a verified positive position require the source's committed version to reach the requested sequence first. Answer not caught up without creating storage if the source is absent. Then check routing, outbox, stopped lanes and skips as today. Test between primary commit and participant delivery, both for a new participant and one with earlier events.

A projection name identifies one continuous checkpoint history. Do not reuse it for a replacement store with missing checkpoints. Restore the checkpoints with the data or backfill a new projection under a new name. Never reinterpret an old receipt as a dependency on that new name. Rotating the signing key alone cannot repair missing checkpoints because a duplicate can reissue old claims.

### Rollout and key changes

Models without sealed fields need signing too. Declare signing bindings independently of `Vault` in the model manifest. Validate active and verification secrets before serving traffic. Keep secret values out of props printed in plans, debug output, logs and errors. Use stable local secrets under `dev` and explicit reproducible keys in memory. Do not derive production keys from binding names.

Deploy clients that forward opaque tokens first. At the cutover drain old fronts, switch all issuers and verifiers together and invalidate outstanding unsigned credentials. Accept `ct1` and `ct2` only from trusted storage, never at the new client boundary. Clients needing an old dependency can replay the original idempotent request without the unsigned token to obtain a fresh receipt where retained. Otherwise they must establish a new read baseline. No unsigned exchange endpoint, fallback on failed verification or automatic retry without a dependency.

To rotate A to B, deploy A signing with B also accepted, then B signing with A also accepted. Retire A only after its issuers have drained and the chosen client overlap has elapsed. No implicit expiry. Removing A invalidates remaining A tokens. For compromise, revoke immediately and require a fresh baseline. Token revocation does not touch sealed data.

## Vault rotation

### Coverage comes before rewrapping

`Object::key_get` can persist a named subject's key even if the command that requested it never commits. An aggregate can first create an own key at command ingress or during a rewrite. Listing committed streams, scanning boxes or waiting for the next reveal misses dormant holders. The aggregate directory also lacks key objects. Never put a plaintext subject list into a new directory.

Use a model-local holder index in fixed shards. Route by the first six bits of a hash of the opaque platform object id. Cloudflare uses the existing namespace id used by `Client::touch`. Memory supplies a stable reversible lookup through its scheduler. The index stores unique opaque ids, not keys, wraps, subject names or request bodies. Keep entries after forget. A stale entry can cost a visit but cannot recreate a key. The shard count is a storage partition, not a concurrency setting.

Each shard stores an epoch and active root id plus its ordered set of ids. First-key creation needs a registration for the holder under the current epoch and root. A shard atomically inserts the id if missing and answers with its epoch only if the requested root matches. A lost answer can be requested again. A shard that cannot store an entry refuses creation. Never write the key first and register it through an outbox later.

Keep I/O outside `transactionSync`. If a transaction needs to insert a key without a registration, roll it back, obtain registration and rerun against current state. Bind the internal permission to that id and root, for this attempt only. Recheck the row, tombstone and local epoch floor in the inserting transaction. Existing-key use needs no index call. Apply this at the shared insert boundary, including rewrite-created keys. No generated data key or partial commit escapes a rolled-back attempt.

### The pass

Use one durable coordinator per model. Initialise each shard to the original active root before enabling registration. A deployment changing the active root must retain the previous root. Stage both roots on every reader before enabling writes under the new one. Pin a run id to the expected source epoch and target root id. A repeated start resumes or returns its result. Refuse conflicting targets, concurrent runs and stale epochs. Never carry root material in the run.

1. Record the run and next epoch. Advance each shard by compare-and-set to the target epoch and root. Retry of the same transition is success. Old writers can no longer register there. New-key creation with a mismatched active binding waits or returns retryable 503. Reads and forget continue.
2. After all shards advance, walk each by id in bounded pages. Persist the cursor only after every visit through it has acknowledged. No offset pagination. An id added behind a cursor can only have registered under the new root. An old registration must already have been present before its shard advanced.
3. Visit by opaque id, not by a subject supplied by the CLI. In one holder transaction advance a durable epoch floor and inspect `gesta_keys`. Even an unused registration needs the floor: an old insertion may still be in flight. Store the floor independently of the domain snapshot, so a delayed first insertion checks it even when no aggregate state exists. Ignore a stale visit below the floor. Reject a target that does not match the loaded active root.
4. An absent key or tombstone stays absent or forgotten. For a live row, authenticate the wrap with `Roots::unwrap` using the stored model and subject. If already current, acknowledge without generating a nonce. Otherwise use `Roots::wrap` with fresh platform entropy and update only `root` and `wrapped` in that transaction. Abort on missing roots, bad authentication, storage failure or entropy failure. Do not advance past an error.
5. Complete after all shards acknowledge exhaustion. Persist completion before replying. Repeat visits after a lost acknowledgement see the same key under the target root. A newer run cannot be undone by a delayed visit. Report shard progress and a redacted failure category. Do not count a retried visit as another key rotated.

The floor closes the reservation race. If the old insert commits first, the visit sees and rewraps it. If the visit commits first, the holder refuses the stale insert and obtains a current registration. Forget and rewrap serialize in the same SQLite database. Neither order restores forgotten data. No isolate cache invalidation is needed for a rewrap because the data key does not change. Drain old isolates and in-flight wrapped-key responses before removing a root.

### Existing vaults and retirement

A fresh vault starts with the index enabled before its first key. Upgrades need a separate bootstrap. Drain all pre-index writers first. While retaining every root, use the paginated namespace listing and the authenticated by-id dispatch used by `directory seed` to register existing live holders. Probe without making a key or running domain logic. Use the stored identity, not only the current manifest. An unknown holder, failed page or inaccessible namespace blocks the inventory. Import known ids idempotently. Registering a legacy holder after a pass requires a new pass before retirement.

`Object::stored` resolves the current model, so it can reject a removed aggregate type. Read the stored identity and schema directly for maintenance, checking model, holder kind and subject before touching the wrap. Include memory's orphan slots. Refuse a newer schema, malformed page or repeated cursor. A probe of an unregistered missing id creates nothing, unlike a fenced visit to a registered id.

Cloudflare can omit recent objects. Two identical listings do not prove completeness. For a legacy deployment require an authoritative inventory covering all pre-index holders or keep the old roots. Report `inventory_unverified` separately from pass progress. Never infer a fresh vault from an empty listing or a missing coordinator. Establish fresh provenance when provisioning a new namespace. A restored or transferred namespace needs its coverage re-established. This is the main migration constraint to review before implementation.

Expose authenticated `vault rotate start|status` operations through the existing admin router and CLI. Bind evidence to the namespace, model, epoch, root ids and inventory state. A completed run is not permission to delete a secret. Keep the current plan refusal on changing the active root without retaining its old value. Require fresh completion evidence before dropping an older binding, including on resume. If evidence is unavailable, refuse. The provider must not import runtime crates. Compare Secrets Store bindings by immutable secret identity, never by reading secret text. Do not rotate a store secret in place.

Removing a root from the live Worker does not erase external copies or rewrap backups. A restore of a pre-rotation database may require that root. Keep recovery material under the operator's retention policy. Rewrapping cannot undo prior disclosure of a data key.

## Implementation and acceptance

1. Pin the client contract in `gesta-conformance` first. Exercise raw and typed commands, decisions, reads, projected reads and merge in memory and over HTTP. Reject tampered version, key id, payload, tag, alternate encodings, unsigned tokens and cross-model credentials before any effect. Verify no stream was contacted and no subject key created on refusal where observable.
2. Implement claims and the signing boundary. Check byte and mark limits on both sides, empty and overflow merges, rewrite marks, duplicate replay across key changes, old durable receipts, missing secrets and clock drift. Prove an ordered SQL effect waits for a prior stream named only by the client's token. Check D1 and Postgres, and handler reads. Retain the fan-out cap and hook tests.
3. Implement registration and rewrap. Crash before and after every registration, fence, page, holder transaction, acknowledgement and completion write. Lose replies, delay old registrations, interleave forget, create a key during a rewrite, leave a named key from a rejected command and rotate twice. Compare with an uninterrupted run. Reload the vault with empty caches and only the final root. Reveal every surviving box and replay original command ids. Check tombstones, unchanged event bytes and unchanged fingerprints.
4. Exercise the admin and deployment flow against the fake account. Omit an inventory page, hide a legacy holder, change a target mid-run, reuse stale completion evidence and interrupt retirement. Each unsafe removal must fail. Mutation-check verification, projection propagation, the epoch floor and cursor advancement. Record the named failures when closing M19.
5. Run the offline and local Worker rungs. Measure the bank rotation under `wrangler dev` before requesting a live run. On approval, use a fresh isolated stage below the repository's row budget, rotate both holder kinds, remove the old binding, repeat the reads and destroy the stage. Verify cleanup through the account API. Do not mark M19 done without the live result.

Update the rustdoc, compiled snippets, generated references and site with each public change. Keep the roadmap planned until the milestone record contains the results.
