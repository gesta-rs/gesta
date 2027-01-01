# M32.1 design: identity, registry and stage publication

Status: design approved 2026-12-28. Core fixture contract v9 approved and frozen 2026-12-29.
[Approved M32 design](2026-12-26-m32-iac-state-management-design.md).
[Implementation plan](../plans/2026-12-27-m32-1-identity-and-registry.md).

Two clients see the same unregistered `bank/backend/prod`, one through a named store and one
through its URL. Both try to register it. Lose the winning reply. Restart both clients. They
must resolve one store, one stack, one stage and one stage object. Only the current lease holder
may publish. A reader must never see a new owner with an old resource tree.

## Delivery boundary

Build the breaking contracts on M32 integration branches in both repositories. Exercise the
real engine, stores and SQL with isolated fresh roots, the in-process server and a local Worker.
Do not ship an experimental selector or maintain parallel production implementations. Keep
production on the released line until the final cutover. The new client refuses old stores.
Read-only legacy mapping is not permission to upgrade a stage.

M32.1 owns typed keys, registration, identity resolution, initial ownership, instance changes
and coherent stage heads. Prove them with a real declaration and store round trip, not only a
parser. M32.2 supplies component construction, graph semantics and output evaluation. M32.3
supplies the operator CLI, provider evidence and general recovery coordinator. No command to
move, restore, rename, retire or adopt becomes available in this phase.

## Format freeze before implementation

Freeze only the shared core before M32.1 implementation. The engine owns logical encodings.
`gesta-state` owns the transport and public SQL contract. Neither registry nor Worker decodes
sealed data. The [v9 manifest](../fixtures/m32-1/v9/manifest.json) pins ten case files
and two immutable dictionaries. Earlier candidates are review history, not fallback formats.
The freeze covers the pinned bytes and the rules below.

| Freeze now | Required fixture cases |
|---|---|
| Identity, address and row envelope | Every id kind, existing instance ids, typed siblings, slash names, parent, policy, prior and old copies, unknown extension |
| Registry and ownership | Empty bootstrap, equal names across projects, claim with two instances, retired binding, stale generation |
| Publication and recovery | Empty and populated heads, page references, dirty producer, prepared intent, decision, conditional install and replay |
| Core transport | Probe, authenticated identity, initialization, registration, grant takeover, pinned read, pagination and errors |

Freeze required fields, canonical bytes, numeric bounds, schema and protocol versions, sealing
context, limits, collision errors and positive and negative vectors for those cases. Require a
versioned, length-delimited binary envelope with a record kind and required feature set.
Reject an unsupported required feature or kind before mutation. Preserve unknown optional
sections byte for byte. Do not let an old writer silently strip extensions. Public page indexes
hold opaque ids, lengths and references. Seal private payloads using the stable identity and
record kind specified by M32. Never derive a persistent key from mutable names.

Freeze graph and component output payloads in M32.2, CLI schemas and upgrade messages in
M32.3, checkpoint and snapshot containers in M32.4, aliases in M32.5 and cross-store journal
payloads in M32.6, each before its first writer. Reserve distinct kinds now. Before cutover
rehearse **one** migration into the complete format. Changing a frozen core field reopens the
cross-repository gate. No intermediate format is deployed to users.

### Shared fixture contract: `m32.1-core` v9

Manifest SHA-256: `31a3ac73575215f9f51b3d734c42977a015072e5f2d637ef935fa582c3aca248`.
The corpus version is independent of protocol 2, stage and index schema 2, engine record
format 3 and sealing format 2. Do not change reviewed bytes in place.

| File | Consumer and assertion |
|---|---|
| [identity](../fixtures/m32-1/v9/identity.jsonl) | Engine: addresses, bounded codecs, resource variants and sealed samples. |
| [approval](../fixtures/m32-1/v9/approval.jsonl) | Engine: compare current provider facts with the sealed ceiling and recovery evidence. |
| [capacity](../fixtures/m32-1/v9/capacity.jsonl) | Engine and stores: admission, domain bounds and paged obligations. |
| [registry](../fixtures/m32-1/v9/registry.jsonl) | Engine and stores: identity, receipts, inactive claims and safeguards. |
| [journal](../fixtures/m32-1/v9/journal.jsonl) | Engine: per-dispatch records, concurrent indexes, operation headers and identity checks. |
| [publication](../fixtures/m32-1/v9/publication.jsonl) | Stores: immutable manifests, verification, authority, heads and reclamation. |
| [objects](../fixtures/m32-1/v9/objects.json) | Canonical public objects keyed by content digest. |
| [versions](../fixtures/m32-1/v9/versions.json) | Base64url of exact stored frames keyed by digest of the decoded bytes. |
| [wire](../fixtures/m32-1/v9/wire.jsonl) | Client and service: HTTP request and response bytes. |
| [participants](../fixtures/m32-1/v9/participants.jsonl) | Internal registry and stage transactions. Never public routes. |
| [steps](../fixtures/m32-1/v9/steps.jsonl) | Named engine actions, store transactions and observations against live scenario state. |
| [scenarios](../fixtures/m32-1/v9/scenarios.jsonl) | Ordered races, crashes and recovery on each backend. |

The engine repository owns `tests/fixtures/m32-1/v9/`. Vendor that directory unchanged
at `docs/superpowers/fixtures/m32-1/v9/` here. Both test runners pin the manifest digest
outside the artifact. Before conformance, CI checks the pin, each filename, SHA-256,
case or object count and every scenario reference, including held requests.
Hash files including the final LF. Reject missing or extra members. No network, code
generation, registry credentials or native engine dependency in `gesta-state`. An engine
release must include the same fixtures, not a new rendering of the same JSON.

Each JSONL line names a `case` unique within its file. Run `check` on `input` and compare
the whole `expect.ok` value or exact `expect.error` code. For `resolve`, compare the ordered
`alternatives` too. HTTP errors are successful exchanges with a non-2xx status. Refusals
leave durable state unchanged. Unit cases are independent. Omitted setup assumes unrelated
preconditions hold, never optional persisted fields. `steps` entries are scenario assertions,
not stand-alone seeds. A scenario carries durable state across steps.
For successful standalone owner reservations and dirty marks, `before.admission` is
the stage's persisted `confirm_bounds` receipt. In schedules use the live receipt
instead. A capacity debit alone never satisfies this precondition.

#### JSON and binary boundaries

Files are UTF-8 without BOM. Write one canonical value per line, terminated by one LF.
The LF is absent from nested values, digests of objects and HTTP bodies. Sort JSON keys by
unsigned UTF-8 bytes. No whitespace between tokens. Emit Unicode scalars literally except
quotes, backslashes and controls. Escape quote and backslash with a backslash. Use `\b`,
`\f`, `\n`, `\r`, `\t` where applicable and lowercase `\u00xx` otherwise. Preserve array
order. Core integers range from 0 through `9007199254740991`. Use unsigned decimal, no
leading zeros, fractions, exponents or negative zero. Reject exhaustion. Times are Unix ms.

`parse` takes base64url of the original bytes, never a parsed JSON value. Check BOM, UTF-8,
well-formed Unicode, duplicate keys, numeric domain, trailing documents and exact canonical
re-encoding. Whitespace alone after a document is noncanonical. Negative and unsafe counters
in the test wrapper are deliberately invalid inputs, not valid persisted counters.
`base64` and all binary JSON fields use unpadded URL-safe base64 with zero unused bits.
Require exact re-encoding. Opaque provider bytes need not be canonical JSON.

Store private records as `GST3` (four ASCII bytes), a four-byte unsigned big-endian body
length, then exactly one deterministic CBOR map. Length excludes the eight-byte prefix.
Use [RFC 8949 §4.2.3](https://www.rfc-editor.org/rfc/rfc8949#section-4.2.3) length-first
key order, breaking ties by encoded bytes. Allow only text keys, valid UTF-8 text, byte
strings, bounded unsigned integers, arrays, maps, booleans and null. Use shortest encodings,
definite lengths, no tags, floats, duplicate keys or trailing bytes. Check framing and size
before allocation. Apply the 4 MiB value limit to the final stored frame, not its JSON
transport encoding. Bound the transport separately against the maximum encoded size.

`structural_limits` stops before feature negotiation and variant semantics. Count the root
container as depth one. Limit depth to 16, maps to 64 entries, arrays to 256, extensions and
required features to 16 each. Names of extensions and features and the data key id take
1–64 UTF-8 bytes. Before allocating, compare each declared length with the remaining bytes
and the field bound. Impossible lengths fail as `declared_length` before count errors.
Cap diagnostics at 512 UTF-8 bytes on a scalar boundary. Never echo private input.

Exactly one of `format` and `sealed` must occur. Reject both, neither, unknown variants,
unexpected fields, missing data key ids, nonces other than 24 bytes and ciphertext shorter
than the 16-byte tag. A structurally valid plaintext frame cannot open in a sealed stage.
Never retry an authentication failure as plaintext.

`decode` and `roundtrip` take base64url of the frame. The expected JSON projects each native
byte string as `{"$bytes":"..."}`. This wrapper exists only in fixtures. Decode, compare
the projection and require byte-identical re-encoding. Store props, attrs, physical lookups,
extensions, nonces and ciphertext as CBOR byte strings. Do not put JSON or base64 wrappers
around CBOR inside storage. CLI and snapshot formats stay independent.

Unsealed frames require exactly `format`, `kind`, `required`, `extensions` and `payload`.
Format 3 supports `resource` and `journal` with `core.3`. The sealed `approved_intent` and
`evidence` variants also require `operation.1`. Reserve `graph`, `outputs`, `upgrade`, `checkpoint`,
`snapshot`, `alias` and `transfer` for their owning phases. `required` is a sorted unique
array including `core.3`. Check duplicates and ordering before feature support. Refuse
unsupported required features or kinds before mutation. Reject unknown fields outside
`extensions`, including inside known variants. Extension names map to opaque bytes.
Preserve optional extensions byte for byte. A writer unable to preserve one must refuse
with `lossy_rewrite` even if its reader recognizes it.

#### Published records and in-flight work

A `resource` payload requires `id`, `parent`, `kind`, `namespace`, `type`, `name`, `policy`
and `upstream`. Only a root has explicit `parent:null`. Upstream entries are durable logical
ids. `policy.protect` and `policy.removal` are independent. Reject foreign fields on each
variant. Physical instance ids match `[a-z2-7]{16}`. Check total decoded name length before
segment lengths. Split escapes once. A remaining percent fails the name grammar.

| Kind | Additional required fields |
|---|---|
| `provider` | `current` and `old`. Each copy has `instance`, pinned `lookup`, `props`, observed `attrs` and captured `safeguard`. No duplicate instances. |
| `component` | None in core. Structure and policy only. Never a physical copy. |
| `state` | `generation`, inline byte strings `value` and `settings`, and `rotations` in generation order. Only in sealed storage. |

Keep generated secrets self-contained. Each prior rotation records generation and settings,
never a previous plaintext value. The same frame bound applies. The opening case uses a
public dummy value. Never expose the inner frame through registry, journal or CLI diagnostics.

For each copy use the stronger of its captured safeguard and current effective policy.
Protection blocks cleanup. Retention releases the claim and permanently records the
instance, evidence pointer, operation and safeguard without dispatching deletion. Only a
separate approved policy change can weaken a captured safeguard. An ordinary cleanup
requires `destroy` on both sides and confirmation of deletion. Never infer deletion from
an instance missing in the candidate.

Publish observed facts only. `old` lists existing copies with outstanding cleanup. Never
publish a speculative `current`, `prior` or `status` in the resource tree. During an
interruption keep the predecessor head and the dirty fence. A recovery revision can contain
known results and availability changes, never unresolved provider effects presented as facts.

Reject a proposed resource with more than 256 direct dependencies, 16 old physical copies or
256 prior rotations before dispatch, including additions from the plan. These are independent
of the CBOR decoder's array limit. Never evict cleanup obligations or rotations to fit.
`validate_inner` checks an authenticated inner resource in a sealed stage. With 17 old
copies return `domain_limit`. With 257 dependencies or rotations the decoder rejects the
array first. The projected-count checks reject the same proposed growth before encoding.
Keep operation-wide obligations in ordered pages, not an array in the header. Resume scans
after the last logical id. `preflight_count` uses projected counts, not oversized allocations.

The `journal` payload records stage, operation, predecessor revision, resource, provider type,
dispatch id, action, prior copy or null, proposed copy without attrs or null, outcome,
observed copy or null, outstanding cleanup instance ids and the capacity reservation.
All fields are required. Reserve the emergency bytes within the stage allowance. Record a
dispatch before sending it. On retry match the same dispatch and pinned lookup. A new
provider call for a different step gets a new dispatch id.

| Action | Evidence |
|---|---|
| `create` | No prior. Preserve the proposed lookup through `pending`, `unknown` and `observed`. |
| `update` | Prior and proposed share an instance. Preserve the prior until observation. |
| `replace_create_first` | Different instances. Keep the prior copy and its cleanup obligation. |
| `replace_delete_first` | Record `deleted_prior` and remove the cleanup obligation before creation. Never recreate the old copy on recovery. |
| `create_replacement` | A distinct pending dispatch after `deleted_prior`. Preserve the old copy only as historical evidence. Record or recover the new observation under the creation dispatch. |
| `delete`, `cleanup` | Prior, no proposal. Drop the obligation only after confirmed deletion. |

Only `observed` carries a new observed copy. `failed` requires a definitive refusal with
no effect. An unknown effect keeps its reservation. A dispatch retry uses the original
lookup. Never reuse a deletion dispatch for creation. The private journal is not a queue
of commands to resend. Observe first, including after a crash between intent and dispatch.

Use the stage and operation to locate the operation header. Index journal entries by resource
then dispatch in two levels of paginated ordered indexes. Each leaf value records stage,
operation, resource, dispatch, predecessor revision, public `outcome`, stored version and length. `expected`
is the CAS argument, not a leaf field. Check the previous version in the same transaction as
installing the new leaf and journal root. Return success if that exact version is already
installed. Refuse a different late result. Concurrent writes to different dispatches merge
under the current header, never replace each other's root from a stale read. A recovery scan
pins the root and resumes after the last `(resource, dispatch)` or restarts on change.

After authentication and before use compare **all five** identity fields in the inner journal
against the trusted index, including predecessor. A valid record in the wrong slot fails as
`journal_identity`. Mismatches with the trusted sealing context fail authentication first.

#### Operation header and recovery authority

`open` takes a proposed operation id, predecessor, feature set and requested reservation id.
Check the grant and reserve 4,096 bytes from the stage opening allowance for one bounded
header before persisting it. Refuse insufficient room without creating an operation. Capture
store, stage, binding, graph and membership generations, ownership epoch, predecessor, dirty
snapshot and phase. Plan, journal, outstanding work, capacity and checkpoint start null.
Persist and return `requested_capacity` with the opening intent. Keep it until the confirmed
charge supplies the same id in `capacity.id`. The open reply reports the charge, not a plan.

The engine supplies bounded outcome, locator, emergency and engine bytes. Both authorities
compute overhead. In `reserve-capacity`, charge 485,376 engine bytes, 32,768 for provider
results, 2,048 for locators, 4,096 emergency and 131,072 stage overhead. The registry charges
65,536 bytes separately. `bounds.index` splits this into `cache` (8,192), `shadow` (24,576),
`frontier` (8,192), `receipts` (8,192) and `overhead` (16,384). The registry recomputes
the sum at reservation. This debit permits staging, not dispatch. Check the individual
bounds against the frozen plan before authorizing work. Use conservative upper bounds,
not the eventual result of a provider call.
`quote_index` uses the first deployment's single canonical leaf and its `entries` array
as the cache and shadow sizes. With the other three allowances unchanged, 33,562 bytes
fits and 33,561 fails before dispatch. These are fixture quotes, not production estimates. The opening slot
stays charged separately. Refuse a short quote, id collision or insufficient space. Record
each charge by operation and reservation before acknowledging. Resume a partial charge or
release it on clean abort. Never dispatch before both charges, the plan freeze, the affected
claims, dirty mark and pending journal write. Inherit charges on takeover, never charge twice.
The emergency slot records an unknown effect and keeps its lookup until resolved.

`capacity/reserve` drives the following transactions. A trace can instead stop at their
individual boundaries. Key every receipt by store, stage, operation and reservation. Compare
amounts on replay. The stage and registry each check the live grant in their own transaction.

| Transaction | Durable result |
|---|---|
| Stage `capacity/begin` | Debit the stage once and record `stage_charged` with the complete quote. No dispatch. |
| Registry `charge_capacity` | Check the index quote, debit once and return `both_charged` to the stage. |
| Stage `confirm_capacity` | Match the trusted acknowledgement and local debit. Only `ready` permits plan freeze. |
| Stage `capacity/begin-release` | Close admission and persist `releasing` after clean abort starts or terminal cleanup permits release. |
| Registry `release_capacity` | Credit an existing debit once. Persist `index_released` even if no debit arrived. Reject delayed charges against it. |
| Stage `finish_capacity_release` | Match that acknowledgement and credit the stage once. Keep the opening slot until the terminal receipt. |

A lost answer repeats the same transaction under current authority. Never compensate on a
timeout. After a definitive refusal, retire the index request before releasing the stage.
A successor may finish a partial charge or unwind it. Without a frozen plan it cannot start
new work on behalf of the old writer. Normal `capacity/release` and `abort/release` drive
the same release sequence. Opening, stage pool and index pool have distinct free counters.

`freeze-plan` pins a dispatch index after charging both pools. Return `frozen`.
The stage counts distinct resource ids across all approved dispatches, including blocked
ones. Send the count, stage, operation, capacity id and plan root to the registry in
`admit_bounds`. No private plan crosses this boundary. Authenticate the stage and match
the current debit. For these fixtures, with `n` distinct ids, require at least:

| Component | Bytes |
|---|---:|
| Cache | `2,048 * min(n, 32)` |
| Shadow | `6,144 * n` |
| Frontier | 8,192 |
| Receipts | `2,048 * n` |
| Overhead | 16,384 |

These constants define only the fixture estimator, not protocol minima. They include
framing. Production must derive
bounds from its actual schema, maximum copy counts and worst permitted provider results.
Reject arithmetic overflow. `quote_index` measures an already materialized leaf; it is
not a preflight estimate.

Return the exact summary with `admitted:true`. Only `confirm_bounds` from the registry
can move that frozen operation to `reserved`. Persist both answers for replay by a
successor. Require confirmation for claims, dirty marking, dispatch and preparation.
On `underquoted`, abort and credit both pools. In `frozen-plan-underquote`, the same
65,536 bytes cover both debits but the cache has only 2,047 bytes for one resource.
No transfer from another component or first provider call is allowed.

Bind the complete `bounds` and `reservation` to the store, stage, operation and
reservation id at the first debit. Compare every allowance before returning a receipt.
A successor may change the request id and grant, not the quote. With a fresh request
id, a changed allowance returns 409 `reservation_conflict` even if both totals match.
A reused request id with changed arguments still returns `request_conflict`.

`POST /v2/stages/{stage}/admit-bounds` drives both transactions for the frozen
operation, capacity id and plan root. The caller supplies its grant, never a count
or acknowledgement. Return the stage's original `reserved` receipt. Retry the same
summary after a lost registry answer. After takeover use a fresh request id and
the new grant. Confirm an accepted summary without another debit. If the stage
already confirmed it, return the same receipt. Replay does not reopen an abort.

`freeze-crash`, `admission-reply-lost`, `confirmation-crash` and
`confirmation-reply-lost` interrupt the participant sequence. `aggregate-admission-lost`
loses the public answer. `bounds-fencing` rejects early confirmation (`incomplete`),
a different plan (`ack_mismatch`), dispatch before confirmation (`bounds_pending`,
before checking a journal slot) and delayed confirmation after release (`released`).
No refusal changes admission. All six schedules end with no calls and both pools credited.

Each entry names resource, action,
instance, prerequisite and the exact length and digest of its sealed `approved_intent`.
The engine matches stage, operation, dispatch, type, normalized scope, owner generation,
prior and proposed copies, captured and effective safeguards, allowed action, replacement
order, destructive details, preflight owner and physical id, dependencies, recorded predecessor
and provider bounds. The proposed props are the approved literal basis in this corpus. Reject
an unresolved expression rather than reconstruct it from another program. `check_intent`
compares the opened record with the proposed fields. A re-diff may do less, never change
identity, order or scope, widen the ceiling or add a destructive detail. A changed owner or
foreign marker stops dispatch. Recheck after takeover.
A no-op removes the write and proposal but keeps the original approved basis. A replacement
may become an update of the prior instance only when the provider confirms an in-place
update, the approved props are unchanged, the scope and prior lookup match and no destructive
detail is added. Drop the replacement order and release the unused proposed instance. Never
switch replacement order or substitute a different desired value. A public plan index alone is not consent.

`resolution_root` is an ordered dispatch index in the header and checkpoint. Each entry
binds the sealed approval digest (`intent`), `mode`, effective action and instance. An
empty index is null. The first pending journal CAS records `approved` for an unchanged
call. A retention records its approved disposition without a provider call. Record `refused`
with a definitive failure and `blocked` when the obligations CAS proves a failed prerequisite.
A missing journal alone proves nothing. At preparation require one accounted resolution per
approved dispatch and compare the current resolution, journal and obligation roots.
Reconstruct the ordered resolution index at each transition, including ordinary calls.
Compare its root even when null. Discovery, the next recovery header and the checkpoint
must agree unless a resolution changed between reads.

`resolve-dispatch` compares the frozen plan and previous resolution root. Persist `reduced`
for the prior-instance update or `satisfied` for no-op before releasing a reserved copy.
The approved record remains immutable. Derive the effective proposal from the original props
and prior lookup, never a new evaluation. A no-op has no proposal, pending record or external
call. Reject a conflicting retry. Record the unused instance as release work in the same CAS.
The registry releases only that provisional instance, preserving the prior claim. The stage
records its authenticated answer. The public `resolve-release` asks the stage to check that
answer, not to accept client testimony. A lost answer repeats the same release. Recovery reads
`header` under the takeover grant, then `resolutions` at the returned root. A page includes
`releases` for its dispatch range. Each release names the operation, resource, dispatch,
approved intent, originating resolution root and unused instance. Persist `pending` with
the resolution. `release_instance` commits `registry_released` and the registry receipt
together. Replay returns that receipt even after takeover. Only the registry can send
`confirm_instance_release` to change the stage row to `confirmed`. Reject a mismatched
receipt. While pending, repeat the registry request even if the instance looks absent.
Never re-reserve it or dispatch, clean up or publish before confirmation. The reduction
traces lose the client before release and after the registry commits but loses its reply.

The checkpoint binds the header's durable fields, affected and outstanding indexes, result,
proposed availability and `evidence_root`. Resolve each opaque evidence id through that index.
The sealed record binds it to resource, stage, provider type, normalized scope, pinned lookup,
instance, observed physical id, owner and generation. Preserve evidence for prior and retained
copies. Compare a fresh observation before recovering an effect. This is not authority to
transfer ownership. Keep the checkpoint and all its inputs pinned. The manifest names its
digest. Never bind the decision to a temporary writer token, generation or holder.

`obligations` compares the live phase, journal root and previous obligations root in the
same transaction. The engine proposes ordered entries. The stage checks dispatch membership,
public outcomes and blocked prerequisites against the frozen plan, derives the new root and
updates the header. Compare the complete set: unresolved, refused and blocked work cannot
silently disappear. For multiple pages, stage the ordered pages first and perform the same
CAS on their validated root. Staging never changes the header. On `stale_obligations`,
reread the roots. The partial case first records unknown, failed and blocked work, then
removes only the observed dispatch. Checkpoint must match the resulting header.

A `success` advances state and deployment revisions, including a completed no-op deployment.
`maintenance` advances state revision only. Cleanup, retention and follow-on removal of old
copies are maintenance. `partial` advances state revision without advancing deployment or
publishing new successful outputs. Preserve the last successful outputs for both classes.

The partial-deployment case runs three independent calls. One succeeds, one loses its
answer and one is refused. The fourth never starts. Recover the ambiguous effect before
preparing. Publish the two observed copies once. Leave the failed and blocked entries in
the obligations index for replanning. Mark affected values unavailable and keep deployment
revision zero. Never treat a missing journal entry as proof an approved call succeeded.

| Action | Active grant | Recovery-only grant |
|---|---|---|
| Begin a deployment or reserve unrelated work | Subject to the plan | Refuse |
| Observe, record, page or verify | Bound operation | Only its pending operation |
| Dispatch a remaining approved step | Check prerequisites | Same check, after resolving earlier attempts |
| Prepare or decide | Frozen checkpoint | Same operation, obligations and ceiling |
| Install, acknowledge and release | Match decision | Match decision under the successor grant |
| Raise ceiling, abandon ambiguity or self-promote | Refuse | Refuse |

Before decision, recovery may complete the recorded proposal, publish accounted partial
results or prove an abort is safe. After decision it must finish forward. If a durable
binding or graph generation no longer matches, stop and report the conflict. Expiration
of a lease does not release the operation's reservation.

A clean abort first closes dispatch admission and checks the authoritative decision and
journal. No dispatch or only definitive refusals can abort. Pending or unknown outcomes
require observation. An applied effect requires recovery even before decision. A decision
requires completion. If the authority cannot answer, return `authority_unavailable` rather
than infer `decided` or `fenced`. A reachable gate can report `fenced`.

Persist `aborting` before retiring provisional ids and releasing claims. Resume each release
by operation and id. Release charged capacity, clear only the matching dirty generation,
discard private staging and return the same aborted receipt over the unchanged head. An
uncharged opening can close in one stage transaction. Keep a tombstone for every allocated
logical id. A new operation may reserve the same typed key with fresh ids. Never let a delayed
abort release the new reservation.

For an ownership change the registry arbitrates abort and decision by one conditional phase
transition on the same operation. Freeze stage admission and establish the no-effect proof
before requesting abort. Do not release anything on a lost answer. A committed abort refuses
decision with `aborting`. A committed decision refuses abort with `decided`. The two retention
races use competing requests from one admitted writer, not simultaneous active leases.
`freeze_dispatch` runs on the stage. Freeze the exact operation, proof, predecessor, epoch,
membership and revision under the live grant. While frozen, reject new dispatches and changes
to the checkpoint. For abort, also bind the current journal root, zero unresolved calls and
proof of no effects. A verified no-effect candidate can support both requests. Before prepare,
use the same operation and predecessor with no candidate and allow only abort.

Only the registered stage sends `arbitrate`. In one registry transaction check sender, grant,
operation, stage, membership and ownership epoch. Require closed admission and the matching
verified candidate for decision, or conclusive no-effect proof for abort. Persist the winning
phase and immutable receipt before replying. An identical retry returns that receipt, even
if the answer was lost. Reject the opposite choice. `record_abort` on the stage requires the
registry's receipt. A decision travels with `install`. Public `decide` and `abort` drive these
same transactions. No user-supplied proof or direct registry read of stage storage is valid.

Stage-only operations use the stage transaction as arbiter. After abort, a recovery-only
writer presents the aborted receipt and zero outstanding charges and claims for promotion.
Use the same registry `promote` and stage `activate` handshake as publication. Both must
finish before that writer opens another operation.

Sealed frames contain exactly `sealed:2`, `dek`, a fresh 24-byte `nonce` and `ciphertext`
followed by its 16-byte tag in the same byte string. Seal the complete inner frame with the
engine's XChaCha20-Poly1305 and a 32-byte data key. Associated data is canonical JSON bytes
of `["gesta-state",2,stack_id,stage_id,kind,resource_id,dek]`. Use null when there is no
resource. Wrapping uses `["gesta-keyring",2,stack_id,stage_id,dek]`. Reconstruct context from
the trusted destination and key. `open` uses public test material to recover the exact inner
frame. Never use these test keys or nonces outside the corpus. Workers do not open frames.

#### Registration, ownership and writer authority

`before:null` means pristine at initialization. Membership starts at 1 and advances once per
project creation or registration transaction. `registered_at` is historical. The current
`membership_generation` comes from discovery, not from a listed binding or replayed receipt.
`binding_generation` starts at 1 and changes when that particular name binding changes.
Fresh locators are `stage:` followed by the id. Registry candidates must be distinct.
A receipt stores the mutation kind, canonical arguments with request id and immutable
response. Replay returns that response after rename or retirement even without the old
binding. It cannot authorize a write.

Reserve `(stage, parent, type, name)` in the stage under the admitted grant. The
stage row contains `key`, `resource`, `instance`, `operation` and `status`. Use null for a
non-provider instance. Resolve the parent first. In one transaction check the published tree,
provisional keys and id tombstones, then insert the unique `reserved` row. Only an identical
reservation replays. Different parents or type tokens may reuse a name. Namespace identifies the registered
owner of the token. Reject another owner with `namespace_conflict`. Namespace is never a
second discriminator in a key, address or handle. The public
owner reservation request carries the key to the stage. Send only the ids and instance to
the registry. A lost registry answer leaves the stage key reserved for recovery. Publish the
key with the resource at head installation, behind the publication fence. On clean abort,
retire the claim first, then remove only the matching provisional key and tombstone the
logical id. A late release cannot remove a replacement declaration.

`claim` projects the combined stage and registry transition. The engine checks the typed
sibling key in the stage. Never copy that key to the registry. Reservation, provisioning
and recovery are inactive. Only a matching stage install and registry acknowledgement can
activate the observed copy. Deletion requires evidence that the final copy is gone. Retention records released
instances without claiming they were deleted. Neither disposition frees the logical id.
`match_claim` checks stage, `owner_generation` and instance membership. `instances` lists
current then outstanding old copies with opaque evidence pointers. Cleanup without handoff
preserves the owner generation. Compare the complete prior owner, not generation alone.

A grant includes store, stage, holder, nonce, expiry, binding, membership, graph and writer
generations, stage token, mode and operation. Check every field against durable authority.
`active` requires `operation:null`. `recovery_only` requires the exact pending operation.
It cannot deploy, reserve unrelated work or promote itself. A grant is an assertion, not
a capability. The registry and stage both acknowledge promotion after recovery.

#### Immutable objects and publication

In `objects.json` each key is lowercase SHA-256 of the canonical JSON bytes of its public
object. A version digest instead covers exact stored bytes, as in `project`. Verify contents
on admission. Scope every lookup, lifetime and reference count by owning stage, even locally.
Identical digests never authorize reads or sharing across stages. The dictionaries supply test
bytes, not a prepopulated store. Seed only objects reachable from the initial state. Reject
different bytes under a known id. Index pages, heads and manifests are
public metadata. Do not put private props, lookups or provider outcomes in them. Neither a
digest nor presence in the dictionary authorizes installation.

A digest is scoped by stage and semantic role. Validate every edge against the expected
schema, including leaf values and child ranges. Identical bytes in different roles require
separate admission. The engine authenticates sealed records. A store checks their public
slots, length and digest without decoding them. Apply these provenance rules to every trace:

| Producer | Durable objects |
|---|---|
| Initial state or registration | Only the named seed closure or the canonical empty head. |
| `staging` | Exact bytes or public object in the request. Admit children before parents, including intent, evidence, outstanding, affected, candidate and delta pages. |
| `dirty` | Build the ordered `true` leaf from `members` and compare the claimed root. Reject stale generations on mark or clear. |
| `journal` | Hash the supplied record. CAS that dispatch's previous version, write its slot and rebuild both paths from the **current** root in one transaction. Return the same result for identical replay. |
| `obligations` | Check the journal generation and derive the index from the supplied ordered entries. |
| `checkpoint`, `prepare` | Validate the supplied object against the live roots and persist its digest and pins. Prepare also creates the initial traversal frontier. |
| `verify` | Produce progress indexes and proof from stored inputs only. |

The stage persists `outcome` in the same CAS as the version. A new dispatch starts `pending`.
Only `pending` can advance to `unknown`. Either can settle as `observed` for a write,
`deleted` for cleanup or deletion, `deleted_prior` for delete-first, or `failed` on definitive
proof of no effect. Settled classes are terminal. Replay requires the same bytes and class.
Reject a terminal contradiction, an illegal action/class pair or a return to pending. The
store routes from the index without keys. The engine checks the authenticated payload against
the trusted index before dispatch, recovery, abort or preparation. On `journal_outcome`, keep
the fence and require repair. A caller cannot authorize an abort by supplying an outcome in
that request. No private provider result crosses that boundary. A skipped upload must fail
at the first reference, even when the test dictionary contains the correct bytes.

Heads contain only stage, state revision, deployment revision, ownership epoch and roots
for resources, ownership generations, availability and evidence. A null root is empty. No unbounded
collections in the head. Leaves contain strictly ordered `key` and `value` entries. Branch
`first` keys are inclusive minima. `page` returns leaf keys or child digests. Bound each
page to 256 entries and 65,536 encoded bytes. Cap heads and publication manifests separately
at 4,096 bytes each. `bounds` checks counters without allocating maximum-sized samples.

The publication manifest binds operation, stage, predecessor revision and head digest,
candidate revision and head digest, expected membership generation, ownership epoch,
operation checkpoint, ownership delta root, inventory root and required acknowledgements. Delta leaves contain
exact before and after claims. Each inventory page lists sorted unique new page and version
digests and `next` or null. Apply the index page limits to the combined entries. Reject
cycles, omissions, unreachable additions and references of the wrong kind. Walk from the
candidate and delta root. Stop at previously verified subtrees of the pinned predecessor.
Verify all new versions, lengths, child ordering and the entire inventory before deciding.
Keep these references pinned through installation and recovery. Never trust a client-supplied
completeness flag.

The inventory covers changed resources, ownership generations, availability and the ownership
delta. Validate the fourth head root, `evidence`, separately at admission. It maps each active
or outstanding physical copy's opaque evidence id to the exact length and digest of its sealed
record. Check each binding against the candidate claims and checkpoint evidence before deciding.
Pin the index with the head, independently of the operation. Inherit unchanged pages only from
the pinned predecessor. A checkpoint can also hold superseded evidence, not active owner claims.

For retention pin the disposition's evidence separately on the stage before releasing the
publication fence. The registry retains only its opaque id. Dropping staging or an obsolete
checkpoint cannot drop the last reference held by a head, reader or disposition. Resolve
`recover/roots` from the pinned predecessor, never a detached fixture root. The fresh-client
case publishes the prior copy, reclaims its operation, loses the delete reply in the next
operation and authenticates that copy's evidence from the earlier head. The prepared operation
independently pins the approved plan, resolutions, journal, capacity, affected and outstanding indexes.
Validate these as they are appended. Require their exact roots at checkpoint. A missing
prerequisite, unresolved effect, wrong owner or changed journal blocks preparation.

Verification advances a durable cursor. Bind it to the operation, manifest and inventory.
The store alone owns progress. Start at version zero. A request supplies operation, manifest,
expected version and limit, never phase, offset, visited set or frontier. Reject extra fields,
stale versions and progress after completion. Stop recovery on inconsistent stored progress.
Store the phase, next offset and immutable frontier and visited roots. Keep traversal depth
and pending child keys in the frontier. Consume at most four pages, 262,144 metadata bytes
and 256 already validated version references per transaction. Use the smaller caller limit
when supplied. Bound traversal to 16 tree levels, 256 in-memory frontier entries and 4,096
inventory pages. Spill additional frontier work to the paged index. Check digests when
admitting bytes. A verifier needs only their immutable admission records, not a second
full payload scan. Reject a cycle on the current path but allow verified shared children.
Reject work above the bounds before dispatch.

Conditionally commit progress and pin changes together. A retry reads the durable cursor,
never resets it. `verify` is the aggregate result across bounded calls. `wire` verification
cases consume the next two sorted inventory page ids per call. Increment the version once
per nonterminal commit. The sample walk records visited ids as `true` and remaining pages as
frontier work. Check the inventory against typed reachability independently of that order. The final verification transaction replaces the cursor
with evidence naming the exact checkpoint, manifest and inventory. Only that evidence
authorizes a decision. No page mutates after admission.

For a first deployment the predecessor has zero state revision, deployment revision and
ownership epoch. Publish the observed version, its owner-generation leaf and a delta from
no owner. After the stage install, install the registry delta, acknowledge both, release
the fence and return the receipt. All three counters are then one. A losing registration
creates no alias for its proposed stack or stage. A losing deploy creates no physical copy.
An unchanged ownership set uses the stage-local swap instead of registry publication.

`decide` uses the stored prepared manifest. In the registry transaction that chooses
`decided`, close the open gate and increment its sequence once. Persist that closed
`gate_sequence` with the decision and manifest digest. An abort does not close the gate.
Replay returns the same sequence. Reads are fenced immediately, including before `install`
and between `install` and `begin_ownership`. The stage installation acknowledgement carries
the decision sequence and the installed head's ownership epoch. The registry checks the
sequence and retains that authenticated epoch for the flip. Beginning the shadow never
advances the sequence. `install` compares
the predecessor and installs only the named head. Replay needs proof of the identical install,
not merely the same revision. `publish` requires a stage acknowledgement naming the manifest
and installed head. `begin_ownership` sends the installed stage acknowledgement and the
canonical manifest to the registry. Recompute the manifest digest against the registry's
decision. Check stage, operation, installed head and delta root. Never consult the stage's
dictionary. Start one invisible shadow with the approved root as its only pending page.

For a branch, the trusted stage sends `root_page` at begin or `expand_owners` with the next
branch. Compare its digest with the first pending id. Replace that id by its ordered children,
carrying their key bounds. Persist the frontier with bounded spills. For a leaf, send
`stage_owners` with operation, manifest, leaf digest, batch index, offset, limit and the
actual changes. On the first slice, concatenate `entries` and `suffix` to reconstruct the
canonical leaf. Verify its digest, range and ordering, and cache it in the registry's shadow.
An empty suffix ends the leaf. Later slices use null suffix and must equal the cached range.
The first slice transfers at most one 65,536-byte page, not a second copy of its entries.

Charge one registry cache slot against the reserved index pool before admitting work. Quote
the largest planned canonical leaf plus shadow rows, receipts, frontier and overhead. Refuse
an insufficient quote. The cache ceiling is not free space. Bound each canonical leaf and
cached page to 65,536 bytes each. Bound the complete canonical internal message, including
grant and framing fields, to 69,632 bytes. Split metadata transfers if needed before dispatch.
Apply the longest prefix within the remaining leaf, caller limit, 64 changes and 32,768
bytes for the canonical `entries` array. Reject a single change that cannot fit. `split-bytes`
applies 27 then 13 entries from one leaf. Exact-fit and one-byte-over vectors measure each
limit independently. Compare complete before claims. Commit changes, `next_batch`,
`leaf_index` and next `offset` together. Advance the frontier only on exhausting the leaf.
Replay the identical batch without advancing. Reject skipped offsets, substitutions and
late batches for superseded operations. A successor continues at the stored cursor.
`split-one-leaf` starts just after begin with a trusted registry root. It commits 64 entries,
loses the reply, replays and installs entry 65. Only the stage holds `source_delta` at start.

`publish_owners` checks an exhausted frontier, no remaining suffix, exact batch count and
stage acknowledgement before atomically switching the registry generation pointer and
writing its acknowledgement. Keep the registry gate closed. The stage `publish` transaction
validates that acknowledgement, installs the published evidence and clears only matching
dirtiness. Persist the resulting dirty generation with the acknowledgement. A retry
returns the same answer without another clear. Return a durable stage acknowledgement,
not yet a client receipt.

`open_gate` accepts that acknowledgement only from the stage. Check operation, manifest,
revision, installed head, ownership epoch and closed gate sequence. Compare the registry's
own committed flip. Atomically increment the sequence, reopen the gate, detach the shadow
and persist the gate receipt. The closed sequence is the prior open sequence plus one.
Registration starts at zero. A stale acknowledgement never opens a later fence. Replay an
identical acknowledgement without incrementing again. `finish_publication` records the
terminal stage receipt from the authenticated gate receipt before promotion or capacity
release. It does not change dirty state. Neither installation acknowledgement alone nor
the pair authorizes a terminal receipt. Replay from the last durable boundary after losing any answer. No provider call,
head installation or ownership flip repeats. The aggregate `resume` route drives the same
handshake. Stage-only swaps never close the registry gate. Never rewrite the complete delta in the flip transaction. Block
competing claims through takeover. After decision recover forward only.

`recover` is a next-phase projection over
facts established from the journal, not a journal encoding. `capacity` compares required
bytes with available minus reserved.

#### Availability and reclamation

Published availability is part of the immutable head. Before provider dispatch, persist
a separate in-flight dirty root and advance its generation in a dedicated stage transaction.
The first pending journal CAS and each dispatch admission independently check membership
and the exact dirty generation. Refuse missing coverage or an obsolete generation before
provider work. Extensions union the additional ids with current members. A crash after
marking but before the first intent may cleanly abort after proving no dispatch started.
Clear only a generation this operation marked. An unmarked abort leaves the generation alone.
A producer is unavailable if either root marks it. Pin both roots, dirty generation, head,
revision, stage, ownership epoch, gate sequence, filter and expiry in one snapshot. Two
pins of the same revision can have different dirty generations. Neither changes on publish.
Historical availability never authorizes a new plan. On publication fold unresolved
availability into the new head before clearing the exact in-flight generation. Advance
the generation on clear. Never clear a later writer's changes.

A pin grants access only to pages and versions reachable through the selected root.
Check membership on every read. Permit 64 pins per stage for 60,000 ms each. At expiry
return `restart`. Hold references from heads, operation records, retained history and pins.
Pin each additional dirty root separately. A receipt keeps audit identifiers, not
unbounded pins on obsolete payloads.

Record an edge-release ticket before dequeueing work. In one transaction mark it applied,
decrement once and enqueue children only on the last reference. Replay returns the original
effect without a second decrement. Count each immutable parent's edges once, regardless
of how many ancestors reach that parent. Resolve local file deletion from the synced ticket.
`cleanup-crash` drops a branch after pin release and preserves its shared child. The
`shared-version` case drops one of two distinct leaf references to identical payload bytes.

#### Transport and scenarios

Only `wire.request` crosses HTTP. `authenticated` substitutes for the bearer check. Never put
a credential in a fixture. `before` is test setup. A null body means no entity, otherwise
use exact canonical JSON bytes. Headers are lowercase strings. Except `GET /v2/version`,
require authentication and `gesta-state-protocol: 2`. A mismatch returns 426 before opening
storage. Require `gesta-request` on every POST. A fenced mutation also requires a matching
`gesta-lease`. A listing cursor encodes canonical `{after,filter,membership_generation}` as
base64url. Validate the filter and generation. Null `next` ends the listing. These routes
are protocol examples, not a production CLI.

Scope `gesta-request` to the authenticated store and target. Its semantic input is method,
path and canonical arguments excluding the temporary grant. Reject changed arguments under
one id with `request_conflict`. Validate the current grant, including renewed expiry, before
returning a fenced receipt. A receipt never renews authority. An exact retry returns the
original result. A successor uses a fresh request id and the original operation, dispatch and
reservation ids. A new request for committed work reads its durable receipt. An expired
writer cannot replay a saved success. Registration and bootstrap retain their own receipts.

Recovery reads use authenticated `POST /v2/stages/{stage}/operations/{operation}/recover/`
with the suffix below. Require the full current grant and matching lease header. Check the
pending operation, stage and expiry before returning any bytes. No arbitrary digest reads.
The grant permits recovery, not a published-state pin or another operation's staging area.

| Suffix | Source and response |
|---|---|
| `header`, `roots` | Pending header, or the pinned predecessor and its evidence root. |
| `plan`, `obligations`, `resolutions` | Ordered entries after an exclusive key, with `next` or null. Reject a stale root. |
| `intent`, `evidence` | Resolve dispatch or evidence id through the indicated reachable typed root. Return the entry and exact sealed record. |
| `journal` | Read a trusted slot or page the two-level index. A continuation binds its root and last resource and dispatch. |
| `publication` | Compare the prepared manifest digest. Return manifest, checkpoint and server cursor or completed proof. |

Bound recovery pages like other reads. `fresh_client` discards the originating process,
program, local operation files and all cached data. The replacement client has only store
access, configured provider and keys. Discover the pending operation from the takeover grant.
Read and authenticate its pinned records before observing or dispatching. Test credentials
and the case dictionaries are not a substitute for those reads.

`participants` specifies the authenticated object sender, receiver, action and message.
Only trusted internal dispatch can supply the sender. Compare the transaction's response,
not a public route. `resume` drives the install, acknowledgement, fence release and promotion
exchanges. Reject early promotion and delayed confirmations. Never let an external request
supply an acknowledgement as evidence.

`scenario` seeds `initial` once. Execute `steps` in order. `run` selects `file/case`
without the suffix. Reuse the operation and expected response, never the standalone
`before` state. Resolve the live client grant and matching header for each new send.
`request_id` replaces the request header on a new send. `authority:original` retains the
case grant and header. Held messages keep the original bytes. Delivering with `expect:original`
compares the original response. A named error instead asserts a refusal at delivery. Apply only the supplied operation under test.
A lost response commits but the caller does not see it. A later read must establish
the result. Compare intermediate observations and all specified final fields. Count
physical effects independently from dispatch attempts.

Treat `initial.free`, `stage_free` and `index_free` as live byte balances. Debit and
credit each reservation once. `free_bytes` compares the final balances. Never read a
standalone `before` to decide whether a scheduled request fits. Seeded authority belongs
to A. Each successful acquisition binds the named client. An earlier client cannot
borrow the successor's grant. A provider call must name the same client and grant as
its persisted dispatch admission.

After `restart`, `fresh_client` or takeover, discard cached operation inputs. `discover`
is a read-only engine action, not a new wire endpoint. Find the stage's pending operation
from the current fenced binding or takeover grant. A surviving holder must reauthenticate
its lease with the authorities; otherwise take over after expiry. Never recover authority
from an expected response. Read the header and pinned predecessor roots. Page each
non-null plan, resolution, journal and obligation index in key order up to `page_limit`
entries per request. Fetch and authenticate each referenced intent, journal record and
predecessor evidence slot before constructing a mutation or observing a provider.
Read the prepared publication and participant progress where present. Compare the
returned digest maps with `expect` only after those reads. The maps summarize a scan,
not an unbounded stored row. Recheck the roots before use. No local operation file is required.

Bind the scan to `reader` (client, writer generation and operation). Invalidate it
on restart or takeover. A different client or grant generation cannot use it.
`pages` records the complete scan for `plan`, `journal`, `resolutions`, `obligations`
and predecessor `evidence`. Each page records the exclusive `after`, ordered `keys`
and `next`. Use null at the start and end, otherwise the last key of the preceding
or current page respectively. Journal keys are `[resource, dispatch]`. An absent
index has no pages. A missing final page or sealed record fails discovery. Compare
the obligations root separately from its keys.

`progress` reports durable facts read under the current fence, not the last action
the client remembers. A lost reply does not roll back the corresponding fact.

| Fact | Recovery action |
|---|---|
| `capacity_phase`, `quote` | From `opening` reserve or abort. For `stage_charged` repeat the registry charge. For `both_charged` confirm it. For `ready` reuse the original quote. For `releasing` finish the registry credit, for `index_released` finish the stage credit. Never credit `released` again. |
| `plan_phase`, `bounds_ack` | `unfrozen` permits no dispatch. From `frozen` request admission. From `bounds_accepted` confirm the recorded answer. Only `admitted` satisfies the bounds check. |
| `aborting`, `retired` | Abort takes precedence over historical admission. Resume outstanding retirements and credits, not dispatch. |
| `verification`, `installed`, `shadow` | Resume verification at the stored cursor or proof. After installation resume ownership at the shadow's `next_batch`, `leaf_index` and `offset`. |
| `flipped`, `stage_ack`, `gate` | Replay the first missing acknowledgement after the decision. Do not flip or publish twice. |
| `release`, `release_ack` | Match the unused instance to its resolution. A pending stage release still requires the registry receipt and confirmation. |

An absent receipt or cursor is null. `shadow` retains the latest accepted cursor even
if an earlier batch replays. The engine must choose a safe next transaction from these
facts and the decision alone, without the scenario name or a peek at the next step.

For interrupted bootstrap and registration `retry_input` is the caller resubmitting
its immutable original request. It supplies no store result. A collector reads the
durable ticket with `discover_ticket`; a split-leaf sender reads the registry cursor
with `read_shadow`. Neither can reconstruct progress from the fixture dictionary.

The default clock is 2,000 ms. `clock` advances it explicitly. `barrier` pauses clients
at the named point. `restart` loses volatile client state only. `hold` queues an unsent
transaction for `deliver`. `unavailable`, `restore` and `exhaust_unreserved` control
faults, not outcomes. A `provider` step calls the fake provider for the named dispatch or
observes a physical copy. A refusal has no effect. No other scheduler or provider action
can write store state.

A `steps` action must invoke the corresponding engine or store operation. For example,
`admit_dispatch` checks a persisted pending entry against its prerequisite before the
provider can run. `record_emergency` uses reserved space. `release_edge` commits a ticket.
An expected record, grant, receipt or owner is an assertion, never setup for the next step.
There is no `settle`, `publish_successor` or direct assignment of a head or owner.
A scenario can start at a documented intermediate state, but cannot reseed during replay.

`open` does not fetch a plan. Upload it under the charged operation and freeze it before
reserving owners. `prepare` freezes the candidate. For ownership changes `decide` records
the irrevocable decision. Install the head, stage and publish ownership, then release the
fence. `resume` uses those same transitions. For a stage-only operation `swap` atomically
checks proof, decides, installs, clears dirtiness and persists the receipt. There is no
intermediate decided state or registry publication. Return the same receipt after a lost
answer. Internal transaction cases stop the enclosing request at the named boundary.

A lease exchange includes registry fencing, stage binding and confirmation. Test delayed
messages separately at the participant boundary. An expired or superseded lease cannot renew.
An exact release retry returns its receipt without reopening admission.

#### Freeze criteria

Every expected transition must follow from the receiving authority's own durable state,
the authenticated incoming message and explicitly available external observations. Neither
the expected result, the fixture dictionaries nor another authority's private state is an
implicit input. Run the registry and stage with separate object maps. Clear volatile state
at each restart and require the actual read or transfer before using remote bytes.

Freeze after review only when each M32.1 durable record has a concrete representation,
each irreversible call has a recoverable sequence and each cross-backend guarantee has a
scenario with observable assertions. Check failures before convergence as well as final
state. The corpus specifies expected behavior. It is not evidence that a backend passed it.

## Identities and declaration matching

Use the [M32 address grammar](2026-12-26-m32-iac-state-management-design.md#address-grammar-and-lookup)
and limits unchanged. Allocate opaque ids in native engine code, not in shared SQL or wasm.
The creator supplies candidate ids. The store checks uniqueness and returns the committed ids.
A losing candidate never becomes a valid alias. Test with deterministic candidates, including
collisions. Discover the store id from authenticated metadata, never by hashing the endpoint.

### Rust API boundary

Replace the current name-bearing `StageId` with `StageAddress`. Do not overload equality or
provide a string conversion between names and ids. Reserve `Scope` for M32.2 component
declarations. Rename the provider discovery `Scope` to `DiscoveryScope` and migrate every
provider signature. The types below describe the engine contract, not a second wire schema.

| Rust type | Representation and use |
|---|---|
| `StoreId`, `ProjectId`, `StackId`, `StageId`, `ResourceId`, `OperationId` | Distinct opaque 128-bit newtypes. Checked canonical parsing and display. Never interchangeable. |
| `InstanceId` | Checked existing physical-copy encoding, not the new logical id format |
| `StackAddress`, `StageAddress`, `ResourceAddress` | Validated project and stack names, then stage name, then a typed `ResourcePath`. Constructors and `FromStr` reject invalid components. |
| `ResourceKey` | Persistent sibling key: optional parent `ResourceId`, `TypeToken`, `ResourceName`. The owning `StageId` scopes lookup. |
| `DeclarationId` | Private opaque evaluation id and slot. Invalid in any other program evaluation. No durable encoding. |
| `ParentRef` | `Root`, `Existing(ResourceId)` or `Declared(DeclarationId)` during planning only |
| `StageBinding` | Resolved store, project, stack and stage ids, address, locator and binding generation. Not a lease. |

`Stack::stage()` returns the named address. A bound session exposes both `address()` and
`binding()`. `Handle<R>` points to a typed declaration in this evaluation. A forward handle
reserves a slot that exactly one matching declaration must fill. Reject foreign or unresolved
slots. Keep references symbolic in program props and resolve them before persistence. Bind
recorded references to the pinned previous revision. They add no ordering edges.

Resolve parents top down. During apply, persist a reservation mapping the canonical typed
path and operation to a resource id and, for a physical copy, an instance id. Translate all
child and dependency references to durable ids before dispatch. On restart match reservations
by operation and path, never by evaluation order. `Cx` exposes address, logical id and
instance id separately. Physical naming uses the pinned inputs of that instance. No typed
lookup may fall back to a bare fqn.

Resolve a typed declaration in the previous tree under its resolved parent. Carry typed keys
through forward handles, recorded references, plan actions and dependency edges. Persist logical
ids, never display addresses, as row keys. A read-only plan builds provisional keys without
allocating durable identities. Recheck the binding generation, head and epoch on apply. A retry
uses the original write-ahead resource and instance ids. A replacement keeps the logical id and
changes the physical instance id. A fresh declaration after ordinary deletion gets both anew.

### Legacy mapping

For legacy mapping, select project `default`. Join on original stage and exact fqn, obtain the
type from the row, and preserve the fqn as one root name. `api/worker` renders as
`Cloudflare.WorkerScript=api%2Fworker`. Never infer a parent from a slash or decode a filename
as the source of truth. Preserve the old object locator, instance ids, physical lookup inputs
and policy. Reject unresolved edges, ambiguous rows and unsupported tokens. Mark missing graph
facts unknown. Replaying the same mapping proposal must produce the same ids.

## Store bootstrap

Only an explicit authenticated initialization can create a store. Discovery, version probes,
plans, lease requests and registration never do so. A pristine index or new local root reports
`Uninitialized`. A partial or corrupt prior store reports a recovery error. Absence of an id
alone is not evidence of a fresh store. Refuse a pinned-id mismatch, including a pinned open of
an uninitialized store. Never initialize over legacy files, rows or a retired root.

One conditional transaction creates the store identity, `default` project, initial membership
generation and initialization receipt. The native caller supplies candidate ids and request id.
There is no visible `Initializing` state. Before commit a crash leaves nothing active. After
commit a repeat returns the original result. A competing initialization receives `AlreadyReady`
and must rediscover the winner through authenticated metadata. Never substitute its candidates
or silently change an expected pin. Subsequent explicit creation of `bank` precedes the opening
race in this design.

Use the same registry transaction semantics locally: serialize bootstrap with an exclusive
root lock, prepare an owner-only immutable root record, sync, atomically publish its pointer
and sync the directory. Recover an interrupted first initialization from its intent or refuse
an ambiguous root. Preserve identity across a directory move. Resolve filesystem aliases to
one root. Reject distinct roots with the same id when seen together. Disconnected copies are
undetectable. Treat them as backups, never as independently authorized live roots.

## Registration and discovery

The registry is the existing index object for a remote store and root-local administrative
metadata for files. One store bootstraps one `default` project. Explicit remote project creation
precedes registration elsewhere. In one conditional registry transaction, resolve the project,
get or reserve the stack, register its stage and assign the immutable locator. Use the same
transaction to advance membership and record the reply. A new locator derives from the stage
id. Registration does not provision cloud resources or take a stage lease.

| Request | Observable result |
|---|---|
| Preview or lease on an unknown stage | No inventory entry. A preview can use provisional identities. |
| Two first deploys at the same address | One binding. The loser re-resolves and replans before writing. |
| Same committed request id and arguments after a lost reply | Return the original receipt across lease changes, then resolve current authority separately. |
| Same committed request id with different arguments | Conflict. No mutation. |
| Retired name, reused id, stale parent or generation | Conflict. Never redirect a write. |
| Equal names in different projects | Distinct ids, locators and leases. |

Pin a listing cursor to its membership generation and filter. Continue in name order or return
a restart conflict, never a partial success after a concurrent registration. Both named and
URL clients verify the same store id. Never print a service URL, token, account id or credentials
in diagnostics. If lease acquisition fails after registration the empty stage stays registered.
A rejected plan creates nothing. Never remove a binding on client timeout.

Persist the proposed registration request in the initiating client's private operation file
before sending it. Reopen with the same arguments after response loss. If the file is lost,
rediscover the binding and replan, never infer that an unknown request failed. Publish an
empty stage at revision zero. Registration confers no priority for acquiring the first grant.
Recheck the pinned tree under that grant, recover prior reservations first and enforce unique
`(stage, parent or root, type, name)` reservations independently of proposed ids. Keep typed
paths in the stage, not the registry. Retry a collision with fresh candidates only after
definitive refusal. The first instance must be provisioned once even if the other client
obtains the first grant.

Scope mutation request ids to the store, including the operation kind in the canonical argument
comparison. Compare normalized names, candidate ids, expected generations and request payload,
not credentials or transport headers. Check the receipt before rechecking original preconditions.
Keep one compact immutable receipt per successful binding mutation, retained with its binding
or tombstone. An old receipt describes the original result, never grants write authority and
cannot revive a retired name. Lookups, existing-binding no-ops and rejected requests allocate
no receipt. Only committed ids are reserved. Bound ordinary page retry records to the current
intent. Keep terminal publication decisions separately from ephemeral lease replay caches.

## Physical storage and pinned reads

Use immutable resource versions and a persistent copy-on-write ordered index. A stage head
names the root page for each record kind. Leaves map sorted opaque ids to immutable payload
versions. Branches store separator keys and child page ids. Use bounded fanout and fixed page
byte limits from the core fixtures. Index pages never inline resource payloads. Store pages
and payloads by immutable id in SQLite, by owner-only files locally. Memory uses the same
logical representation. The legacy `state_log` is not the lookup index.

A change writes only changed payloads and the union of touched leaf-to-root paths, including
bounded splits or merges. Removal omits the key from the new tree and records a history
tombstone. A no-op reuses every resource root and payload even if deployment metadata advances.
Keep a bounded manifest of new page ids per intent, paged itself. An unpublished page never
becomes reachable just because its revision sorts before a later head.

Pin the complete read snapshot defined above. Resume strictly after the last returned
key by seeking in the pinned tree. Limit replies to 256 entries or 4 MiB and bound page visits
by tree height plus the page budget. Pin validation and page access share a stage transaction.
Return a restart conflict on expiry, never switch revisions between pages. Bound concurrent
pins and their lifetimes. An abandoned reader must not prevent cleanup indefinitely.

Count root references from published heads, active pins, retained checkpoints and unresolved
intents. Record child references once per immutable parent page. Journal idempotent reference
changes with page installation. Release a superseded root only after its replacement is durable.
Reclaim zero-reference pages in bounded batches, decrementing children once. Recover failed
cleanup from a durable queue. Local files journal each batch before unlinking. Readers of an
old revision are historical only. No pin authorizes provider work.

## Capacity before dispatch

M32.1 owns the single-stage capacity guarantee. Under the write fence, reserve a conservative
bound for all concurrent intents, maximum provider result bytes, dirty markers, candidate
payloads, index path copies, owner changes, pins, receipts, publication and cleanup. Include
pinned old data and transactional overhead. Require providers to declare a bounded outcome
and a bounded recovery locator. Refuse dispatch if either bound or enforceable capacity is
missing. For a response beyond its contract persist a bounded unresolved-effect record, not
a truncated success. Reserve this emergency slot before dispatch too.

Charge reservations to an enforced quota or preallocated storage at each authority. A free
space probe is insufficient. Reject competing allocations against reserved bytes. Carry
charges through takeover and replay. Release once after terminal acknowledgement and cleanup.
If cleanup cannot progress, preserve readable committed data, retain the queue and refuse
new work before exhausting recovery space. M32.3 generalizes this primitive for administrative
operations. M32.1 does not rely on that later implementation.

## Ownership and publication

### Writer admission and takeover

The index and stage do not share a transaction. A lease check followed by a registry RPC is
not fencing. The registry serializes grants per stage. A grant is bound to store, stage,
membership generation, writer generation, holder and acquisition nonce. The stage also binds
a monotonically increasing lease token. Neither a lease alone nor a grant alone authorizes a
mutation. Check these values inside each authority's own transaction. Never trust a client to
select an arbitrary generation or locator.

Acquire graph and membership permits in [M32 order](2026-12-26-m32-iac-state-management-design.md#graph-publication)
before writer admission. Bind their generations into the grant and validate them with the
writer generation. Allow only trusted object-to-object acknowledgements. Keep the stage
gate closed during partial admission. Serialize acquisition against any membership change.

1. The registry checks membership, current admission and renewal deadline. For an eligible
   acquisition it conditionally increments writer generation and records `Fencing(g, nonce)`.
   This rejects every earlier registry mutation immediately. Preserve any outstanding decision.
   A repeat of the winning nonce returns its current progress, never a second grant.
2. Through the authenticated internal route send the grant to the registered stage. In one
   stage transaction reject lower generations and mismatched nonces, fence the old token,
   bind `g` to a fresh token, and enter `Bound`. Return the actual head, pending publication,
   token and owner generations. Exact retries return the same binding. No ordinary work in
   `Bound`. An old stage request serialized before this barrier belongs to the predecessor
   and is included in this reply. It cannot obtain a new registry decision.
3. The registry accepts the acknowledgement only for the current fencing request. Reconcile
   the reported head and pending intent with the registry decision. Record `Active` or
   `RecoveryOnly` with the exact token. Send confirmation to the stage. It accepts only its
   matching binding. The client may proceed only after both acknowledgements. If takeover
   completed the stage barrier, a delayed confirmation cannot activate an older binding.
4. In `RecoveryOnly`, settle the previous intent under the new fence before allowing unrelated
   writes. Promote to `Active` only after both authorities agree on completion. If either is
   unavailable, wait or return a recovery refusal. Do not grant a second owner on timeout.

In `renewal-expires`, stage admission ends at 61,000 ms. The registry has already
extended eligibility to 62,000 ms. At the first deadline the stage refuses renewal
with `lease_lost`. Until the second, the registry refuses takeover with `lease_busy`.
Neither client can dispatch while the deadlines disagree. At 62,000 ms a successor
may bind a higher generation. The old renewal then fails with `stale_writer`.

Lease renewal extends registry eligibility first, then the matching stage lease. Do not
use the extended grant until the stage confirms it. While the stage is unreachable, stop
writes, including dispatch. Resume the matching renewal or fence a successor after expiry. A client
stops dispatch on either failure. Expiry permits takeover, not uncoordinated reuse. Reject
expired write authority at each endpoint. A release or administrative break uses the same
registry-first barrier and stage acknowledgement before reopening admission. An abandoned
partial handshake can be superseded by a higher generation after expiry. Persist generation
high-water marks across restart and reject exhaustion rather than wrapping. An in-flight
external request cannot be cancelled by a fence. Re-observe its outcome before any retry.

The engine owns `Provider::recover` and the typed `Recovery` result. Use the same async
and error conventions as `read`. The proposed Rust signature and variants are:

```rust
async fn recover(
    &self,
    cx: &Cx,
    request: RecoveryRequest<'_, Self::Props, Self::Attrs>,
) -> Result<Recovery<Self::Attrs>> {
    Ok(Recovery::Inconclusive)
}

enum Recovery<A> {
    Applied(A),
    Deleted,
    NotAppliedFinal,
    RefusedFinal,
    Inconclusive,
}
```

The request borrows the sealed approval and prior attrs. It fixes the dispatch id,
approved intent digest, effective action, physical instance, normalized scope and pinned
lookup. `provider_evidence.evidence` is the engine's correlation record, not a
provider-supplied envelope. Reject a mismatch in any request field before journaling.
`Applied(attrs)` records an observed copy. `Deleted` proves removal for delete,
cleanup or delete-first only. Reject the opposite combinations with `invalid_recovery`.
A transport error leaves the outcome unknown.
After a crash before the journal CAS, recover again. Do not expose the sealed request
or provider credentials to the public store. Providers without a finality guarantee
inherit `Inconclusive`.

A plain presence or absence observation is inconclusive. Require provider-specific evidence
bound to dispatch, instance, normalized scope and stable lookup. `applied` proves the effect
and permits recording it once. `not_applied_final` proves both absence of the effect and
that the original request can no longer commit. Only then may the engine retry the same
approved call. `refusal_final` proves a definitive failure. Otherwise preserve the unknown
outcome, charge, dirty mark and reservation. Never infer failure from timeout, lease loss or
an eventually consistent negative read. In `late-provider-success`, `defer` holds the external
effect until `provider_complete`. The successor must neither retry nor mark it failed.

### Which state to read

| Layer | Authority |
|---|---|
| Published head | Last coherent tree and metadata. Inspection pins it and reports dirty producers. |
| Operation journal | In-flight or completed provider steps not yet published. Recovery reads this before replanning. |
| Registry | Binding, grant, reserved identities and current ownership of each physical copy. |

For a current read, sample the registry binding, gate and owner generations, then pin the
stage head and dirty set atomically. Revalidate the registry sample, including a monotonic
gate sequence, before returning. Retry on change, an open publication fence or a mismatch
with the head. Return the pinned availability flags with every page. Never refresh just the
ownership half of a paginated read. Recheck before using a value for a new plan.

Planning refuses a dirty stage until recovery has accounted for all outstanding effects.
Mark producers dirty durably **before** dispatch. A prior output remains historical, never a
fresh answer for an affected path. For a partial deployment keep every successful result,
even if another step failed. Recover using recorded ids, prior props and the pinned base.
Do not dispatch successful steps again. Publish a coherent recovery revision when outcomes
are known, retaining failed or unstarted work for replanning. Do not advance the deployment
revision or publish new successful outputs for a failed run. Unresolved effects remain fenced.

| Change | Publication path |
|---|---|
| Props, refresh, output metadata or policy only | Stage-local conditional head swap under active binding, respecting existing protection |
| Initial creation or logical deletion | Registry reservation before dispatch, then activate or retire the claim with the head |
| Replacement begins | Reserve the new instance. Preserve the old claim and deletion order. |
| Replacement finishes or an old copy is removed | Update the exact set of active copies and ownership generations with the head |
| Retain or forget | Release administrative authority without asserting cloud deletion. Record the disposition. |
| Physical lookup inputs change | Never edit in place. Require an approved replacement or refuse. |

For delete-first replacement, journal the proven deletion before attempting creation. A crash
in the gap cannot resurrect the old claim. A retained copy is never eligible for cleanup.
A publication changing no claim, reservation or binding needs no registry publication write.
It still requires the admission handshake. Do not implement the local fast path by bypassing
a pending ownership decision.

### Durable publication states

Use one per-stage intent id, pinned predecessor head, expected membership and ownership
generations, proposed revision, capacity reservation and per-step outcomes. Persist the
candidate manifest before deciding. Every transition checks the expected phase and current
writer authority. A successor recovers the **same** intent under a new grant.

| State | Durable evidence and allowed next action |
|---|---|
| Reserved | Base revision, ids, capacity and affected claims. Start Applying or abort before effects. |
| Applying | Per-call intent, dirty set and known outcomes. Prepare when settled, otherwise enter Recovering. |
| Recovering | Ambiguous or partial effects. Re-observe, resume safe unfinished steps or prepare a recovered result. |
| Preparing | Complete candidate page manifest and owner delta. Fence readers of current ownership and verify both authorities before deciding. |
| Decided | Irrevocable decision bound to the candidate and predecessor. Only install that candidate. |
| Installing | Conditional head install and matching owner changes, with durable acknowledgement from each authority. |
| Published | Both authorities agree on the revision. Release publication fences and issue the receipt. |
| Completed | Return the recorded result on retry. Finish deferred cleanup without republishing. |
| Aborting | Prove there are no outstanding or completed external effects. Discard shadow data and release reservations. |
| Aborted | Terminal refusal. Keep the old head. |

Record an `Opening` intent before reservations. Enter Reserved after both charges and the plan freeze are durable. Recover a
partial reservation by the intent id. Before Decided allow abort only with proof that no
effect or recovery obligation remains. Store the decision at the registry for ownership
changes, at the stage for local-only changes. For ownership changes freeze the stage candidate
before the registry decides. A lost reply requires reading that decision, never inferring it.
Install the stage head against its predecessor, then the exact registry delta. Block fresh
reads until both match. An acknowledgement must identify the same intent and candidate.
A stage-only decision, swap, dirty clear and terminal receipt share one transaction. Lost final replies return the
existing receipt. Never replay writes merely to reconstruct a response.

Local roots serialize registry mutation and stage metadata in that order, with synced journal
records and atomic pointer replacement. No lock is held across a provider call except the
stage's writer reservation. Memory exposes the same logical failure boundaries. Shared SQL
stays synchronous. Neither the CLI nor the Worker opens a cross-object transaction.

## Acceptance gate

Pass the [implementation checklist](../plans/2026-12-27-m32-1-identity-and-registry.md) on
memory, independent local roots, SQLite and local workerd. Compare binding ids, active owner,
head contents and stale-client refusals across backends. Include the first-registration race,
a crash at each publication boundary and response loss on both sides of every remote mutation.
Record failing mutations and the restored passing checks. Do not enable a production upgrade
or claim later phases' guarantees. A live run needs separate approval and a measured budget.
