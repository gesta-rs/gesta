# Docs site and AGENTS.md: design

Date: 2026-12-11. Status: approved in conversation, awaiting review of this write-up.

## Goal

Give crucible a documentation site that stays true as the code changes, and an `AGENTS.md` that tells every agent
(and person) how the project works and how to keep its docs current. Today the only docs are the README, rustdoc,
`docs/PLAN.md` and `spikes/FINDINGS.md`, and the README has already drifted: it still says M6 is planned.

## Decisions

| Question | Decision |
|---|---|
| Generator | Starlight 0.43 on Astro 7.5 (as Alchemy's site), npm with a committed lockfile, Node 24 |
| Hosting | None for now: build and preview locally; decide when the repository goes public |
| Sections | Tutorial, concepts and guides, reference, how it works (all four) |
| Accuracy | Hand-written prose; Rust snippets pulled from compiled code by anchor; tables generated from their single source, with a staleness test; rustdoc under `/api/` |

## Site structure

`website/src/content/docs/`, seven sidebar groups, about 40 pages:

| Group | Pages |
|---|---|
| Start here | What crucible is; install the toolchain; quick start (a model and a story) |
| Tutorial: the bank | 1 the model; 2 stories; 3 a view and a policy; 4 a projection and a queue; 5 run under `dev`; 6 deploy; 7 bump a revision, with an upcaster; 8 long history and the archive. One concept per step. |
| Concepts | Models and objects; aggregates (commands, `decide`, `evolve`); views; policies; D1 projections; queues; bindings; consistency tokens; revisions and upcasters; history, storage and the archive; ordering (causal stamps) |
| Infrastructure | Stacks and resources; plan and apply (the plan ceiling); state; protecting resources; local `dev` |
| Guides | Testing with stories; conformance across platforms; chaos runs; deploying to Cloudflare; upgrading state; operating storage at scale |
| Reference | Configuration (generated); HTTP API (routes generated); CLI (generated); status codes and errors; limits; one page per provider (WorkerScript, D1Database, Queue, QueueConsumer, R2Bucket, DomainWorker); API docs (rustdoc at `/api/`) |
| How it works | The object protocol; commits and receipts; outbox and delivery; crash safety and how the tests prove it; consistency tokens; causal stamps; archive and refold; the IaC engine (write-ahead state, plan ceiling) |
| Project | Roadmap; the plan (rendered from `docs/PLAN.md`); spike findings (rendered from `spikes/FINDINGS.md`) |

Single sources:

- `docs/PLAN.md` stays the roadmap and decision log. The site renders it; it is never copied.
- "How it works" explains the guarantees as they stand. PLAN.md records why and when they changed.
- The README becomes the front door: what crucible is, its status, a short taste of code, the commands to build and
  test, and links into the site. Depth lives on the site only.

## Build pipeline

### Snippets from compiled code

A fenced block names a file and an anchor:

````md
```rust snippet="examples/bank/bank-domain/src/lib.rs#withdraw"
```
````

`website/plugins/rust-snippets.ts`, a remark plugin, replaces its body with the lines between `// ANCHOR: withdraw`
and `// ANCHOR_END: withdraw` in that file (path relative to the repository root), dedented, with other anchor
lines removed. A missing file or anchor fails the build. The marker convention is mdBook's.

Snippets come from the bank first (the tutorial is the bank). What the bank does not show lives in a new workspace
crate, `crucible-docs` (`website/snippets/`, `publish = false`), as tests, so `cargo test --workspace` compiles and
runs them. Worker-only (wasm) code comes from `bank-worker` or the conformance Worker, which wasm clippy already
checks. Inline Rust in a page is allowed only for what cannot compile on its own, such as a `diff` of one change.

### Generated reference

`crucible-docs` has a golden test that renders reference tables from their single source:

- configuration: the `CRUCIBLE_*` table in `crucible-cloudflare/src/config.rs`'s docs;
- HTTP API: the route table in `Router`'s docs and the header constants (`Idempotency-Key`, `x-correlation-id`,
  `crucible-after`) in `crucible-cloudflare/src/router.rs` (`protocol.rs` holds the internal Worker-to-object
  paths, which are not public);
- CLI: the usage text in `crucible-iac` (`plan`, `deploy`, `destroy`, `outputs`, `unlock`, `unprotect`) and
  `crucible-iac-cloudflare` (`dev`).

Each table is written into the page between `{/* generated:begin NAME */}` and `{/* generated:end NAME */}`. The
test fails when a page's region differs from what it renders; `UPDATE_DOCS=1 cargo test -p crucible-docs` rewrites
the regions. Pages around the regions stay hand-written.

### Imported documents

`scripts/sync-docs.mjs` (run by `npm run dev` and `npm run build`) renders `docs/PLAN.md` and `spikes/FINDINGS.md`
as pages under Project, adding frontmatter and turning each milestone line into a heading. It also generates the
roadmap page: a table of the milestones, each linking to its section of the plan, with its status. The rendered
pages are gitignored; the source files are unchanged.

### API docs

`npm run api` runs `cargo doc --no-deps` for the library crates, with warnings denied, and copies the output to
`website/public/api/` (gitignored). Every library crate, `crucible-cloudflare` included, documents natively.

### Commands and checks

| Command (in `website/`) | Does |
|---|---|
| `npm run check` | Fast: every page compiles as MDX and every snippet resolves, without building the site |
| `npm run dev` | Live preview |
| `npm run build` | rustdoc, then the site; fails on a broken internal link or anchor (`starlight-links-validator` 0.27), or a missing snippet |
| `npm run preview` | Serves the built site |

`starlight-llms-txt` (0.12) emits `/llms.txt`, so an agent can read the whole site in one fetch. Search is
Starlight's built-in Pagefind. `website/dist/`, `website/node_modules/` and `website/public/api/` are gitignored.

## AGENTS.md

`AGENTS.md` at the root; `CLAUDE.md` contains only `@AGENTS.md`. Sections:

1. What crucible is, and a glossary of concepts (domain and IaC).
2. Repository map: each crate's job, wasm or native, the dependency direction, where tests live.
3. Engineering doctrine: pure sync domain functions; nothing async in the commit section; no panics on the write path;
   SQL portable across rusqlite and Durable Object SQLite; client numbers untrusted; integers below 2^53; multi-step
   operations write-ahead and idempotent, proven by crash-at-every-step tests and mutation checks; the provider
   doctrine (observe, ensure, sync; idempotent delete; bounded retries of eventual consistency; the plan ceiling;
   `STABLE_ATTRS`).
4. Verification ladder: offline, `wrangler dev`, the real account, with commands and known footguns.
5. Cloudflare account safety: only resources crucible created; no tokens, account ids or subdomains in output;
   cleanup verified through the REST API.
6. Keeping docs current: sources of truth; a change table (kind of change → what to update) applied in the same
   commit; milestone completion (PLAN.md done section, README status, roadmap page); never hand-edit generated
   regions or paste snippets; the writing standard, with the one-concept-per-step tutorial rule; `cargo test
   --workspace` and `npm run build` both pass before a change is done.
7. Milestone workflow and commits: a branch per milestone, a done section before merging, fast-forward merges,
   `M<n>: …` subjects, commit only when asked.

Left out from Alchemy's: TypeScript and Effect rules, submodules, distilled's typed-error patches, the multi-agent
resource factory, PR and release-note conventions (no remote or releases yet; add them when there are).

## Verification

- `cargo test --workspace` passes, including the snippets crate and the generated-reference test;
  `cargo clippy --workspace --all-targets -- -D warnings` is clean.
- `npm run build` passes with link validation on, and emits `llms.txt` and `/api/`.
- Mutation checks: renaming an anchor fails the site build; editing a `CRUCIBLE_*` row in `config.rs` without
  `UPDATE_DOCS=1` fails the golden test; a link to a missing page or anchor fails the build.
- A local preview of the landing page, a tutorial step, a generated reference page and the rendered PLAN.md.

## Out of scope

Hosting and a domain; versioned docs; translations; a blog or changelog feed; a custom theme beyond Starlight's
defaults and a logo; a Starlight deployment stack (needs Workers static assets in the WorkerScript provider).
