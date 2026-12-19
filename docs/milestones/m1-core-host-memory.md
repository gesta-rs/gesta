# M1: core + host + memory + stories (native)

✅ Done 2026-12-09. `gesta-core`, `gesta-host`,
`gesta-memory`, `gesta-conformance`, `examples/bank/bank-domain`; 35 tests, clippy `-D warnings` clean, core/host/
bank/conformance build for wasm32 with no tokio/mio/getrandom. Covered: resend (same receipt), `CommandIdReused`,
`STATE_REV` refold (and the loud failure without a bump), view `REV` refold from the inbox, panic in `decide` rolls back
and the object recovers, poison delivery dead-lettered without blocking, per-source order and exactly-once effects
under seeded faults (failed deliveries + lost acks), unasserted events/rejections/dead letters fail stories.
Mutation-checked: an off-by-one in consumer dedupe and a disabled receipt check are both caught.
Decisions and deviations from the sketch above:
- `given` (`Memory::record` / `AggregateKit::record`) fans out to views only, never policies (Alchemy parity: history
  must not re-trigger side effects).
- `Command::Rejection` does not require `PartialEq`; stories compare JSON.
- Views keep an inbox (`UNIQUE(source, seq)`), which doubles as a second dedupe layer: a redelivery that slips past
  the checkpoint fails and is retried into the dead-letter table rather than double-applied. Conformance therefore
  checks dead letters (`Driver::dead_letters`).
- Policy command rejections are delivered (they are domain outcomes) and journaled; stories assert them with
  `then_rejected_by`.
- The async `Domain` client trait moves to M2, where the Worker front needs it; conformance has its own `Driver`.
- To validate on DO SQLite in M2: reading `sqlite_master` (used so reads never create storage), `RETURNING` (version
  fence) and upserts; whether two alarm invocations can overlap on one object (if so, add a drain lease).
  All confirmed or handled in M2.
