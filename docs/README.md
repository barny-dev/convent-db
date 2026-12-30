# ConventDB design

## Last update

`2026-12-30T09:15:27+01:00`

The specifications in [specs/](specs/) describe the design applicable to work
in this repository. They describe intended behavior; consult the
[Haskell implementation](../haskell/README.md) for what runs today.

Read in this order:

1. [Core](specs/convent-db-core-spec.md) — storage units, ordering and durability.
2. [Metadata](specs/convent-db-metadata-spec.md) and [WAL](specs/convent-db-wal-implementation-spec.md) — bootstrap, frontiers, logging and recovery.
3. [Catalog](specs/convent-db-catalog-spec.md), [Cell](specs/convent-db-cell-spec.md) and [Sequence](specs/convent-db-sequence-spec.md) — unit lifecycle and storage types. Sequence is partially specified and unimplemented; its recovery and persistence design remains open, and its lifecycle terminology needs reconciliation with Core.

[Future work](specs/convent-db-future-work.md) records deferred design decisions,
distinct from implementation follow-ups in the engineering notes.

Implementation guides: [Linux I/O](specs/convent-db-linux-io.md),
[Haskell metadata](specs/convent-db-haskell-metadata.md), and
[Haskell services](specs/convent-db-haskell-services.md). Guides contain
still-applicable contracts alongside historical implementation milestones and
planned interfaces. For example, the metadata guide includes requirements for
the first metadata PR. Its link correction on 2026-12-30 did not change the
technical content of the `2026-12-26T14:01:42+01:00` revision. Consult the
[Haskell README](../haskell/README.md) and [engineering notes](../haskell/docs/engineering.md)
for current implementation status.
