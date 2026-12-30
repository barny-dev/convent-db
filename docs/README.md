# ConventDB design

## Last update

`2026-12-30T06:32:05+01:00`

These are dated public snapshots of the externally maintained design, not a
second source of truth. Their update timestamps identify the upstream revision, except for the Haskell
metadata guide: its source is dated `2026-12-26T14:01:42+01:00`; the public
copy updates two links to the consolidated engineering notes. The specifications describe intended behavior; consult the
[Haskell implementation](../haskell/README.md) for what runs today.

Read in this order:

1. [Core](specs/convent-db-core-spec.md) — storage units, ordering and durability.
2. [Metadata](specs/convent-db-metadata-spec.md) and [WAL](specs/convent-db-wal-implementation-spec.md) — bootstrap, frontiers, logging and recovery.
3. [Catalog](specs/convent-db-catalog-spec.md), [Cell](specs/convent-db-cell-spec.md) and [Sequence](specs/convent-db-sequence-spec.md) — unit lifecycle and storage types. Sequence is not implemented yet.

Implementation guides: [Linux I/O](specs/convent-db-linux-io.md),
[Haskell metadata](specs/convent-db-haskell-metadata.md), and
[Haskell services](specs/convent-db-haskell-services.md). Guides can describe
planned interfaces as well as implemented ones.

To refresh, a maintainer copies the current canonical Markdown with its original
basename and timestamp, compares the copy with its source, reviews it for public
release and checks links. Readers need no private access to use these snapshots.
