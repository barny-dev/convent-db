# ConventDB — Haskell implementation

## Last update

`2026-12-31T20:54:52+01:00`

This first implementation puts ConventDB's [language-independent specifications](../docs/README.md) into Haskell components, integrated startup recovery and a supervised in-process session. You can build and exercise the components, recovery and session lifecycle today. The [project methodology](../README.md#development-methodology) describes how this work is developed.

## Current capabilities

The [runtime session](src/ConventDB/Runtime.hs) creates or opens a database under exclusive ownership and supervises the recovered WAL workers. Closing freezes admission, forces the durability frontiers and joins the workers before releasing the lock. `readSummary` returns the immutable startup snapshot, not a live catalog view. The session exposes no ordinary read/write requests; scheduling, external request handling and a standalone executable remain future work.

## Build and test

On Linux, install GHC, Cabal and a C toolchain. CI tests GHC 9.6.6, 9.6.7, 9.8.4, 9.10.3, 9.12.5 and 9.14.2. From the repository root:

```sh
cd haskell
cabal build all --enable-tests
cabal test all --test-show-details=direct
```

For the startup and runtime lifecycle suites, from the repository root:

```sh
cd haskell
cabal test startup-tests runtime-tests --test-show-details=direct
```

The native backend assumes a local Linux filesystem with directory fsync, `flock`, and `renameat2` with `RENAME_NOREPLACE`. The same filesystem interface supports native I/O and deterministic fault injection in the simulator. The simulator models faults, process crashes and power loss at filesystem call boundaries, not torn writes or all physical persistence outcomes. See the [engineering notes](docs/engineering.md) for limitations and caller contracts.

## Shared responsibilities

Each link connects design with implementation and evidence:

- [Linux I/O guide](../docs/specs/convent-db-linux-io.md) → [FS interface](src/ConventDB/FS.hs), [Linux](src/ConventDB/FS/Linux.hs) and [simulated](src/ConventDB/FS/Simulated.hs) backends → [filesystem tests](test/Main.hs).
- [Metadata specification](../docs/specs/convent-db-metadata-spec.md) → [metadata](src/ConventDB/Metadata.hs) → [metadata tests](test/metadata/Main.hs).
- [WAL guide](../docs/specs/convent-db-wal-implementation-spec.md) → [WAL](src/ConventDB/WAL.hs) and [recovery](src/ConventDB/WAL/Recovery.hs) → [WAL tests](test/wal/Main.hs).
- [Catalog specification](../docs/specs/convent-db-catalog-spec.md) → [catalog](src/ConventDB/Catalog.hs) and [store](src/ConventDB/Catalog/Store.hs) → [catalog tests](test/catalog/Main.hs).
- [Core specification](../docs/specs/convent-db-core-spec.md) → [common storage content](src/ConventDB/Storage/Content.hs) and [startup coordinator](src/ConventDB/Startup.hs) → [startup tests](test/startup/Main.hs).

User storage types currently include:

- [Cell](../docs/specs/convent-db-cell-spec.md): component implemented; ordinary live runtime is not. See the [Haskell implementation notes](docs/cell.md).
- [Sequence](../docs/specs/convent-db-sequence-spec.md): partially specified and planned, not implemented; recovery and persistence design remains open.

## When can startup advance the persisted reclamation frontier?

[Startup.recover](src/ConventDB/Startup/Internal.hs) supplies WAL with a record callback and a whole-span barrier. [WAL.start](src/ConventDB/WAL.hs) prepares recovery and calls `Recovery.finishStartup`, which applies captured records in order, then calls the barrier for the affected units. The coordinator persists catalog lifecycle images and restores the affected units before the barrier returns. Only then does recovery force the recovered frontier through [metadata](src/ConventDB/Metadata.hs).

In [testBarrier](test/startup/Main.hs), blocking the final required sync leaves the persisted frontier unchanged and a competing open is rejected immediately with `DatabaseInUse`; after release, recovery returns the expected frontier and state. This is evidence for that barrier, not every crash behavior. Physical WAL retirement still depends on its other reclamation gates.

`Startup.create` and `Startup.open` hold the database lock for their operation, release it and return a recovery summary. They do not return a running database or start a persistent worker service. Startup performs eligible tombstone cleanup. `Runtime.create` and `Runtime.open` retain the same recovered WAL and lock in a supervised session; `Runtime.withCreate` and `Runtime.withOpen` provide scoped use. Live request scheduling and cleanup remain unimplemented. See [engineering notes](docs/engineering.md) for existing coverage and outstanding obligations.

## Contributing

Follow the [Haskell style guide](STYLE.md). GitHub Actions runs the Haskell build, tests and style checks on pull requests and pushes to `master`; a branch can also be selected under **Actions → Haskell → Run workflow**.
