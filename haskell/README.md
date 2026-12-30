# Haskell storage engine

## Last update

`2026-12-30T06:32:05+01:00`

This is an experimental implementation of ConventDB components and startup
recovery, not a production database or a complete live API.

## Build and test

On Linux, install GHC, Cabal and a C toolchain. CI tests GHC 9.6.6, 9.6.7,
9.8.4, 9.10.3, 9.12.5 and 9.14.2. From the repository root:

```sh
cd haskell
cabal build all --enable-tests
cabal test all --test-show-details=direct
```

For the startup recovery suite alone:

```sh
cabal test startup-tests --test-show-details=direct
```

The native backend assumes a local Linux filesystem with directory fsync,
`flock`, and `renameat2` with `RENAME_NOREPLACE`. The simulator injects faults
and process crashes or power loss at filesystem call boundaries; it does not
model torn writes or all physical persistence outcomes. See the
[engineering notes](docs/engineering.md) for limitations and caller contracts.

## Explore

- [Filesystem interface](src/ConventDB/FS.hs), [Linux backend](src/ConventDB/FS/Linux.hs) and [simulator](src/ConventDB/FS/Simulated.hs).
- [Metadata](src/ConventDB/Metadata.hs) and [WAL](src/ConventDB/WAL.hs): persistent frontiers and the write-ahead log.
- [Catalog](src/ConventDB/Catalog.hs) and [Cell](src/ConventDB/Cell.hs): component APIs for lifecycle and state.
- [Startup](src/ConventDB/Startup.hs) and [startup tests](test/startup/Main.hs): coordinated recovery and reopen cases. Other component tests live under [test](test/).

`Startup.create` and `Startup.open` hold the database lock for their operation,
then release it and return a recovery summary. They do not return a running
database or start a persistent worker service. Startup replays catalog and Cell
changes behind a whole-span barrier and performs eligible tombstone cleanup.
Runtime supervision, scheduling, reclamation and background cleanup still need
integration; Sequence is specified but not implemented. Component callers must
satisfy the ordering, synchronization and failure contracts in the
[engineering notes](docs/engineering.md).

## Contributing

Follow the [Haskell style guide](STYLE.md). GitHub Actions runs the Haskell
build, tests and style checks on pull requests and pushes to `master`; a branch
can also be selected under **Actions → Haskell → Run workflow**.
