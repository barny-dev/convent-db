# ConventDB

Haskell proof of concept.

The `ConventDB.FS` interface exposes root-relative paths, positional I/O,
locking, file synchronization and namespace operations. `ConventDB.FS.Linux`
implements it with the `unix` package and isolated native wrappers for
positional I/O, `flock`, and no-replace rename. Namespace changes include the
parent-directory synchronization barrier; writes to file contents still need
`syncFile`. Callers own ordering, locking lifetime and recovery.

`ConventDB.FS.Simulated` supplies deterministic, call-boundary failure and
crash injection. `injectFault control operation occurrence fault` selects an
operation by its record field name and counts subsequent matching calls.
`restart` reopens the simulator after a crash. It models process crashes and
power loss, not partial writes, torn sectors or spontaneous persistence.

Run `cabal test` on Linux with GHC, Cabal and the C toolchain installed. The
Linux implementation assumes a local filesystem supporting directory fsync,
`flock` and `renameat2` with `RENAME_NOREPLACE`.

See [FS-FOLLOWUPS.md](FS-FOLLOWUPS.md) for accepted simulator limitations and
pending filesystem and database integration tests.

The metadata component provides bootstrap and reclamation persistence over the
filesystem interface. Run its separate checks with
`cabal test metadata-tests --test-show-details=direct`. Integration work and
future cross-component checks are recorded in `METADATA-FOLLOWUPS.md`.

See [STYLE.md](STYLE.md) for Haskell formatting, module/import conventions,
and the pinned tools to run before submitting changes.
