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

### Catalog component

`ConventDB.Catalog` holds immutable admitted roots and prepares lifecycle plans.
`Catalog.Page` validates and preserves packed images, `Storage.Content` handles
common WAL envelopes while leaving storage payloads opaque, and `Catalog.Store`
loads the recovered extent and persists individual lifecycle images. The caller
must serialize catalog admission turns, validate type-owned payloads, and provide
globally fresh SUIDs. A successful WAL submission closes the DELETE gate in its
success hook; the caller then installs the materialized root before releasing the
turn. Serialize all root mutations, including applying reuse eligibility, with
preparation through installation or discard; never install a successor based on a
stale root. Cleanup evidence may arrive asynchronously, but apply it to the latest
root under this same protocol. Discard and revalidate a plan after a capacity wait.
Discard a plan on rejection. Candidate WSIDs supplied by WAL must follow all
previous admissions. Protect the handoff from asynchronous cancellation.

The caller supplies a publication frontier that already accounts for WAL
durability, lifecycle order and storage-unit readiness, and must consult the
authoritative deletion gate at the synchronization boundary for ordinary access.
`lookupVisible` only filters roots: during the interval after the DELETE hook
closes the gate and before root installation it cannot enforce the cutoff alone.
Earlier protected reads may complete, but new lookups and handle access are rejected.
Enumeration waits for the ordered publication frontier. Reuse evidence represents a durable
tombstone, persisted reclamation covering its DELETE, and completed exclusive,
durable removal for that exact identity. Recovery must replay lifecycle images in
WSID order before loading and binding the recovered catalog. File jobs must be
WAL-durable and serialized in WSID order; their sync covers catalog effects only.
Unit initialization, deletion, read durability, scheduling and the startup
barrier are integration responsibilities and are not implemented here.
