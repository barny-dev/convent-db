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

### Cell component

`ConventDB.Cell.Codec` binds a validated Cell descriptor to the database identity
and owns the v1 CREATE, DATA and state-file encodings. `Cell.State` models the
admission and publication turn; `Cell.Store` performs complete-file I/O; and
`Cell.Recovery` provides separate startup redo and runtime reconstruction.

The caller serializes each Cell's admission, deletion, publication and file jobs.
Prepare a write before WAL submission, discard it if submission is rejected or
must wait, and commit its assigned WSID before releasing that admission turn. `planContent`
returns complete common DATA content, ready for the WAL builder.
Protect a successful submission and state installation from asynchronous
cancellation. The supplied publication boundary must include WAL durability and
catalog CREATE readiness. Keep the deletion gate shared with the catalog: closing
it prevents new access but does not discard earlier pending or file work. Preserve
owned read snapshots held before deletion.

File installation is serialized by the caller using `selectInstall` and
`completeInstall`. On required persistence failure or an uncertain outcome, the
supervisor must stop database execution: do not report progress, accept new
ordinary work, or turn admitted work into a rejection. `failInstall` only clears
bookkeeping for safely aborted jobs or isolated test/recovery bookkeeping; it
does not authorize live retry. Namespace retries remain available after restart.
A selected WSID is not reportable until the caller confirms catalog CREATE
persistence. Startup recovery instead folds every captured input, installs the
final state without ordinary receipts, and participates in the whole-span
barrier. Before runtime reconstruction the caller pauses admission and obtains
protected decoded inputs through the retained last admission handle. Finish or
abort any in-flight file job before restoring the state, and retain the last
completed file WSID and catalog CREATE completion for `restore`. A
`WAL.Entry.entryFrame` contains framed bytes, not a Cell DATA body: decode the
frame using `WAL.entryContent`, then decode common content and the Cell body.
Keep reads blocked during lost-state restoration until required eligible
publication has caught up through the previously available state. Preserve any
admitted deletion cutoff across reconstruction. Reclamation, exclusive removal,
lifecycle routing, the worker scheduler and the startup coordinator remain the
caller's responsibilities.

The filesystem interface exposes `syncDirectory` for retrying a namespace barrier
when a directory was created but its original parent synchronization failed.
The simulated backend models that as an operation boundary, not a torn write.

### Startup and Cell recovery

`ConventDB.Startup` provides separate, lock-scoped `create` and `open`
operations. Both return an immutable recovery summary after releasing the
lock; neither exposes a running database or starts WAL workers. The caller
must provision the database root and make its parent directory entry durable
before creation. Both calls require the same dedicated relative WAL directory,
which must not overlap database-owned paths, and an injected PID source;
creation also requires a fresh 16-byte identity source.
Creation reports `DatabaseAlreadyExists` for a valid installed bootstrap;
an incomplete nonempty root and a malformed bootstrap produce distinct errors.

Startup applies captured catalog lifecycle images in WAL order, restores each
affected Cell behind the whole-span barrier, and allows WAL to persist the
recovered frontier only after all required effects are durable. Once the
frontier is known, startup retries eligible Cell tombstone cleanup before
returning. A failed operation requires another open attempt: cleanup can fail
after the frontier has advanced. The lock file is retained. A general runtime
supervisor, ordinary database operations, and background cleanup remain future
integration work.
