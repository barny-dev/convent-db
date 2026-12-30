# Haskell engineering notes

## Last update

`2026-12-30T06:35:00+01:00`

These component-level obligations apply to callers building a runtime. They do not imply that the integrated runtime exists.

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
Runtime unit initialization, deletion, read durability and scheduling are integration responsibilities. Startup implements a whole-span recovery barrier as described below.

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
admitted deletion cutoff across reconstruction. Runtime reclamation, exclusive removal, lifecycle routing and worker scheduling remain the caller's responsibilities. Startup recovery and eligible tombstone cleanup are wired as described below.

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

## Simulator boundaries and deferred validation

The simulator injects faults at operation boundaries, not within syscalls. It
models neither torn writes, partial or spontaneous persistence, nor a namespace
mutation separated from its directory sync. Its fault selector is global by
operation and occurrence, not per file. Dense in-memory files and retained
unreachable nodes limit sparse and long-running workloads. Handle errors do not
always report their path. Passing simulated tests does not establish physical
storage behavior.

After a simulated crash, cancel and join old workers and finish cleanup before
restart: an old worker with the same filesystem record can otherwise issue path
operations in the new execution. Cleanup exceptions may obscure a simulated
crash. Epoch-bound records and exception preservation remain possible follow-up
work if a harness cannot enforce isolation.

Native fault-seam or crashable-filesystem tests are still needed for positive
short transfers, EINTR positioning, zero-progress writes, read errors versus EOF,
partial writes followed by space exhaustion, file-sync failures, directory-sync
failures after mutation and retrying an already completed removal. Native power
loss validation remains needed for metadata compaction, WAL recycling and
retirement, repeated recovery crashes and cross-file durability ordering. WAL
files are prepared without optional physical-space reservation, so a later write
may fail for lack of space. Previously durable WAL corruption is outside the
current recovery scope. Cross-language interoperability needs another
implementation to test against.

## Integration still to validate

Startup implements ownership during create/open, WAL replay, the whole-span
barrier, catalog and Cell recovery and eligible startup tombstone cleanup. The
following remain relevant to the broader runtime or need further coverage:

- Exercise ownership contention, owner death, PID handling and lost creation
  acknowledgments, including preservation of incomplete creation state.
- Verify WAL preflight rejects unsupported valid headers and unknown replay tags
  before destructive repair; check empty-span high-water state, stabilization
  and cleanup ordering, and that physical discovery does not start from P.
- Verify queue release follows R independently of metadata persistence; verify
  cleanup notifications reach both consumers without missed wakeups. A
  coalescing flag is cleared before eligibility checks, and publication must not
  block on a full notification queue. Other prerequisite changes trigger checks.
- Test retirement gates including H = P = Q and advancing Q, and runtime catalog
  cleanup with durable tombstones, exclusive access, durable removal and slot
  reuse. Ensure no partial startup reclamation and repeat recovery across crashes
  before and after metadata persistence.
- Connect WAL workers and read-durability reports to a runtime supervisor and
  scheduler; start and join workers before releasing ownership. Test that a
  persistence failure stops access and wakes waiters. Validate Cell truncation
  with shorter values and cross-component publication ordering.
