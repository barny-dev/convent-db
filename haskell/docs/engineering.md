# Haskell engineering notes

## Last update

`2027-01-01T14:06:00+01:00`

These notes describe shared Haskell component contracts and the current in-process session. Ordinary request scheduling and live storage operations remain integration work.

### Filesystem and WAL ownership

`ConventDB.FS` uses root-relative paths, positional I/O, explicit locking and
file synchronization. Namespace mutations include a parent-directory sync
barrier; content writes and file-size changes require `syncFile` before claiming
durability. A namespace mutation may already be visible when its sync fails:
respect the operation's retry contract, including syncing the parent on an
already completed removal. `syncDirectory` retries a failed directory barrier.
Rename and replace require source and destination to share a parent. Callers own
operation ordering, lock lifetime and recovery.

`WAL.start` and its workers do not acquire database ownership. A live runtime
caller must hold the ownership lock throughout startup and the service lifetime,
start and join all workers, and only then release it. `ConventDB.Runtime` does this for an in-process session. The startup-only coordinator holds the lock for recovery and releases it when returning.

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

See the [Cell implementation notes](cell.md) for type-specific API contracts and recovery evidence.

### Startup and recovery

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
after the frontier has advanced. The lock file is retained. Ordinary database operations and background cleanup remain future integration work.

### Runtime session and shutdown

`Runtime.create` and `Runtime.open` retain the lock and the exact WAL service
created by recovery, then start and supervise its workers before returning an
opaque session. Prefer `withCreate` or `withOpen` for scoped use. Callers using
the raw `create` or `open` functions must mask asynchronous exceptions during
acquisition and install a `close` handler before restoring interruptibility;
otherwise cancellation at the return boundary can leave the owner running without
a reachable session. `readSummary` returns the startup snapshot and is rejected once closing starts or failure is
observed. Ordinary requests are not yet exposed.

One atomic close transition freezes admission and captures the last assigned
WSID. The owner wakes partial WAL batches, waits for WAL durability, protected
users and registered drain obligations, then waits for actual read-durable
reports to advance reclamation through that target. It requests a metadata cycle
and waits for the synchronized, published P before stopping and joining the
workers. Physical disposal can lag. Concurrent closers share the final outcome;
a cancelled waiter does not cancel the owner. Worker or required persistence
failure terminates the execution. The first terminal cause is shared with WAL
waiters; close also reports later worker or lock finalizer failures. The final
close outcome is published after the lock finalizer. Failed execution also waits for protected users to finish;
internal blocking paths must observe terminal failure so they can release their
uses. Internal extension hooks allow future services to freeze, drain and stop
under the same owner. Extension workers must acknowledge the committed stop
in their own execution before returning normally; an unacknowledged return is a
terminal failure. They must register durable work and report only real
synchronized progress. Internal `withUse` callers must keep WAL access within
the protected scope and make blocking work observe terminal failure. A successful
`handoff` remains owned through installation; its caller must register any
remaining durable obligation. An abandoned post-submission installation is
terminal, not an ordinary rejection.

## Simulator boundaries and deferred validation

The simulator provides `injectFault control operation occurrence fault`: it matches
the FS record field name and counts subsequent matching calls. `restart control`
reopens it after a crash, subject to the isolation caveat below.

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

## Evidence and remaining integration checks

The [WAL guide](../../docs/specs/convent-db-wal-implementation-spec.md)
defines the frontiers used below: persisted reclamation P, in-memory
reclamation R, file highest WSID H, recovered durability D and reclaimability Q
(the contiguous storage-unit-read-durable eligible prefix). Readers also gate
physical retirement. Startup recovery and session lifetime are wired; ordinary request scheduling remains unimplemented.

### Ownership and startup

In [startup tests](../test/startup/Main.hs), `testLock` checks simulated
contention preserves the PID; `testCreationFailures` checks incomplete roots,
lost acknowledgment after durable bootstrap and recovery of the identity.
`testLinux` creates and reopens on Linux. The [runtime suite](../test/runtime/Main.hs) also checks independent exec-based contention and reacquisition after killing an owner process; that process-death test does not model power loss.

`testBarrier` checks that P waits for the final Cell sync, a competing open is
rejected during replay, and the final state and frontier are correct. Empty
creation and reopen compare reclamation-file bytes at P=0, demonstrating that
this empty startup span does not duplicate metadata persistence.
`testRepeatedCrashes` exercises simulated power loss before and after forced
metadata persistence, verifies the recovered snapshots at P=3, and compares
reclamation-file bytes across a further open without intervening writes. It also
checks resumed increasing WSIDs. Startup cancellation and
the test harness's partial worker launch and cancellation during joining are
also exercised. The runtime suite separately checks cancellation while a live open is replaying, during partial worker launch and while a close waiter is blocked, as well as an injected launch failure. Native power-loss and live request scheduling still need validation.

### WAL recovery and retirement

The [WAL tests](../test/wal/Main.hs) check that unsupported-header preflight
preserves contents, pure `replaySpan` rejects unknown tags, a P-only high-water
mark and append target survive, process-crash stabilization survives a subsequent simulated
power loss, and interrupted cleanup can be repeated. Integrated preflight
nonmutation for an unknown replay tag still needs explicit verification. A WAL
component test discovers a lineage across a gap and filters the same discovery at
P=0 and P=1. Verify integrated physical discovery independently of persisted
metadata selection. Metadata component tests establish that forcing an equal
nonzero frontier is a no-op. For cleanup, verify the full ordering: stabilization
before disposal, rejected successors highest first, final rejected-tail
truncation, and excluded prefix oldest first. These component simulations do not
prove every ordering or physical persistence outcome.

WAL tests observe nonretirement at Q = H while P < H, exercise persisted-frontier
and reader gates, and check oldest-first retirement. Verify the complete H = P = Q
case and rechecking after Q advances, subject to all other prerequisites.
WAL component tests also exercise reclamation and metadata ordering, failure wakeups
and worker termination. Further verify queue release follows R independently of metadata persistence, and that
initial and subsequent cleanup checks reach both consumers without missed
wakeups. Clear coalescing flags before eligibility checks; publication must not
block on a full notification queue, and other prerequisite changes must also
trigger checks.

### Cell, catalog and runtime

[Cell component evidence](cell.md#evidence) includes reopen after a shorter installation. Startup `testDelete` covers
eligible removal, equality, failure and crash retry, physical removal and
idempotence; `testReuse` exercises reuse. Live runtime cleanup still needs
integration and verification of durable tombstones, exclusive access, durable
physical removal and exact-identity reuse gates. Integrated runtime writes,
publication ordering and catalog and Cell reconstruction remain to be checked.

The runtime suite uses a private fixture to submit a real CREATE, synchronize its catalog and Cell files, report read durability and close with long WAL and metadata timers. It gates WAL, Cell and metadata synchronization and the lock finalizer, holds a retrieval lease across R advancement, and checks P before reopening. A separate race advances the close target while an earlier metadata capture is in flight. Additional checks cover a later unit reporting before an earlier unit is synchronized, cancellation overlapping a gated worker finalizer, scoped acquisition cancellation, and stable failure reporting through sibling and lock finalizer failures. The WAL component suite independently gates candidate selection against admission freeze. The runtime suite also checks terminal worker and retrieval, WAL write and sync, Cell sync, metadata append, sync and close, compaction and late WAL descriptor-close failures, with recovery after simulated power loss where applicable. Ordinary request scheduling, real caller operations, live cleanup, additional cancellation windows and the complete failure matrix still need integrated validation.
