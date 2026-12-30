# Convent-DB Haskell implementation guide for database metadata

## Last update

`2026-12-30T06:33:11+01:00`

## 1. What survives a restart?

Persist two things at the database root. A valid `bootstrap.dat` identifies a completed database. The valid prefix of `reclamation.dat` tells recovery how much WAL history it may exclude. The WAL establishes its durability frontier from the retained history and that prefix. No third file stores the current WAL durability frontier.

[Database Metadata §§2–6](./convent-db-metadata-spec.md) defines the format and protocol. [Core §§2, 6–7](./convent-db-core-spec.md) and [WAL §§6–8](./convent-db-wal-implementation-spec.md) define the ordering constraints. This guide sets the Haskell implementation scope for the metadata PoC. Those choices can change independently of the format. Code fragments show interfaces and selected paths through them.

| Progress | Owner | Consequence |
|---|---|---|
| A, admitted | WAL admission | Upper bound on assigned work |
| D, WAL durable | WAL completion or recovery | WAL durability waits can complete |
| Q, reclaimable | WAL processing SU read-durability reports | Contiguous eligible prefix in queue order |
| R, reclaimed | WAL reclamation | Release volatile entries subject to lifetime protection |
| P, persisted reclamation | Metadata | Exclude history on restart and recheck physical cleanup |

Maintain `P ≤ R ≤ Q ≤ D ≤ A`. The writer samples **R**. It needs no queue slot, file range, SU report or per-entry acknowledgment. A caller waiting for WAL durability continues to use `awaitDurability` from [Haskell services §5](./convent-db-haskell-services.md). It never waits for the metadata timer.

### Scope of the first metadata PR

Deliver one independently testable layer over the existing `ConventDB.FS`. It must build and run with neither a WAL nor a database supervisor present.

| Implement in this PR | Caller or later integration work |
|---|---|
| Validate an opaque identity, read and install bootstrap, create the initial reclamation file | Provision the root, hold the lock, write the PID, generate the identity and orchestrate database creation |
| Inspect reclamation, stabilize its prefix and force an authorized startup target | Discover and clean up WAL history, replay changes and establish the global recovery barrier |
| Sample R, persist and publish P, run one periodic writer and compact | Compute Q and R, retire WAL files, remove storage units and reuse tombstones |
| Supply the minimal shared types and CRC32C primitive below | Launch and supervise services, gate access and coordinate database shutdown |

Sections 3 and 5 describe the full ordering so callers know when to invoke metadata. Implement only the metadata operations in those sequences. Section 9 separates acceptance tests for this PR from integration tests for future components.

## 2. Modules and ownership

Under `haskell/src/ConventDB/` keep the following responsibilities separate.

- `Metadata.Codec` handles exact byte layouts and pure validation. Place the CRC32C primitive in a shared module for future WAL use. Keep the chain input specific to metadata.
- `Metadata.Store` implements bootstrap installation, inspection, prefix repair, append and replacement over `FS f`. It owns root-relative paths and checked offsets.
- `Metadata` exposes the read handle, startup functions and a single writer action using [Haskell services §2](./convent-db-haskell-services.md). The database coordinator owns the lock, startup order, failure state and worker lifetime.

Reuse or introduce a shared unsigned 64-bit `WSID` type. Reuse or define the minimal `Service a` and `Worker` records from [Haskell services §2](./convent-db-haskell-services.md) in a shared module. No generic supervisor, registry or worker framework belongs here. Keep constructors for identity and validated state private. A strict 16-byte `ByteString` with a length-checking constructor suffices for the identity. Add `binary` and `stm` to the consuming Cabal component if using the sketches below. The current FS library does not supply these dependencies. Keep supervisor dependencies such as `async` at the service boundary.

```haskell
data Cursor = Cursor
    { covered :: !WSID
    , chain   :: !Word32
    , next    :: !Word64
    }

data Scan = Scan
    { accepted :: !Cursor
    , observed :: !Word64
    }

newtype Metadata = Metadata { readPersisted :: STM WSID }

data Hooks = Hooks
    { readReclaimed :: STM WSID
    , onPersisted   :: WSID -> STM ()
    }

readBootstrap      :: FS f -> IO DatabaseIdentity
installBootstrap   :: FS f -> DatabaseIdentity -> IO ()
createReclamation  :: FS f -> IO ()
inspectReclamation :: FS f -> IO Scan
stabilize          :: FS f -> Scan -> IO Cursor
forceStartup       :: FS f -> Cursor -> WSID -> IO Cursor
newMetadata        :: FS f -> Config -> Hooks -> STM Bool -> Cursor
                   -> IO (Service Metadata)

-- Internal synchronous step, also exercised directly by tests.
persistOnce        :: FS f -> Hooks -> TVar WSID -> Cursor -> IO Cursor
```

The cursor names the last accepted WSID, its **stored** checksum and the first unused byte. The header alone supplies all three. Keep the cursor local to the startup coordinator, then transfer it once to the writer loop. Expose only a read action over a private `TVar WSID`. Seed it from the cursor returned by startup. The caller supplies `readReclaimed`, a nonblocking snapshot of R, and `onPersisted`, a nonblocking STM callback for a newly published P. The caller also owns a stop flag and passes its read action as the `STM Bool` argument. The worker captures that action without changing the shared `Worker` interface. Construct all handles before launching workers. No module needs to import another service's mutable internals.

Keep the cursor and scan constructors internal. Expose read access to the accepted WSID so the coordinator can compute the replay span. Keep the mutable publication cell and `persistOnce` out of the public handle. `Config` carries a positive persistence interval and compaction threshold. Reject invalid settings before starting the worker.

Use a separate open/close bracket per append in the PoC. At one append per second this keeps descriptor ownership simple. Compaction runs between brackets, so the next open always selects the installed file. A later long-lived descriptor optimization must switch handles before another append can begin.

## 3. Create and identify the database

The caller provides a locked session and the identity bytes. Metadata implements `createReclamation`, `installBootstrap` and `readBootstrap`. The full order below is the caller’s integration contract.

Construct paths with `fileName` and `root </> component`, handling the `Either` once. Use [the FS record](https://github.com/barny-dev/convent-db/blob/master/haskell/src/ConventDB/FS.hs) for all database I/O. See also [Linux I/O §§2–4](./convent-db-linux-io.md).

1. The caller supplies an FS rooted at the database directory. Creation may first create the root and must ensure its parent entry is durable. A record already rooted inside that directory cannot synchronize its parent. Arrange that step in the outer directory setup, for example with `createDirectory` on a parent-rooted FS.
2. Use `withFile fs lockPath OpenOrCreate` around the entire owned session. Call `lockExclusive fs h` before listing or reading database state. Map lock contention (`LockUnavailable`) to `DatabaseInUse`. After acquisition use `setFileSize fs h (Size 0)` and `writeAt fs h (Offset 0) pidBytes`. Supply the PID from the environment. The existing `withExclusiveLock` hides the handle needed for this write. Never unlink the lock.
3. Only a directory containing just `db.lock` permits creation. Opening that state fails. A valid existing bootstrap means already created, even after a lost response. Preserve a nonempty incomplete database on either operation. Reject unsupported formats. Never promote a temporary bootstrap on retry.
4. During creation obtain 16 random bytes once from an injected identity source. Initialize the catalog, WAL and `reclamation.dat` (exclusive `CreateNew`, write the zero-base header at offset zero, `syncFile`, close). Finish all required file and namespace barriers before publishing the identity.
5. Write the 32-byte bootstrap to a fresh same-directory temporary file with `CreateNew`. Synchronize and close it. Call `renameFile fs tmp bootstrapPath` for no-replace installation. Its successful return includes the directory barrier. Do not overwrite an existing bootstrap.
6. On open use `ReadOnly`, check the exact size before reading and validate the whole bootstrap before exposing the identity. Pass its bytes unchanged to [Cell](./convent-db-cell-spec.md) header validation and construction. [Catalog](./convent-db-catalog-spec.md) pages carry no database identity. Database version, WAL header version and storage type versions have separate validation rules.

## 4. Encode and scan

Use explicit `putWord32le`, `putWord64le` and matching getters. Convert the small `runPut` results to strict bytes. Write literal signatures and identity bytes with `putByteString`. Reject trailing bytes in each fixed-size decoder. Avoid derived record encodings, host order, length-prefixed strings and structure padding.

| Object | Bytes before checksum | Final four bytes |
|---|---|---|
| Bootstrap, 32 bytes | ASCII `CVDBROOT`, LE32(1), identity[16] | CRC32C of first 28 bytes, little-endian |
| Header, 20 bytes | ASCII `CVDBRECL`, LE64(base) | CRC32C of first 16 bytes, little-endian |
| Entry, 12 bytes | LE64(target) | CRC32C of the 20-byte chain input, little-endian |

For a cursor `c` the input is `LE64(covered c) || LE32(chain c) || LE64(target)`. Compute a fresh CRC32C over these bytes using [WAL Appendix A.1](./convent-db-wal-implementation-spec.md). The preceding checksum is data. Do not use it as the initial register. Require `target > covered c`, allowing gaps.

Inspect the canonical file with `withFile fs path ReadOnly`. Capture `Size n` once. Fail startup on a missing file, fewer than 20 bytes, bad signature or invalid header CRC. Start at `Cursor base headerCRC 20`. In a strict tail-recursive loop maintain `next <= n`.

1. If `n - next < 12`, return the cursor and observed size. A nonzero remainder is a rejected suffix.
2. Otherwise use `readExactlyAt fs h (Offset next) 12`. An unexpected short read within the measured extent or another I/O failure aborts startup.
3. If the decoded WSID does not increase or the checksum fails, return the previous cursor immediately. Ignore everything from this entry onward.
4. Advance to the decoded WSID, stored checksum and `next + 12`. The remaining-length check proves this addition fits.

Read at most one entry at a time for the initial implementation. Memory usage stays bounded regardless of compaction frequency. Keep inspection read-only. Neither the file size nor a temporary replacement supplies a frontier.

## 5. Recover before starting the timer

The coordinator sequences these phases under the lock. Metadata implements `inspectReclamation`, `stabilize` and `forceStartup` and supplies the runtime handle and worker. No normal cleanup consumer or periodic writer runs yet.

1. Validate bootstrap. Have the WAL preflight **all** canonical headers for unsupported versions and discover the physical sequence from the earliest index with its ordinary stop rules. Never select a scan start from P.
2. Inspect reclamation. Use the accepted value P₀ to initialize R and filter the discovered prefix. Capture D₀ as the last remaining ordinary WSID, or P₀ if none remains. Restore A from D₀ for consecutive allocation. Preserve the structural end, restart file selection inputs and high-water information before cleanup. Check every replay tag in `(P₀, D₀]`. An unknown tag stops recovery with WSID, SUID and tag before destructive work.
3. Stabilize the scan with exclusive writer ownership. Reopen `ReadWrite`, verify the observed size is unchanged, and if needed call `setFileSize fs h (Size next)` to discard the rejected suffix. Call `syncFile fs h` even on a clean scan before disposal. A process crash can leave a complete valid append visible without a completed durability barrier. A failed barrier stops recovery.
4. Let the WAL perform [§8.5 cleanup](./convent-db-wal-implementation-spec.md#85-interrupted-tails-and-recovery-cleanup). Durably exclude rejected successors highest first, then durably truncate the final rejected tail, then retire whole excluded prefix files oldest first. Protect every file intersecting the captured span. Metadata does no WAL deletion.
5. Dispatch the span in increasing WSID order, retaining tombstone targets. Wait for **all** affected units, including catalog and required type-specific state and namespace work, to reach read durability. Hold back startup reclamation even if an early prefix finishes first.
6. The WAL can now publish eligibility and R through D₀. Check that R covers D₀. Call `forceStartup` synchronously with D₀ using the append routine below. Equality returns the unchanged cursor. A lower target is an invariant failure. Require the resulting P to equal D₀ before opening access. The consecutive allocator must never wrap.
7. Initialize the runtime service from this final cursor and arrange initial cleanup checks against current state. This covers startup advances made before consumers existed. Enable ordinary access only after the remaining startup gates pass.

**Precondition for `forceStartup`.** The caller must establish the global read-durability barrier and publish R through the captured D₀ before passing D₀ to metadata. A WSID alone cannot prove this. The function takes the stabilized cursor, rejects regression, skips equality and otherwise returns a new cursor only after the append and sync succeed. It does not fire the runtime callback. Step 7 covers the initial cleanup check.

If recovery stops after SU persistence but before the forced entry survives, the next startup may replay those changes. Recovery application must remain repeatable. If the entry survives, its coverage is safe because the global barrier preceded the append.

## 6. Persist once and publish once

Use one append routine for startup and runtime. In this sketch `prepareEntry` validates strict increase, checks that adding 12 fits the offset representation, builds the bytes and returns the successor cursor. Treat encoding or invariant failure as fatal. The FS also checks backend offset limits.

```haskell
appendSynced :: FS f -> Path -> Cursor -> WSID -> IO Cursor
appendSynced fs path c target = do
    (bytes, successor) <- prepareEntry c target
    withFile fs path ReadWrite $ \h -> do
        size <- getFileSize fs h
        unless (size == Size (next c)) $
            throwIO UnexpectedReclamationLength
        writeAt fs h (Offset (next c)) bytes
        syncFile fs h
    pure successor
```

The equality check detects a stale cursor or missed repair. Never seek past unexpected bytes, overwrite an unexplained tail or open with implicit creation. `writeAt` already completes short writes in the backend. A successful return from `syncFile` covers the length as well as contents.

On each tick (default one second), the single writer calls `persistOnce`. This step has no timer or thread of its own. In one STM transaction, read R and the private P cell and require P to equal `covered c`. If R equals P, return the unchanged cursor without an append or callback. If R is smaller, stop on a broken invariant. Otherwise call `appendSynced` on the canonical reclamation path with the captured R outside STM. Commit `publish` below with the old and returned cursors, then return the successor. This is the sole runtime write to the public frontier.

```haskell
publish :: TVar WSID -> Hooks -> Cursor -> Cursor -> STM ()
publish p hooks old new = do
    current <- readTVar p
    r <- readReclaimed hooks
    unless (current == covered old && current < covered new
            && covered new <= r) $
        throwSTM InvalidReclamationProgress
    writeTVar p (covered new)
    onPersisted hooks (covered new)
```

After `persistOnce`, check whether compaction is due and carry the resulting cursor into the next iteration. The second read of R checks the bound only. For example, with P = 40 and R = 52 at capture, R may advance to 65 during the sync. Publish 52. The next interval can persist 65. Publishing 65 now would let cleanup destroy history the file does not yet exclude.

The callback commits in the same transaction as P. It must not wait, retry for capacity or perform I/O. Invoke it only on a strict runtime advance. Database wiring connects it to cleanup consumers. Metadata has no dependency on either cleanup implementation.

### Future cleanup consumers

Use coalescing signals, for example setting a pending `TVar Bool` to true. A consumer waits for true and clears it in one STM transaction **before** it checks current eligibility. A concurrent advance then leaves another pass pending. Never block publication on a full queue. Do not retain an STM transaction across FS operations.

- **WAL cleanup** rechecks the oldest file. For a nonempty file with highest WSID H require `H <= P` and **`H < Q`**, plus durable seal, recoverable high-water state, exclusive access, reader protection and the reserve policy. A blocked file prevents bypass. Preserve WAL rechecks for seal and reader events. Also recheck when Q crosses a waiting file's strict bound, since P may already cover H.
- **Catalog cleanup** rechecks durable tombstones with `deletion_wsid <= P`. Obtain exclusive access and finish durable type-specific removal before permitting slot reuse. Recheck when the other prerequisites become true as well. P may have advanced first.

## 7. Compact between appends

Use an implementation-configurable positive entry threshold. The PoC default is 4,096 entries, or 49,172 bytes including the header. At one advance per second this gives about 68 minutes between replacements. Count entries with `(next - 20) div 12`. Check also on an idle tick after restart so an already long file can compact. A skipped tick writes no duplicate entry.

1. With the writer idle between appends, build a header from its published P, even when R has moved ahead. Calculate a fresh header CRC.
2. Open a fresh temporary sibling with `CreateNew`. Use a distinct candidate on a known temporary-name collision. Never choose a leftover file by size, timestamp or apparent coverage.
3. Write exactly 20 bytes at zero, `syncFile` and close. Call `replaceFile fs tmp reclamationPath`. The current Linux backend performs the atomic replacement and parent synchronization as one FS operation. There is no separate directory-sync method.
4. Only on success continue with `Cursor p newHeaderCRC 20`. Leave public P untouched. The next bracket reopens the canonical name. Serialize the entire sequence with appends.

Before and after replacement the canonical file represents the same P. A failed replacement can leave its visible outcome uncertain. Terminate rather than resuming on an assumed inode. On restart inspect only the canonical path. Residual temporary files confer no authority. Any housekeeping must respect incomplete creation and the startup prechecks.

## 8. Failure and shutdown

Return one unstarted worker action. Wait in STM for either a timer (for example `registerDelay`) or the injected stop flag. Give stop priority if both are ready. Coalesce missed ticks. If stop arrives during an append, complete its sync and publication on success, then stop before starting compaction. Finish any compaction already in progress. Do not start another tick. Propagate failure to the owner.

The future supervisor keeps cleanup consumers available through the last publication and joins all workers before releasing the lock. A final timer flush is optional for this design. A lagging P leaves replayable WAL. The startup force remains mandatory.

Bracket every handle. Protect the transition from successful I/O to STM publication and loop-state handoff with `mask`, restoring interruptibility for blocking work. A cancelled or failed write, sync, close or installation with uncertain outcome must never return the old cursor to a continuing writer. Do not restart just the worker. Follow [Core §2.5](./convent-db-core-spec.md#25-required-persistence-failures) for failed required persistence, including storage exhaustion. The worker propagates the error. The database supervisor must then stop access, signal failure to waiters and terminate the execution. Preserve operation, path and offset diagnostics. Never turn an admitted change into a rejection.

The PoC assumes interrupted appends preserve previously synchronized bytes. A broken chain detects a rejected continuation. It cannot reconstruct a lost durable prefix after the corresponding WAL has been discarded.

## 9. Acceptance tests

### Golden bytes

These hexadecimal strings are in file order. The bootstrap fixture uses identity bytes 00 through 0f. Check CRC32C of ASCII `123456789` against `0xe3069283` first.

| Object | Hexadecimal bytes |
|---|---|
| Bootstrap v1 | `43564442524f4f5401000000000102030405060708090a0b0c0d0e0f65772cd9` |
| Initial header | `435644425245434c00000000000000006f8d27a4` |
| Header at 40 | `435644425245434c28000000000000002cec1ceb` |
| Append 47 after that header | `2f00000000000000850a253a` |
| Append 52 after 47 | `340000000000000079840a5d` |
| Append 65 after that entry | `4100000000000000e506b71e` |
| Replacement header at 52 | `435644425245434c34000000000000002f634c0c` |
| Append 65 after replacement | `4100000000000000d7d87bdc` |

For base 40 followed by 47 and 52, append each possible 1–11 byte prefix of a further entry. Require P = 52 and next = 44. Repair to 44, force 65 after the barrier and reopen at 56. Repeat with a full bad checksum, correctly checksummed equal and decreasing values, and an apparently valid entry after a rejected one. A read fault at a measured complete entry must fail startup without repair.

### Required in the metadata PR

Use the real FS backends with injected inputs for identity, R, the stop flag and publication observations. Drive `persistOnce` synchronously for publication tests. A small worker test covers timer and stop behavior. Do not build substitute WAL, catalog or supervisor implementations.

Use `newSimulatedFS` and `injectFault control operation occurrence fault`. Count matching calls from injection, isolate unrelated workers and join the interrupted execution before `restart control`. Construct fresh handles and services. Exercise both `ProcessCrash` and `PowerLoss` with `CrashBefore` and `CrashAfter`. Use a controlled tick and a gate around the FS record for races. Assert ordering through explicit synchronization rather than sleeps.

| Boundary | Required observation |
|---|---|
| Bootstrap installation | Read back the exact supplied identity. A failed install never overwrites an existing bootstrap. A temporary file alone cannot supply identity. |
| Bootstrap or header validation | Reject wrong size for bootstrap, wrong magic, unsupported database version, invalid checksum or missing required file. Never reset to zero. |
| Initial file and scan | Creation leaves only a valid zero-base header. Inspection never writes. Repair truncates only the rejected suffix and synchronizes the accepted length. |
| Forced persistence | A lower target fails, equality leaves the file unchanged and a higher authorized target is immediately durable. Seed runtime P from the resulting cursor without a runtime notification. |
| After write, before sync | Public P stays old. A process restart may see the complete new entry. A simulated power loss drops the unsynchronized append. Stabilize accepted coverage before disposal. |
| After sync, before publication | Restart accepts the synchronized entry. No runtime consumer acted on the unpublished value. |
| Runtime publication | With P = 40 and R = 52, block sync and advance R to 65. No early publication. Observe 52 and then 65 on separate steps. Each committed callback observes matching P. Equality does no append or notification. Regression fails. |
| Compaction at every FS boundary | Old chain or replacement header gives identical P. Verify the next append with the matching golden bytes. |
| Required persistence error | Inject `Fail StorageExhausted` on write and failures on sync, close and replacement. Propagate failure without speculative publication or continuation on a stale cursor. A failed compaction preserves the already published P. |
| Stop flag | Stop wakes an idle writer. Stop during an append lets a successful publication finish and prevents further work. Failure still escapes the worker. |

### Regression test for two consecutive crashes

1. Start with a synchronized base of 40. Inject `CrashAfter ProcessCrash` on the entry write for 52, before synchronization.
2. Restart and inspect the file. The simulator retains the complete volatile entry. Require an accepted value of 52 and no rejected suffix.
3. Stabilize the clean scan. Before any further write, inject `CrashBefore PowerLoss` on the next `openFile` and attempt a read-only open, then restart again.
4. Require the recovered prefix to end at 52. As a control, repeat from a fresh fixture omitting stabilization and expect 40. This checks the clean-file barrier without deleting any WAL.

Seed malformed bytes explicitly via the FS and synchronize them before testing the scanner. The simulator models faults at record-call boundaries. It does not tear writes or split a successful rename from its directory barrier. See [FS follow-ups](../../haskell/docs/engineering.md#simulator-boundaries-and-deferred-validation). Run metadata creation, bootstrap installation, replacement, append and reopen tests against `ConventDB.FS.Linux` in a disposable directory as well. A successful reopen alone does not establish power-loss safety.

### Deferred integration tests

Record these cases in the repository using the pattern of [FS follow-ups](../../haskell/docs/engineering.md#simulator-boundaries-and-deferred-validation). Identify the missing component, consequence and milestone for each test. These cases do not gate the metadata PR.

| Integration boundary | Required observation when available |
|---|---|
| Lock contention and interrupted creation | Contender leaves PID intact. Before installation preserve incomplete state. A successful installation followed by lost acknowledgment yields already created on retry. |
| Scan and cleanup | An unsupported otherwise valid WAL header anywhere or unknown replay tag stops before repair. With no remaining entries use D = P, preserve the high-water mark and append nothing. |
| Queue and cleanup notifications | Queue release may proceed independently of P. Initial checks and later notifications reach both cleanup consumers without missed wakeups. |
| One SU delayed during replay | No partial startup reclamation. Access stays blocked through the forced sync. A second crash repeats recovery from the surviving prefix. |
| Cleanup at equality | H = P = Q blocks normal file retirement. Advancing Q past H permits recheck. A durable tombstone at P can proceed subject to its own gates. |
| Database supervisor | Persistence failure stops service, releases waiters with failure and leaves no running worker when the database lock is released. |
