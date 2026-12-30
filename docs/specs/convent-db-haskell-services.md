# Convent-DB Haskell implementation guide for background services

## Last update

`2026-12-25T11:06:27+01:00`

## 1. Who waits for a write?

Queue CREATE and DELETE on the resident catalog handler and data writes on the target storage unit (SU) handler. A shared worker submits the change to the WAL, installs the resulting state in memory under its WSID and replies. The **caller** then waits for WAL durability. The worker is free to serve another handler. File workers persist the change separately.

This guide describes the Haskell proof of concept. The [core lifecycle](./convent-db-core-spec.md#3-ordinary-change-lifecycle-and-confirmations) and the storage specifications define the behavior across implementations. The Haskell types below illustrate the division of work.

## 2. Construct and supervise services

```haskell
data Service a = Service
    { handle  :: a
    , workers :: [Worker]
    }

data Worker = Worker
    { workerName :: String
    , runWorker  :: IO ()
    }

newWAL :: FS f -> WALConfig -> RecoveredWAL f -> IO (Service WAL)
```

Construct handles and worker actions first. Wire the handles together, then start the actions under the database supervisor using `async`. Keep startup recovery and its completion barrier ahead of ordinary access. The supervisor owns the worker lifetimes. Failure of required persistence follows [Core §2.5](./convent-db-core-spec.md#25-required-persistence-failures). A failed service must not strand waiters or turn an admitted write into a rejection.

## 3. Find a handler and take a read

Look up the SUID in a shared table. On a miss, one caller starts opening the handler. Concurrent callers join that opening. Protect the transition from lookup to use so idle eviction cannot create a second active handler for the same unit.

A read checks the lifecycle gate and acquires a protected, coherent snapshot directly where possible. A cold read may wait for opening. For a Cell the snapshot is one immutable version and payload pair. The latest admitted version can be ahead of it.

Serialize the [DELETE cutoff](./convent-db-catalog-spec.md#6-deletion-retained-tombstones-and-slot-reuse) with snapshot acquisition and admission. Successful DELETE admission immediately blocks new reads and write admissions. Queued requests have no reservation. Earlier protected reads may finish and earlier admissions retain their outstanding work.

Evict after an idle interval only when the handler has no users, queued or scheduled work, running or parked turns, reconstruction, outstanding application or persistence, or unreported durability. Coordinate closing with lookup. A fresh open must still respect the lifecycle gate.

## 4. Schedule one admission at a time

Use a bounded `TBQueue` per handler and a shared `TQueue` of ready handlers across SU types. A small fixed, configurable pool takes turns from the ready queue. One worker suffices for debugging. An idle SU consumes no worker.

| Handler state | Scheduler action |
|---|---|
| `Idle` | Enqueueing the first request also puts one handler token on the ready queue and sets `Scheduled`. |
| `Scheduled` | A worker claims the token and sets `Running`. More arrivals add requests only. |
| `Running` | Resolve one head request. If another remains, put the handler at the tail as `Scheduled`. Otherwise set `Idle`. |
| `WaitingForWALCapacity` | Retain the head and register for capacity. Release the worker. On replenishment, schedule the handler once and recheck eligibility on its next turn. |

Use STM to couple each queue decision to its state transition. In particular, check capacity and register a wait atomically so replenishment cannot be missed. If reserve blocks run out below the limit, park the handler. At the configured bound the WAL may instead reject the submission. Neither case assigns a WSID. Let a full handler queue block the caller before enqueueing. Avoid an unhandled STM `retry` for staging space inside a worker turn, since that would tie up a pool worker. See [WAL §2.3](./convent-db-wal-implementation-spec.md#23-capacity-and-reserve-blocks).

The worker validates against the latest admitted state under the SU admission gate. For a [Cell](./convent-db-cell-spec.md#4-write-admission), two conditional replacements expecting version 7 cannot both succeed, even if ordinary reads still return 7.

CREATE and DELETE also update the catalog. Serialize the affected [catalog page images](./convent-db-catalog-spec.md#4-wal-participation) against the latest admitted catalog state. Two different SUIDs can share a page, so their individual handler queues alone cannot order those updates.

The SU worker calls the WAL directly with the SUID and a pure content builder. There is no separate admission worker or file I/O on this path. Follow [WAL §2.6](./convent-db-wal-implementation-spec.md#26-atomic-wal-admission). Complete the immutable record, including its checksum, before publishing its reference. In Haskell, force the work needed to produce those bytes before publication.

### 4.1. From preparation to handoff

The handler supplies the change-specific logic. The scheduler owns the following sequence for every write.

```haskell
data PreparedChange a = PreparedChange
    { target      :: SUID
    , build       :: WSID -> ByteString
    , onSubmitted :: WSID -> STM ()
    , apply       :: WSID -> IO (AppliedChange a)
    }

data AppliedChange a = AppliedChange
    { result      :: a
    , install     :: STM ()
    , persistence :: [PersistenceJob]
    }
```

1. **Prepare.** Claim the handler turn, validate the request and prepare the pure builder. Resolve ordinary rejections before admission. On a capacity wait, release any target reservation and revalidate on resumption.
2. **Submit.** Commit WAL admission with only the small `onSubmitted` action required at that instant. Usually this is `pure ()`. DELETE closes the target gate here. Rejection leaves the gate and admitted state unchanged.
3. **Apply.** Keep the turn. On the same worker, use the assigned WSID to construct the immutable state and file jobs outside the WAL transaction. Do no file I/O. In a short local STM transaction install the guarded state, register ordered persistence obligations, fill the reply and release the turn. The next writer sees the installed head even if WAL synchronization is outstanding.
4. **Wait and persist independently.** The caller follows §5. A file job becomes runnable when `D >= wsid` and its ordering dependencies permit it. Check eligibility when registering work and on frontier or dependency advancement. Couple the check and registration in STM so a wakeup cannot be lost. Park pending jobs without occupying a worker.

The service owns the handoff even if the caller disconnects. Protect it against asynchronous exceptions. After submission, failure cannot become a rejection or an invitation to resubmit. Stop dependent work on failure. Loss of admitted catalog state ends this database execution and requires recovery.

### 4.2. What the WSID guards

Acquire the gate, the immutable state reference and `D` in one STM snapshot. A reader can use an installed change at `w` as soon as `D >= w` and its predecessors are available. If durability wins the race, installation makes the change available immediately. No second publication worker is needed.

For example, with Cell replacements at 41 and 44 and `D = 42`, reads see the pair from 41 while validation uses 44. Retain the readable pair and pending pairs until superseded, preserving any protected snapshots. A single latest pair would lose the value needed at 42.

### 4.3. Catalog state and reads

Keep one resident handler on the shared scheduler. The catalog has no SUID of its own. Its WAL submissions target the affected SU. Keep the following in the admitted catalog root.

- Immutable 4 KiB pages holding the latest admitted descriptors.
- A SUID index pointing to page and slot for both active entries and retained tombstones.
- Free-slot bookkeeping and separately tracked tombstones eligible for reuse.

Keep the live handler registry separate so cold units need no handler. A catalog reader captures the root and frontier together. One descriptor per occupied slot suffices because the tombstone retains the creation and deletion WSIDs. Skip free slots and creations newer than the captured frontier. Project a pending deletion as ACTIVE without exposing its deletion WSID until DELETE is WAL-durable and preceding unit changes are read-available. Enumerate in SUID order. Ordinary access also checks the immediate DELETE gate. Keep old roots alive for protected readers and retain each exact page image for its file job.

### 4.4. CREATE and DELETE

**CREATE.** Resolve the storage type and version. Delegate validation of the single opaque creation payload to that type. Select a fresh SUID and an available slot before growing the file. The catalog builder produces `CatalogCreate` with the assigned `creation_wsid`, checksummed full descriptor page, any required META image and the type's creation bytes.

After admission, instantiate the initial handler in memory. Install the descriptor, index, slot changes and handler registration together. Pin the handler through setup. Register two obligations under the same WSID.

- The catalog file worker writes the exact admitted images in order and synchronizes each catalog change separately.
- The unit file worker creates and synchronizes the unit files and required directory changes ahead of later writes to that unit.

Both obligations must complete before reporting CREATE read durability. A later update to another slot on the same page must build on this admitted image even while the first write is pending.

**DELETE.** Coordinate with the target through completion of its preceding admission turn. If busy, park the request and reschedule it when ready. Build `CatalogDelete` with a full page containing the retained tombstone. Close the gate at successful submission. New lookups fail immediately and existing handles cannot start new operations. Apply the tombstone to the catalog root and schedule its page write. Read durability requires the synchronized tombstone and read durability of earlier changes for this SUID.

Once the tombstone is durable and persisted reclamation `P >= deletion_wsid`, obtain exclusive access and invoke type-specific removal. Make removal and directory changes durable before marking the slot reusable. A later CREATE can claim it directly.

### 4.5. Storage type responsibilities

The catalog owns both lifecycle envelopes. Each type interprets its own CREATE bytes, constructs its handler and setup work, implements data changes, opens existing units and removes their files. The scheduler needs no common configuration or initializer format.

- **Cell** starts with version 0 and the supplied bytes. The initial bytes are simply its first value. Each replacement installs the resulting version and payload together under the assigned WSID.
- **Sequence** starts empty with head 0. An append guards the new readable head and associated data together. Its persistence work covers both data and index.

## 5. Wait across transaction boundaries

Use a fresh `TMVar` for each admission reply. The following caller path shows the success and ordinary rejection cases.

```haskell
awaitDurability :: WAL -> WSID -> STM ()
awaitDurability wal target = do
    d <- durableThrough wal
    check (d >= target)

writeAndWait handler wal request = do
    reply <- newEmptyTMVarIO
    atomically (enqueue handler request reply)
    result <- atomically (takeTMVar reply)
    case result of
        Left reason -> pure (Left reason)
        Right wsid  -> do
            atomically (awaitDurability wal wsid)
            pure (Right wsid)
```

`durableThrough` reads the WAL durability frontier `D` from a `TVar`. Here `check True` succeeds immediately and `check False` calls `retry` on the **entire enclosing transaction**. The calling thread can sleep until a variable read by the transaction changes. For target 42, `D = 38` and `D = 40` both require waiting. `D = 45` suffices, even if that advance happened before the caller started waiting.

Commit enqueueing before waiting for a reply. Commit admission before waiting for durability. Combining either producer action with its dependent wait in one `atomically` block would roll back the work needed to satisfy the wait.

The successful reply confirms local installation. Once the durability wait returns, a subsequent read can see this change or a later one, subject to the DELETE gate. SU read durability comes later and enables reclamation.

## 6. Move admitted work to durable storage

| Role | Responsibility |
|---|---|
| WAL dispatcher | Walk staged entries in order, form bounded batches, assign file ranges and handle rollover. Dispatch advances a cursor and leaves the slots in place. |
| File executors | Write the assigned bytes and synchronize files. Retain buffers until their I/O completes. |
| WAL completion worker | Process completions in dispatch order. Advance `D` only through the durable prefix. One frontier update can satisfy many callers. |
| SU and catalog persistence | Use a separate file pool for eligible jobs. Preserve unit and shared catalog file order. Report read durability through a WSID for that SUID once all dependencies are durable. |
| Reclamation and metadata | Mark coverage by SUID. The contiguous covered prefix `Q` bounds runtime reclamation `R`. The metadata writer persists a captured `R` before publishing it as `P`. |
| Maintenance | Replenish reserve blocks and manage WAL file provisioning and retirement. |

Keep one dispatcher and one completion worker. Logical file executors need no dedicated OS thread. See [WAL §4](./convent-db-wal-implementation-spec.md#4-writing-synchronization-and-rollover), [WAL §6](./convent-db-wal-implementation-spec.md#6-su-durability-and-reclamation-progress), [Cell §5](./convent-db-cell-spec.md#5-application-visibility-and-read-durability) and [Metadata §4](./convent-db-metadata-spec.md#4-runtime-persistence).

### 6.1. Permanent WAL workers and file executors

For the WAL write path and file maintenance, `newWAL` supplies five permanent workers to the supervisor in §2. The dispatcher and completion worker above run alongside two file I/O workers and one file maintenance worker. The two I/O workers share a `TQueue Assignment`. One can finish syncing a file while the other starts writing its successor.

`ConventDB.WAL.FilePool` tracks physical files in index order. `ConventDB.WAL.FileExecutor` represents **one writable use of one file**. An I/O worker serves many executors over its lifetime, one at a time. Rolling over creates a fresh executor and leaves the worker count unchanged.

### 6.2. Obtain the current executor

```haskell
data FileState
    = Prepared
    | Active FileExecutor
    | Sealing FileExecutor
    | Sealed
    | Retiring

data WALFile = WALFile
    { index       :: FileIndex
    , state       :: TVar FileState
    , progress    :: TVar FileProgress
    , readerCount :: TVar Int
    }

data WriteFile = WriteFile
    { walFile      :: WALFile
    , fileExecutor :: FileExecutor
    , nextOffset   :: Offset
    }

activateNext :: FilePool -> WSID -> IO WriteFile
```

The dispatcher holds the current `WriteFile` directly. At most one file accepts appends. Its `fileExecutor` is the same handle held in `Active`. Older files may still be sealing. `FileProgress` keeps header and EOF status, WSID bounds, outstanding byte ranges and the separate written and durable positions defined in [WAL §4.1](./convent-db-wal-implementation-spec.md#41-workers-buffer-ownership-and-file-progress).

After [recovery](./convent-db-wal-implementation-spec.md#84-recovered-state-and-startup-completion-barrier), attach a fresh executor to a surviving unsealed tail at the validated append offset. Preserve its header. If there is no writable tail, follow [WAL §8.6](./convent-db-wal-implementation-spec.md#86-restart-file-index-selection) to select the next file.

For a new file, `activateNext` takes the next prepared file, assigns its header using the preceding file's last WSID and sets the first record offset just past the header. Use `previous_last_wsid = 0` only at the start of WAL history. The header and first records can share a sync.

In either case, use a single STM transaction to create the executor, publish `Active` and enqueue one `Assignment` containing the file path and the executor's private state. A worker claims the assignment, opens the file through `ConventDB.FS` and retains exclusive write ownership through close. If both workers are busy, the assignment waits. For a new file, queue the header before or together with the first records. Ordinary batches use the dispatcher's existing handle without a pool lookup.

### 6.3. Submit bytes and finish an assignment

```haskell
data FileExecutor = FileExecutor
    { submitWrite :: Offset -> ByteString -> STM (TVar WriteProgress)
    , finish      :: STM ()
    , awaitClosed :: STM (Either FSException ())
    }

data Assignment = Assignment Path ExecutorState
data WriteJob = WriteJob Offset ByteString (TVar WriteProgress)
data WriteProgress = Queued | Written | Synced | WriteFailed FSException

data ExecutorState = ExecutorState
    { jobs      :: TBQueue WriteJob
    , finishing :: TVar Bool
    , closed    :: TMVar (Either FSException ())
    }

nextJob :: ExecutorState -> STM (Maybe WriteJob)
nextJob s =
    (Just <$> readTBQueue (jobs s))
    `orElse` do
        readTVar (finishing s) >>= check
        pure Nothing
```

The dispatcher uses `submitWrite` to enqueue a job and obtain its progress variable, initially `Queued`. Commit submission and registration in the ordered completion queue together. Keep the WAL's global in-flight batch limit independent of the per-executor queue bound. Only the WAL interprets records, WSIDs and seals.

The assigned worker processes jobs in FIFO order. Run `writeAt` and `syncFile` outside STM. Publish `Written` after the complete transfer and `Synced` after synchronization. Retain the immutable buffer through I/O. The completion worker processes results in dispatch order and advances `D` only through the durable prefix.

`finish` sets `finishing` and returns immediately. Check the flag in the submission transaction. A submission after `finish` is a programming error and must fail promptly. On the normal path, `nextJob` takes queued jobs first, then returns `Nothing` once the queue is empty and finishing is set. The worker closes the descriptor once and publishes the result in `closed`. After a successful close, it takes another assignment. `awaitClosed` reads that result with `readTMVar`.

On a job's I/O failure, publish `WriteFailed` and alert the supervisor. Propagate open and close errors as well. Make blocking waits observe service failure so even a caller waiting on a job that never ran can exit. Retain resources until safe to release. Apply [Core §2.5](./convent-db-core-spec.md#25-required-persistence-failures) to failed or uncertain required persistence.

### 6.4. Roll over without waiting for close

Suppose file 42 reaches the [soft size target](./convent-db-wal-implementation-spec.md#43-rollover-and-successor-provisioning) on WSID 900.

1. Keep the record whole and append the file's EOF seal to the final bytes. In one STM commit, submit the bytes, register their completion, record the seal WSID, call `finish`, change 42 to `Sealing` and signal maintenance to check the reserve.
2. When more records need dispatch, activate 43 with `previous_last_wsid = 900`. Wait for a successor only **after** committing step 1. Otherwise an STM retry could undo the signal that lets 42 finish.
3. If 43 syncs first, hold its completion behind 42. Publish durability into 43 only once the preceding prefix including 42's seal, the required filenames, 43's header and the covered records are durable.
4. The pool keeps 42 in `Sealing` until it observes both a durable seal and a successful close, in either order. Then it marks 42 `Sealed` and drops the executor reference. It retains the file and its range metadata for readers.

For graceful shutdown, finish the current executor after its last required submission, even if the file remains unsealed. Keep the workers available until assignments drain and descriptors close. Closing a descriptor never creates an EOF seal.

### 6.5. Maintain the file pool

Start with a configurable reserve of **one prepared file**. A prepared file has neither an executor nor a valid header. For the PoC, create an empty file with a durable name. Installing a header must never expose stale records.

The maintenance worker serializes preparation and retirement. Recheck the reserve at sealing and after consuming a prepared file. If the required successor is missing, commit the request before waiting. Join preparation already in progress. A zero reserve still permits on-demand creation. A blocked retirement cannot prevent creation of a fresh successor.

Readers acquire protection in STM before opening an independent read-only handle. Coordinate that acquisition with reclamation and retirement. Read only through completed writes, then release protection after closing the handle. See [WAL §5](./convent-db-wal-implementation-spec.md#5-status-and-suid-range-retrieval).

Recheck the oldest retained file when `Q` or `P` advances, a seal becomes durable, the writer closes or a blocking reader releases it. For normal retirement require `Sealed`, `lastWSID < Q`, `lastWSID <= P`, preserved WSID history and exclusive access. Check that `readerCount` is zero and verify the other conditions in the same STM transaction that marks the file `Retiring` to exclude new readers. Never bypass a blocked older file.

Below the reserve target, recycle the file under a fresh consecutive index. Otherwise delete it. Complete each operation before starting the next. For recycling, durably rename to a temporary name, truncate and sync the file, then durably rename it to its new name before publishing `Prepared`. Follow [WAL §7](./convent-db-wal-implementation-spec.md#7-physical-file-lifecycle) and [Linux I/O §4.5](./convent-db-linux-io.md#45-remove-or-recycle-files).

## 7. Concurrency checks for the PoC

- Pause after WAL submission and advance `D` first. Verify the caller receives no success until installation, then reads the change without another frontier advance. Repeat with installation first and confirm reads retain the preceding value until durability.
- Pause DELETE between submission and installation. Check the gate on an existing handle and a queued write. Verify a protected earlier read can finish.
- With one worker and WAL synchronization paused, admit another eligible write while the first caller waits. Resume synchronization and verify both waits complete at the right frontier.
- Race enqueueing with a worker finishing its last request. Verify the handler has exactly one runnable token when work remains and no concurrent admissions.
- Replenish staging as a handler parks. Verify the head is neither lost nor admitted twice. If DELETE has intervened, verify the cutoff is honored.
- Race first lookup with another open, then race idle eviction with a protected read. Verify a single live handler and a coherent snapshot.
- Complete a later WAL batch first. Verify `D` remains behind the earlier incomplete batch. Delay SU persistence separately and verify WAL waiters can still finish.
- Race `finish` against submission with a full queue. Every accepted job must complete before successful close. A later submission must fail without waiting. Reuse the worker with a fresh executor and verify the old handle cannot submit to it.
- Delay file 42's final sync while 43 completes. Verify `D` cannot cross the boundary early. With both workers busy, verify a third assignment proceeds after either worker becomes free.
- Set the reserve to zero and hold a reader on the oldest eligible file. Verify on-demand successor creation proceeds while retirement waits. Release the reader and check oldest-first cleanup.
- Inject a failed sync with later jobs queued. Verify that waiters observe failure, no failed range advances `D` and the supervisor terminates the execution.
