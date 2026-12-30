# Convent-DB Linux I/O implementation guide

## Last update

`2026-12-14T23:40:57+01:00`

## 1. Scope and compatibility

This guide describes a common way to implement Convent-DB on 64-bit Linux with local, regular files. It assumes a filesystem and storage stack that honor file and directory synchronization and same-directory atomic rename. Network filesystems need separate qualification.

Use buffered positional I/O through the kernel page cache, explicit synchronization and a persistent lock file. Start with one operation at a time per file. Independent files can make progress concurrently. No direct I/O, memory mapping or asynchronous kernel interface is needed.

The linked specifications define the required behavior and byte layouts. The Linux procedures below are implementation guidance. Two choices affect interoperability directly. Every opener must participate in the same lock protocol, and every writer must leave recoverable bytes and filenames in the order the next opener expects. Languages can differ in scheduling, allocation and library choice.

| Implementation | Support for this mechanism | Main integration work |
|---|---|---|
| [Haskell](#51-haskell) | Yes, with `unix`, `bytestring` and local bindings | Implement the `ConventDB.FS` record with positional transfers, explicit synchronization and `flock`. |
| Rust | Yes, with the standard library from Rust 1.89 on Linux | Verify the standard lock mapping or request `flock` explicitly through `rustix`. |
| Go | Yes, with `os` and `golang.org/x/sys/unix` | Hold the file open and take the lock through its raw connection. |
| CHICKEN Scheme 6 | Yes, with a small C interface | Bind positional transfers and synchronization. A blocking call can stall all Scheme threads. |

The table assesses API support. Run the tests in §6 before claiming interoperability between two implementations.

## 2. Establish ownership before inspecting the database

Follow [Core §§2.3–2.4](./convent-db-core-spec.md#23-database-directory-ownership). Only creation may make a missing database root.

1. Open `db.lock` with `O_RDWR | O_CREAT | O_CLOEXEC`, for example with mode `0600` for a new file. Leave its contents intact. Do this before listing the directory or reading any other database file.
2. Call [flock(2)][flock] with `LOCK_EX | LOCK_NB`. Retry an interrupted attempt. On `EWOULDBLOCK`, close the contender's descriptor and return `DatabaseInUse`. Report other errors as lock failures. Never continue unlocked.
3. After success, truncate the lock file and write the owner's PID. A stale PID has no effect on ownership. Now inspect the directory and apply Core's creation or opening rules.
4. Keep that open file description alive through recovery, service and shutdown. Drain all database work before closing it. Never unlink or replace `db.lock`.

A separate open of the same inode competes even within one process. A duplicated or fork-inherited descriptor shares the existing lock and can prolong it. Set close-on-exec at open time and prevent child processes from retaining the descriptor. Keep a strong reference in runtimes with finalizers.

On local Linux, `fcntl` record locks, including open-file-description locks, are independent of `flock`. A byte-range lock covering the entire file can succeed while the database is already owned. This is the reason to check the actual system call behind a library's “exclusive lock”.

## 3. File operations

### 3.1. Transfer bytes at explicit offsets

Use [open(2)][open] without `O_APPEND` or implicit truncation. Even for a logical append, the writer owns a known next offset. On Linux, [pwrite(2)][pread] on an append-mode descriptor writes at the end of the file regardless of the supplied offset. Use exclusive creation for fresh temporary files. Open existing required files without creating substitutes during inspection.

The core transfer and synchronization operations have the following completion conditions.

| Operation | Completion condition |
|---|---|
| Read at an offset | Return the bytes obtained and distinguish end of file from an I/O failure. For fixed-size objects, report an incomplete object at early EOF. |
| Write all at an offset | Every requested byte has transferred at its assigned position. The result says nothing yet about crash durability. |
| Set length | [ftruncate(2)][truncate] has established the requested length. Synchronize before relying on that length after restart. |
| Synchronize | [fsync(2)][fsync] succeeded on the file or on the directory whose entries changed. |

Check offsets, counts and their sum before narrowing to the signed 64-bit file range. Split large requests into chunks no larger than Linux's [single-transfer limit][write] of `0x7ffff000` bytes. A positive short count advances both the buffer position and file offset. Retry `EINTR` with no reported progress at the same position. Zero on a nonempty read means EOF. Zero on a nonempty write is a failure. Preserve errors returned alongside positive byte counts.

The format reader decides whether incomplete bytes constitute an interrupted tail or a fatal validation failure. An I/O error cannot establish the end of valid WAL history.

### 3.2. Make bytes and names durable

Synchronizing a file covers its contents and required metadata. Synchronizing its parent covers the directory entry. Open a directory with `O_RDONLY | O_DIRECTORY | O_CLOEXEC` and call `fsync` on that descriptor. A language-level flush only drains runtime buffers. A successful [rename(2)][rename] switches the visible name atomically, but requires directory synchronization for crash persistence.

For replacement, write a fresh file in the same directory, synchronize it, rename it over the destination, then synchronize the directory. Resume writes on the replacement descriptor or reopen the canonical path. **A descriptor opened before replacement still addresses the old inode.** A write and a successful sync through it can leave the new file completely unchanged.

### 3.3. Own work through completion

The executor retains its descriptor and an immutable write buffer until the transfer finishes. Serialize writes, truncation, synchronization and replacement for a file. Drain pending work before retiring or reusing its descriptor. Coordinate disposal with readers. A caller that stops waiting cannot release a buffer, close a live descriptor or abandon an admitted change.

Apply [Core §2.5](./convent-db-core-spec.md#25-required-persistence-failures) if required persistence fails or the result is uncertain. Stop the execution without advancing the affected durability frontier or converting admission into rejection. This includes failed directory synchronization and exhausted space. Where possible, record the operation, file, range and OS error. Check explicit close errors where available. Never retry a failed [close(2)][close] blindly on Linux because the descriptor number may have been reused.

## 4. Where synchronization belongs

### 4.1. Publish a new database

Under the lock, initialize the catalog, WAL state and zero reclamation frontier. Synchronize files and the directories needed to reach them, working outward through the database root and its parent if the root is new. Only then write and synchronize the temporary bootstrap file, rename it to `bootstrap.dat` and synchronize the root before returning success. Preserve an incomplete nonempty directory as required by Core. See [Metadata §2](./convent-db-metadata-spec.md#2-creating-and-opening-a-database).

### 4.2. Write the WAL and publish its durable prefix

The [WAL dispatcher](./convent-db-wal-implementation-spec.md#41-workers-buffer-ownership-and-file-progress) assigns ranges and transfers buffers to file executors. Each executor handles offsets, bytes and synchronization. The completion worker processes results in dispatch order.

Write the assigned header, batches and EOF seal as applicable. A header can share a file sync with the first records. Ensure the filename is durable before publishing coverage for that file. Advance the durable WSID `D` only through a contiguous prefix with all required bytes, names and boundary seals durable. For example, if the successor sync finishes before the predecessor's seal, hold the successor's completion until the seal is durable.

### 4.3. Persist the state described by durable WAL

Wait for WAL durability before issuing the corresponding backing writes. With buffered I/O, the kernel can persist dirty pages before the application calls `fsync`. Delaying only the backing file's sync would leave a window for data to reach disk ahead of its WAL record.

| Target | Linux procedure |
|---|---|
| [Catalog](./convent-db-catalog-spec.md) | In lifecycle WSID order, write each CREATE or DELETE descriptor page to `catalog/catalog.dat` at `page_id × 4096`. For a growing CREATE, also write its META page at offset zero. Synchronize once for that record before starting the next. Use the exact full pages in the record. |
| [Cell](./convent-db-cell-spec.md) | Write the complete resulting image at offset zero in `su/<suid>/state.dat`, set length to `68 + payload_bytes`, then synchronize. Shrinking to an empty value leaves exactly 68 bytes. On creation also persist the file entry, unit directory entry and any newly created ancestors. |
| [Sequence](./convent-db-sequence-spec.md) | Synchronize all required data and sparse-index changes before allowing checkpoint progress to cover them. The Sequence specification leaves the checkpoint representation and recovery details open. |

Catalog synchronization covers only the catalog part of a lifecycle change. Report read durability only after all applicable unit obligations are met.

### 4.4. Persist reclamation and compact the file

Follow [Metadata §§3–6](./convent-db-metadata-spec.md#3-reclamation-file). Runtime reclamation `R` may advance while a write is in flight. If the captured `R` exceeds persisted reclamation `P`, append one 12-byte chained entry at the validated end of `reclamation.dat`. Synchronize it and publish only the captured value as `P`.

Exclude appends during compaction. Replace the file as in §3.2 with a 20-byte header based on `P`. Switch descriptors, reset the next offset to 20 and chain the next entry from the new header checksum. Compaction leaves `P` unchanged. The proof of concept assumes an interrupted append preserves the preceding synchronized prefix.

### 4.5. Remove or recycle files

**WAL retirement.** Apply [WAL §§7.4–7.8](./convent-db-wal-implementation-spec.md#74-normal-retirement-gate-and-reserve-policy). During normal operation require a durable seal, persisted coverage, preserved WSID history and exclusive access after readers drain. For a nonempty file its highest WSID must be strictly below the eligible frontier `Q` and covered by `P`. Finish one retirement before starting the next, oldest first. Follow the prepared-file reserve policy.

- **Delete.** Unlink the old file and synchronize the WAL directory.
- **Recycle.** Rename the old file to a distinct temporary name in the WAL directory. **Synchronize the directory before clearing the file.** A simple preparation procedure truncates to zero and synchronizes the file. Rename it to its unused target name and synchronize the directory. Install the new header on activation under §4.2. A crash must never expose cleared contents under a required old name or stale records under a new header.

**Cell removal.** DELETE admission blocks new access immediately. Physical cleanup waits for a durable tombstone, `P >= deletion_wsid` and exclusive access. Unlink `state.dat`, synchronize the unit directory, remove that directory and synchronize `su/`. If interrupted, retry for the same identity and finish outstanding directory synchronization even when an entry is already absent. Only then can a later CREATE reuse the slot.

### 4.6. Restart after interruption

Keep ownership throughout [WAL §8](./convent-db-wal-implementation-spec.md#8-startup-recovery). Check supported versions, discover the physical WAL sequence before filtering by validated `P`, preserve the recovered last WSID and append position and validate operation tags in the replay span before cleanup. Exclude recycling temporaries from discovery and purge them during startup. Truncate any rejected reclamation suffix and synchronize the validated prefix before using it for disposal.

1. Durably remove rejected WAL successors from highest index down. Synchronize the directory after each removal.
2. Truncate the last discovered file at its validated structural end if needed, then synchronize it.
3. Only then retire excluded prefix files, oldest first. Preserve every file needed for replay.

This order survives a second crash. Removing the earlier file first could make a previously rejected successor appear to start a valid history. Dispatch the captured span `(P, D]` in increasing WSID order, including updates targeting retained tombstones. Wait for all affected state to be read-durable, then advance runtime reclamation and force persisted reclamation through `D` if needed before opening for ordinary access.

## 5. Language bindings

### 5.1. Haskell

#### 5.1.1. The ConventDB.FS interface

The Haskell proof of concept passes an `FS f` record to the components that need filesystem access. Every operation returns an `IO` action. The type parameter `f` is the backend's opaque open file handle. The record captures the database root and any backend state. A worker receives the record and uses handles opened through that instance.

`ConventDB.FS` defines the record, paths, errors and shared helpers. Only the code that starts the database needs to select a backend. The WAL, catalog and storage units use the same operations. They retain responsibility for encoding, ordering, recovery and deciding when work is durable. A test backend can supply the same record and expose separate controls to its test harness.

The proposed API below uses strict `ByteString` values. `Path` is relative to the database root. `FileName` is a single component. Use `root`, `fileName`, `(</>)` and `parent` to construct and inspect paths. Reject absolute paths, embedded separators in a component, NUL and the components `.` and `..`.

```haskell
newtype Offset = Offset Word64
newtype Size   = Size Word64

data OpenMode = ReadOnly | ReadWrite | CreateNew | OpenOrCreate

data FS f = FS
    { openFile        :: Path -> OpenMode -> IO f
    , closeFile       :: f -> IO ()
    , lockExclusive   :: f -> IO ()

    , readAt          :: f -> Offset -> Int -> IO ByteString
    , writeAt         :: f -> Offset -> ByteString -> IO ()
    , getFileSize     :: f -> IO Size
    , setFileSize     :: f -> Size -> IO ()
    , syncFile        :: f -> IO ()

    , renameFile      :: Path -> Path -> IO ()
    , replaceFile     :: Path -> Path -> IO ()
    , removeFile      :: Path -> IO ()

    , listDirectory   :: Path -> IO [FileName]
    , createDirectory :: Path -> IO ()
    , removeDirectory :: Path -> IO ()
    }
```

| Operation | Contract on success |
|---|---|
| `openFile` | `ReadOnly` and `ReadWrite` require an existing file. `CreateNew` creates a fresh read/write file exclusively. `OpenOrCreate` opens read/write and creates only if missing. All modes preserve existing contents. |
| `lockExclusive`, `closeFile` | Attempt an exclusive lock without waiting for another owner. Distinguish contention from other errors. Keep the lock until the owning handle closes. Close once, after all users finish. |
| `readAt` | Read at the given byte offset. A short result means EOF. A zero-byte request succeeds immediately. Reject negative counts and out-of-range requests. |
| `writeAt` | Write the entire buffer at the given byte offset. A failure can leave a written prefix. Neither transfer uses a shared cursor. |
| `getFileSize`, `setFileSize`, `syncFile` | Query or establish the logical length in bytes. A successful sync makes preceding writes and length changes durable. Closing alone supplies no such guarantee. |
| `renameFile`, `replaceFile` | Both take source then destination in the same directory. Rename requires an unused destination. Replacement atomically installs a prepared file over the target. Synchronize its contents first, then switch handles as in §3.2. |
| `listDirectory`, `createDirectory`, `removeDirectory`, `removeFile` | List immediate names in unspecified order, create one directory, remove one empty directory or unlink one file. WAL discovery sorts the indices itself. |

**Proposed policy for directory synchronization.** Keep directory synchronization inside the backend. A successful creation, rename, replacement or removal includes the required directory synchronization. File bytes still require `syncFile`. If synchronization fails after a name changes, report the failure even if the change is already visible. On a cleanup retry, synchronize the surviving parent even if the entry is already absent. Only then can the caller rely on its removal. This policy lets the caller start clearing a retired WAL file immediately after the first successful `renameFile` in §4.5.

Implement shared helpers once over the record. Use `bracket` to pair acquisition and release. `withExclusiveLock` opens with `OpenOrCreate`, closes on failed acquisition and holds the handle for the entire action. The database supplies the lock path and writes the PID only after acquisition.

```haskell
withFile          :: FS f -> Path -> OpenMode -> (f -> IO a) -> IO a
withExclusiveLock :: FS f -> Path -> (f -> IO a) -> IO a
readExactlyAt     :: FS f -> f -> Offset -> Int -> IO ByteString
readEntireFile    :: FS f -> Path -> IO ByteString
```

Use a typed `FSException` carrying the failing operation, path, error category and underlying diagnostic. Keep `NotFound`, `AlreadyExists`, `LockUnavailable`, `PermissionDenied`, `StorageExhausted`, `InvalidArgument`, `UnsupportedOperation` and other I/O failures distinguishable. `readExactlyAt` turns a short `readAt` result into `UnexpectedEOF`. Let the caller interpret failures in context. The database reports `DatabaseInUse` on lock contention and follows §3.3 on a failed required sync.

For example, after WAL durability, the Cell writer can persist an encoded image through an already open file. It supplies both the bytes and the required final length. A shorter value removes the old suffix.

```haskell
persistCellImage :: FS f -> f -> ByteString -> IO ()
persistCellImage fs file image = do
    writeAt fs file (Offset 0) image
    setFileSize fs file (Size (fromIntegral (BS.length image)))
    syncFile fs file
```

Here `BS` is the qualified import of `Data.ByteString`. The caller also accounts for the creation of any new names under §4.3.

#### 5.1.2. Linux implementation and dependencies

`ConventDB.FS.Linux` constructs the record and keeps the `LinuxFile` constructor private. The handle wraps a POSIX `Fd` and retains path information for diagnostics. Constructing the record can capture the root path without examining its contents. Apply §2 before directory enumeration or access to database state.

```haskell
newLinuxFS :: FilePath -> IO (FS LinuxFile)
```

| Library or module | Responsibility |
|---|---|
| `unix` | [System.Posix.IO][unixio] opens and closes descriptors. [System.Posix.Files][unixfiles] supplies `getFdStatus`, `fileSize`, `setFdSize`, `rename` and `removeLink`. [System.Posix.Directory][unixdir] manages directories and directory streams. [System.Posix.Unistd][unixsync] supplies `fileSynchronise`. |
| `bytestring` | [Data.ByteString][bytes] provides strict binary buffers. The caller supplies immutable write bytes and receives only the initialized bytes of a read. |
| `base` | `Control.Exception` provides resource bracketing and masking. The `Foreign` modules provide C types, pointers and buffer lifetime management. |
| `ConventDB.FS.Linux.FFI` | Local bindings for `pread`, `pwrite` and `flock`. Keep native constants, pointer conversions and syscall error handling private to the Linux implementation. |

**Opening and ownership.** Use `openFd` with `cloexec = True`, append and truncation disabled, `creat` only for the two creation modes and `exclusive = True` for `CreateNew`. Use the §2 protocol for `db.lock`. Obtain the owner PID through `System.Posix.Process.getProcessID` from `unix`. Mask asynchronous exceptions while transferring ownership of descriptors and buffers. Release acquired resources if setup fails.

**Positional transfers.** Follow the retry and chunking rules in §3.1 inside `readAt` and `writeAt`. Link with `-threaded` and use [safe foreign calls][ghcffi] for potentially blocking bindings. A simple implementation uses `useAsCStringLen` for a write and `packCStringLen` to copy the initialized part of a temporary read buffer. These copying helpers take explicit lengths, so embedded zero bytes survive. Keep pointers valid through completion and never retain them beyond the buffer's lifetime. Capture `errno` before another call can overwrite it.

**Durability and names.** Use `fileSynchronise` on the file descriptor for `syncFile`. Under the proposed policy, open the parent directory read-only using `bracket` with `directory = True` and `cloexec = True`, synchronize it after the mutation and close it. Include the root's parent when creating the root. Use `System.Posix.Files.rename` for replacement.

**Renaming without replacement.** Ordinary Linux rename can overwrite an existing destination. For a kernel-enforced no-overwrite operation, the proposed `renameFile` would need a further small binding to [renameat2 with RENAME_NOREPLACE][rename]. Report unsupported operation if that guarantee cannot be provided.

**Lock binding.** `System.Posix.IO.setLock` uses record locking. Use this C helper for the §2 protocol. It captures the OS error before control returns to the runtime. Only `EWOULDBLOCK` maps to `LockUnavailable`. CHICKEN can use the same source.

```c
#include <errno.h>
#include <sys/file.h>

int cv_try_owner(int fd)
{
    int rc;
    do {
        rc = flock(fd, LOCK_EX | LOCK_NB);
    } while (rc < 0 && errno == EINTR);
    return rc == 0 ? 0 : -errno;
}
```

#### 5.1.3. Simulated filesystem and fault injection

`ConventDB.FS.Simulated` gives the database an ordinary `FS SimFile` record. The test harness keeps the controls for injecting faults and restarting the database. The harness selects an `FS` call deterministically, for example the second `syncFile` on a given file. Each call is indivisible in the simulation. A helper such as `withFile` can issue several such calls.

```haskell
data CrashKind = ProcessCrash | PowerLoss

data Fault
    = Fail FSError
    | CrashBefore CrashKind
    | CrashAfter CrashKind
```

| Fault | Effect at the selected call |
|---|---|
| `Fail e` | Raise an `FSException` of category `e` without applying the operation. The caller follows its usual error handling. |
| `CrashBefore k` | End the execution before the operation takes effect. |
| `CrashAfter k` | Apply the successful operation, then end the execution before the caller receives its result. |

Keep a volatile image visible to the running database and a durable image for power-loss recovery. Writes and length changes update the volatile image. A successful `syncFile` copies that file’s current bytes and length into the durable image. Under the proposed directory policy in §5.1.1, a successful namespace change persists the affected names without flushing unrelated file data.

- `ProcessCrash` preserves both images. On restart, the volatile contents remain visible. Unsynchronized writes remain vulnerable to a later power loss.
- `PowerLoss` replaces the volatile image with the durable image.

Both crashes discard open handles and release locks. Restart through normal database opening. Cleanup from the interrupted execution must have no further effect on the simulated filesystem.

For example, after a write to an existing file, `CrashBefore PowerLoss` on its next `syncFile` restores the previously synchronized bytes. `CrashAfter PowerLoss` on that same call preserves the new bytes even though the caller never observed success.

The proof of concept omits individual syscalls, torn writes, partial persistence and randomized fault selection. Exercise faults inside a backend operation separately in the Linux tests described in §6.

### 5.2. Rust

Open the lock with `OpenOptions::new().read(true).write(true).create(true)`. [File::try_lock][rustfile] currently uses the required Linux operation. Match `TryLockError::WouldBlock` for contention. The standard library reserves the right to change the underlying primitive. To request it directly, use `rustix::fs::flock` with [FlockOperation::NonBlockingLockExclusive][rustix] and the `fs` feature.

Use Unix [FileExt][rustext] methods `read_at` for scanning, `read_exact_at` for fixed-size input and `write_all_at` for complete transfers. Use `File::set_len`, `File::sync_all`, `std::fs::rename` and `File::open(parent)?.sync_all()?` for directory persistence. Keep the owning `File` alive until shutdown completes.

### 5.3. Go

Use [os.OpenFile][goos] with `os.O_RDWR | os.O_CREATE` for the lock. Obtain `File.SyscallConn()` and invoke [unix.Flock][goflock] with `unix.LOCK_EX | unix.LOCK_NB` inside [RawConn.Control][goraw]. Capture the syscall error inside the callback and check the error returned by `Control` as well. Keep the `*os.File`, never the callback's raw descriptor. `FcntlFlock` selects the wrong lock family.

Use `ReadAt`, `WriteAt`, `Truncate`, `Sync` and `os.Rename`. Open the parent with `os.Open` and call `Sync` on it. Inspect the returned count before interpreting a read error. A short `ReadAt` can deliver data together with `io.EOF`.

### 5.4. CHICKEN Scheme 6

The [POSIX module][cposix] exposes descriptors, truncation and a nonblocking `file-lock`. Its documented boolean result does not identify the reason a request failed. Use the helper above to distinguish contention from other errors. The module does not document positional transfers or an explicit directory sync. The `open/fsync` flag cannot express the directory barriers in §4.

Bind `pread`, `pwrite`, `fsync` and any missing open flags through compiled [foreign-lambda][cffi] wrappers. Pass a [nonnull-bytevector][ctypes] with checked buffer offset and count, plus an `integer64` file offset. Return the transferred count or negative captured errno. Pass the length explicitly so embedded zero bytes survive. Keep pointers inside the synchronous call and avoid callbacks into Scheme while using them.

The practical limitation is [SRFI-18 scheduling][csrfi]. A synchronous disk operation can suspend every Scheme thread, including unrelated readers and timers. A serialized prototype can tolerate this if latency permits. If requests must progress during a slow sync, use a native worker with independently owned buffers and a completion channel. Never retain a pointer into the Scheme heap for that worker.

## 6. Acceptance tests for each implementation

| Exercise | Expected observation |
|---|---|
| Start each language as owner against every contender, including itself. Repeat with independent opens in one process. | The contender returns promptly with `DatabaseInUse` and preserves the PID. After owner death with no inherited handles, the same file can be locked again. |
| Inject short transfers, interruptions, EOF, no-progress writes, lack of space and file or directory sync failures. | No skipped or duplicated bytes. A read error never masquerades as EOF. No false durability publication. |
| Write above 4 GiB in a sparse test file, shrink a maximum Cell to empty, compact reclamation and append again. | Offsets remain exact, Cell length is 68 and the new reclamation file contains the appended entry at offset 20. |
| Delay a predecessor seal and interrupt recycling, replacement and startup cleanup at each persistence boundary. Restart twice. | No durability gap, resurrected records, lost required history or premature access. |
| Create with one implementation, recover with another, modify and reopen with the first. | Both agree on bytes, checksums, visible values, deleted identities and recovered frontiers. |

A process kill tests ownership release and restart logic. It leaves the kernel page cache intact. Test persistence ordering separately with a crashable filesystem or VM that can discard unsynchronized writes.

[flock]: https://man7.org/linux/man-pages/man2/flock.2.html
[open]: https://man7.org/linux/man-pages/man2/open.2.html
[pread]: https://man7.org/linux/man-pages/man2/pread.2.html
[write]: https://man7.org/linux/man-pages/man2/write.2.html
[truncate]: https://man7.org/linux/man-pages/man2/ftruncate.2.html
[fsync]: https://man7.org/linux/man-pages/man2/fsync.2.html
[rename]: https://man7.org/linux/man-pages/man2/rename.2.html
[close]: https://man7.org/linux/man-pages/man2/close.2.html
[unixio]: https://hackage-content.haskell.org/package/unix-2.8.8.0/docs/System-Posix-IO.html
[unixsync]: https://hackage-content.haskell.org/package/unix-2.8.8.0/docs/System-Posix-Unistd.html
[unixfiles]: https://hackage-content.haskell.org/package/unix-2.8.8.0/docs/System-Posix-Files.html
[unixdir]: https://hackage-content.haskell.org/package/unix-2.8.8.0/docs/System-Posix-Directory.html
[bytes]: https://hackage-content.haskell.org/package/bytestring-0.12.2.0/docs/Data-ByteString.html
[ghcffi]: https://downloads.haskell.org/ghc/latest/docs/users_guide/exts/ffi.html
[rustfile]: https://doc.rust-lang.org/std/fs/struct.File.html#method.try_lock
[rustext]: https://doc.rust-lang.org/std/os/unix/fs/trait.FileExt.html
[rustix]: https://docs.rs/rustix/latest/rustix/fs/enum.FlockOperation.html
[goos]: https://pkg.go.dev/os
[goflock]: https://pkg.go.dev/golang.org/x/sys/unix#Flock
[goraw]: https://pkg.go.dev/syscall#RawConn
[cposix]: https://wiki.call-cc.org/man/6/Module%20%28chicken%20file%20posix%29
[cffi]: https://wiki.call-cc.org/man/6/Module%20%28chicken%20foreign%29
[ctypes]: https://wiki.call-cc.org/man/6/Foreign%20type%20specifiers
[csrfi]: https://wiki.call-cc.org/eggref/6/srfi-18
