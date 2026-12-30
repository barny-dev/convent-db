# convent-db Cell Storage Specification

## Last update

`2026-12-28T22:21:14+01:00`

## 1. Logical model

A **Cell** stores a single opaque byte string. Reads return the complete value and its version together. Writes replace the whole value. The caller can require a matching version or explicitly request an unconditional overwrite.

The [catalog](./convent-db-catalog-spec.md#31-storage-types) assigns Cell `type_id = 1`. Its initial `type_version = 1` defines the following contract.

- The payload is 0 through 65,536 bytes (64 KiB), inclusive.
- `payload_version` is an unsigned 64-bit counter starting at zero. Every admitted replacement increments it once, even when the new bytes are identical. It never wraps.
- Both write modes share the same admission order, state file and WAL representation. Only the conditional write compares an expected version.
- Creation and deletion are catalog operations on the Cell's SUID.

The type version determines the bound, physical format, CREATE payload encoding and DATA body encoding. A future type version may change the bound. The payload version belongs to the logical value and is independent of the type version and the database-wide WSID. The [Core lifecycle](./convent-db-core-spec.md#3-ordinary-change-lifecycle-and-confirmations) governs both write modes.

## 2. Internal operations and observable behavior

The outcomes below are required. The signatures, reference types, receipts and error names are illustrative.

```text
read(handle) -> Snapshot(payload_version, payload) | UnitDeleted | Unavailable
write(handle, expected_version, replacement) -> WriteResult
overwrite(handle, replacement) -> WriteResult

WriteResult = Rejected(reason) | Admitted(wsid, payload_version, receipt)
```

`write` rejects a mismatch with the latest admitted version. `overwrite` skips that comparison. An overwrite can replace a concurrent change the caller has never read. The caller must explicitly select this behavior. An omitted or incorrect version on a conditional write must never silently select overwrite.

When provided, a handle is bound to database execution, SUID, creation WSID and type. Incorrect/stale handles fail before data admission. The read result owns its bytes or holds an equivalent lifetime-protected immutable snapshot; the API must not expose a mutable pointer into a writer's buffer.

A read returns one coherent snapshot. It can return an earlier readable pair while newer admissions are pending. It never combines a version from one state with bytes from another. During reconstruction a read requires a complete prior readable state and an open lifecycle gate. Section 8.2 defines the deletion cutoff.

An admitted update must identify the assigned WSID and new payload version and allow the caller to observe WAL durability, read availability and read durability. Waiting for read availability permits a following read to see that state or a newer state. Neither admission alone nor WAL durability alone promises that an immediately following read sees the replacement. Stage waits are internal receipt facilities, not extra data operations or new core lifecycle stages.

Both modes reject an oversized payload, exhausted counter, deleted unit, unavailable admission or atomic WAL submission rejection. Only a conditional write can return `VersionMismatch`. A mismatch does not imply that a subsequent read can already see the latest admitted version.

A rejected write consumes neither a version nor a WSID. Do not retry automatically. Cancellation or loss of the receipt after successful submission cannot undo a write. Reissuing an overwrite is another write and can replace intervening changes.

## 3. In-memory state and serialization

The implementation maintains the following logical state.

| State | Meaning |
|---|---|
| Readable snapshot and, where known, its applied-through WSID | Complete pair available to reads; a loaded durable pair does not require a historical update WSID |
| Admitted head version and pending admitted entries | Readable state plus all admitted successors |
| Durable snapshot and covered update WSID, in memory | Latest complete pair installed durably in the file. The per-unit lifecycle coordinator uses this to report read durability. |
| Persistence task and immutable captured snapshot | Serializes complete-file overwrites and their completion |
| Lifecycle gate and active references | Catalog deletion, reconstruction, reads and persistence protection |

All references to one Cell share its lifecycle gate and admission order. Serialize both write modes with each other and with DELETE admission. Publication and persistence preserve the per-unit WSID order. The synchronization mechanism is implementation-defined.

Copies or immutable references retained by pending entries remain alive through their final use. Full-payload records bound each individual update's bytes; admission resource limits still have to bound the number of simultaneous pending updates. The 64 KiB payload limit alone does not bound total queue memory. Existing atomic WAL capacity rejection remains available.

## 4. Write admission

1. Check handle/lifecycle eligibility, byte length and availability of resources needed for a complete immutable WAL payload and admission bookkeeping.
2. Under the admission gate, obtain `head` from the readable version and all preceding admitted replacements. For a conditional write, reject if `expected_version != head`. An overwrite proceeds directly to the exhaustion check.
3. Reject if `head == UINT64_MAX`. Otherwise set `payload_version = head + 1`.
4. Prepare the DATA content in Section 7 and submit the SUID and a side-effect-free callback returning those bytes. The callback can ignore the prospective WSID. The stored `creation_wsid` identifies the original CREATE.
5. On success, retain the pending after-image and its WSID, advance admitted version, then allow the next admission. Establish and return the admitted result.

An atomic submission rejection leaves the admitted head unchanged. A successful submission is irrevocable. No ordinary validity check after that point can change the result into rejection. Exceptional loss of the admitted head is handled by reconstruction before further admission.

Of two conditional writes expecting the same current version, at most one can succeed. An intervening overwrite also invalidates that expectation, even before its value becomes readable.

Payload validation precedes submission. An empty replacement is valid. A payload exactly at the limit is valid; one byte more rejects. Replacement with identical bytes still increments the version, so it is not silently converted into a read or a no-op.

## 5. Application, visibility and read durability

### 5.1. Read availability

The admitted after-image may be prepared in memory immediately but is not published to ordinary reads until its WAL entry is durable. Publish complete immutable pairs in per-SU WSID order. A newer published state may subsume several replacements under the core's read-availability rule; no reader is promised an opportunity to observe every intermediate value.

Reads already holding an older protected snapshot may complete. A read initiated after a replacement's read availability obtains that pair or a later pair, subject to lifecycle blocking or concurrent logical deletion. A snapshot already returned remains a valid owned value after deletion.

### 5.2. Backing-state persistence

Persistent modifications representing an update begin only after its WAL durability. Capture a complete read-available pair and write it using Section 6's single-file procedure. The worker retains the corresponding update WSID in memory for ordering and completion reports; it is not stored in the state file.

Only after the complete file and required namespace are durable may a DATA update reach read durability. One installed version can cover several earlier replacements. The per-unit coordinator publishes their read-durability observations in order, including the CREATE dependency for this SUID.

A file flush can complete before the catalog has persisted the descriptor created for this SUID. In that case the coordinator retains the completed file WSID and waits for CREATE before reporting through the update to the WAL. Other SUIDs can still hold back database-wide reclamation.

## 6. Physical structure and local metadata

### 6.1. One complete state file

The Cell owns one file at `su/<suid>/state.dat` relative to the database root. Encode `<suid>` as 16 lowercase hexadecimal digits padded with leading zeroes. The file contains the current value and its metadata. There is no separate configuration, version, checkpoint or alternate state file.

The database identity, SUID, type and `creation_wsid` bind the file to its catalog entry. The file’s `payload_version` belongs to the stored bytes. Conditional admission uses the latest admitted version, which may be ahead of this file.

Cell v1 has no variable opening configuration.

### 6.2. Byte encoding

The file consists of a 64-byte header, the payload and a trailing CRC32C. Integers are unsigned little-endian without padding. Copy the identity bytes from [bootstrap metadata](./convent-db-metadata-spec.md#21-immutable-bootstrap) unchanged.

| Offset | Field | Bytes |
|---:|---|---:|
| 0 | Magic `CVDMY001` (fixed signature, no version subfield) | 8 |
| 8 | Reserved, zero | 4 |
| 12 | Storage type ID, 1 | 4 |
| 16 | Storage type version, 1 | 4 |
| 20 | Payload length N | 4 |
| 24 | Database identity | 16 |
| 40 | SUID | 8 |
| 48 | `creation_wsid` (CREATE for this SUID) | 8 |
| 56 | `payload_version` | 8 |
| 64 | Payload | N |
| 64 + N | CRC32C of bytes 0 through 63 + N | 4 |

The fixed header is 64 bytes. Total file length is 68 + N, at most 65,604 bytes for type version 1. No trailing bytes or padding are accepted. CRC32C uses [WAL Appendix A.1](./convent-db-wal-implementation-spec.md#a1-common-encoding-and-checksums); a single checksum directly covers the complete header and payload, excluding only its own final four bytes.

When opening a file as stored state, validate bounded length and exact size before allocating payload storage, then checksum, identity, supported type and agreement with the catalog. Version 0 is a valid initial state; later versions do not depend on any on-disk checkpoint field. An unsupported storage type version or identity mismatch fails that opening operation. This validation does not choose the WAL recovery span or supply a precondition for applying a complete after-image.

### 6.3. Serialized complete-file persistence

Serialize initialization, ordinary persistence and recovery installation. Allow at most one file installation in flight per Cell.

1. During ordinary operation capture a complete eligible readable pair with its covered WSID. During startup capture the final pair determined in Section 9.1. Retain the immutable bytes through installation.
2. Construct the complete header and payload using the bound database identity, SUID, `creation_wsid` and type.
3. Write the complete file to `state.dat`, set its exact final length, synchronize the file and synchronize required namespace changes. Apply [Core §2.5](./convent-db-core-spec.md#25-required-persistence-failures) to failures.
4. Only after success mark the file effect complete and allow the next installation. Report ordinary read durability subject to Section 5.2. Startup uses the whole-span barrier in Section 9.1.

The selected pair must not move backward relative to previously completed runtime persistence. A stale initializer or older captured persistence task cannot overwrite a later completed state. Later admitted or readable states remain separate from the bytes captured by the in-flight task.

A shorter payload requires setting the shorter exact length as part of the same serialized installation. No atomic 4 KiB or 64 KiB overwrite is assumed.

A crash may interrupt installation at any byte. The WAL retains the complete recovery inputs until persisted reclamation permits their removal. Section 9.1 defines which inputs supply the recovered value.

## 7. WAL payload and redo

The [WAL envelope](./convent-db-wal-implementation-spec.md#33-ordinary-records) supplies the target SUID, record WSID, content length and checksum. Both write modes encode exactly the following content.

```text
kind:u8 = 0x03                   # DATA
creation_wsid:u64
payload_version:u64
payload_length:u32
payload_bytes[payload_length]
```

The DATA tag and fixed fields occupy 21 bytes. With 65,536 payload bytes, WAL content is 65,557 bytes and the complete ordinary record is 65,582 bytes. The decoder validates the encoded length, payload bound and creation WSID.

Admission resolves the version before submission. The record carries only the resulting `payload_version` and complete replacement payload alongside the tag, creation WSID and length. No comparison operand or write-mode flag is needed. The payload version has the same name and value in the state file.

Recovery applies each recorded pair directly in WSID order, including the first retained update. Replaying a record installs the same pair regardless of the current file contents. Contradictory records for the same WSID are recovery errors.

During startup, consume every dispatched record. The last applied after-image supplies the final pair. Existing file contents may already contain a newer state than an earlier replay input; ordered replay still reaches the complete span's final state behind the startup barrier. No startup reclamation occurs while an intermediate recovered state could be the only surviving source. The global barrier and retention rules are inherited core invariants.

## 8. Initialization and deletion

### 8.1. CREATE payload

The [CREATE payload](./convent-db-catalog-spec.md#41-lifecycle-record-content) for Cell v1 consists of the raw initial bytes, from 0 through 65,536 bytes inclusive. The common `payload_length` gives their exact length. Cell adds no configuration field, inner length or payload version. An omitted initial value encodes as zero bytes.

Cell initializes `payload_version` to zero. The initial bytes are the current value until replaced. Cell keeps no separate copy as configuration or in the descriptor. The original CREATE record follows ordinary WAL retention.

Before submission validate the initial payload and prepare the initial pair. The catalog records the assigned CREATE WSID as `creation_wsid`. After WAL durability, make the initial readable pair and descriptor available together.

CREATE requires durable catalog state, the complete Cell file and its filesystem namespace. A later complete state can satisfy the file obligation. Serialize any retry with subsequent installation so it cannot reset a later installed value to version zero.

### 8.2. Deletion

Successful DELETE admission closes the shared gate against new reads and both modes of write admission. Serialize the cutoff with Cell operations. Every earlier admitted update has a lower WSID than DELETE and must finish. Reads protected before the cutoff may complete and owned snapshots remain valid.

A rejected DELETE leaves access unchanged. After a successful admission, earlier updates continue their WAL, application, and persistence work. Their read durability and the durable catalog tombstone are required before DELETE reaches read durability.

After DELETE admission, a new read or update through a previously obtained reference must report deletion, illustrated by `UnitDeleted` and `Rejected(UnitDeleted)` respectively. A fresh lookup by SUID reports absence, including while tombstone publication is pending. A lost never-durable DELETE is handled on restart under ordinary WAL rules; no live-process cancellation retracts an admitted deletion.

Physical destruction requires a durable tombstone, `P >= deletion_wsid`, and exclusive access to the files. Durably remove this identity’s `state.dat`, directory and required directory entries. A retry remains bound to the same SUID and creation WSID. A later CREATE for a fresh SUID may then overwrite the tombstone directly. Its WAL record fixes the slot for the new unit.

## 9. Startup and runtime reconstruction

### 9.1. Startup

The catalog binds the recovered descriptor or tombstone to its implementation. Process this SUID’s captured records in increasing WSID order. The [catalog](./convent-db-catalog-spec.md#44-startup-replay) handles lifecycle effects. Determine the Cell value as follows.

| Captured records for the Cell | Source of the recovered value |
|---|---|
| CREATE, with or without later DATA | Start at version zero with the recorded CREATE payload. Apply every later DATA in order. |
| DATA without CREATE | Apply every recorded pair in order, starting with the first retained DATA. |
| Neither CREATE nor DATA | Use the validated existing state when required. A missing or invalid required file is an error. The cleanup exception below applies to deleted units. |

Whenever CREATE or DATA supplies the value, recovery is independent of the prior file contents. A captured CREATE implies that every subsequent durable update for that Cell is also in the span. Never repeat version comparisons, increment a recorded version or install the initial payload after replaying updates. DELETE does not cancel earlier replay.

Install the final recovered pair durably, including all identity/type metadata and necessary namespace, as part of the span-level recovery lifecycle. No file checkpoint is used to skip dispatched updates. Do not emit new ordinary update receipts or run each startup record through ordinary read-availability/read-durability stages.

This unit's completion alone does not permit startup reclamation. Every affected SU across the entire captured span must finish recovery application and reach read durability, then the persisted WAL reclamation frontier must cover the entire span before access opens.

A tombstone still binds retained records to the Cell implementation. A missing file does not prevent full-state replay. Treat absence as deletion cleanup only when the persisted frontier covers `deletion_wsid` and no captured record targets that unit. In that case no ordinary open is needed.

### 9.2. Runtime admitted-state reconstruction

Close this SU's update-admission gate. The lifecycle controller retains the last completed admission handle independently of the reconstructible overlay; capture that bound while paused. It also retains any DELETE-admitted access cutoff. Reconstruction must not reopen that gate just because an older readable descriptor or payload exists.

Use the WAL's protected SUID-range retrieval through the captured last admission, including volatile-only updates, in increasing WSID order. The lifecycle coordinator handles CREATE and DELETE and passes DATA to Cell reconstruction. With a coherent readable pair and a known volatile applied-through WSID, ignore already represented inputs and reconstruct the admitted head and pending complete after-images. The applied-through WSID is runtime bookkeeping, not a persisted file field. The WSID visibility guard applies to newly admitted after-images awaiting read availability, not to an already readable baseline.

A lazy open can load a validated, durably installed pair as readable, subject to the ordinary lifecycle gate, without knowing the historical update WSID that produced it. Its historical WSID need not be reconstructed or inferred from retained records. When that WSID is unknown, the strictly increasing payload counter identifies retrieved updates already represented by the pair: records whose resulting version is at or below the readable version do not become pending predecessors again. Retain only its later admitted successors, with their assigned WSIDs for ordinary publication and persistence. This restores an existing readable/admitted split at runtime; it is not a file-based skip rule for startup update replay, which still consumes every captured update independently of file contents behind the database-wide recovery barrier.

If the readable pair is lost, block reads. Rebuild from retained WAL-durable CREATE or DATA inputs when available. Otherwise load the valid stored pair representing the reclaimed prefix. A volatile-only suffix rebuilds admitted state only. If no required readable baseline can be restored, do not invent one or resume ordinary access.

Reconstructing an admitted version does not publish it. Publish only a complete eligible WAL-durable prefix under ordinary availability ordering; retain non-durable successors in the admission overlay. Restore immutable payload lifetimes, persistence ordering and the deletion gate before resuming permitted access. Never allocate replacement WSIDs, repeat a version comparison, expose a partly reconstructed pair, or persist a volatile-only update.

## 10. Worked boundary example

Start with readable `(7, A)` and admitted version 7. The following is a possible execution, not a required persistence schedule:

| Step | Operation | Result / readable pair |
|---|---|---|
| 1 | Update expecting 7 with B | Admitted at WSID a, resulting version 8; read can still return `(7, A)` |
| 2 | Competing update expecting 7 with C | VersionMismatch; no WSID or version consumed |
| 3 | Explicit overwrite with C | Admitted at WSID b with version 9, even if a is still pending |
| 4 | a becomes WAL-durable and read-available | `(8, B)` may be published |
| 5 | b becomes WAL-durable and read-available | `(9, C)` may be published |
| 6 | Complete file through b is synchronized | Ordered read-durability coverage can include both a and b |
| 7 | Crash with both updates still in the replay span | Applying a then b restores `(9, C)` regardless of the file contents |

If the crash occurs before either admitted update becomes WAL-durable, those lost volatile-only versions need not survive restart. A version observed from a readable pair has already crossed WAL durability and is restored under the ordinary persisted-state/WAL contract. Counter exhaustion rejects further updates; deletion creates no route to reset a surviving identity's version to 0.
