# convent-db WAL Implementation Specification

## Last update

`2026-12-13T19:45:19+01:00`

Companion specifications include [Core](./convent-db-core-spec.md) and [Database Metadata](./convent-db-metadata-spec.md).

## Contents

- [1. Purpose and subsystem overview](#1-purpose-and-subsystem-overview)
- [2. Admission and volatile staging](#2-admission-and-volatile-staging)
- [3. Physical WAL model](#3-physical-wal-model)
- [4. Writing, synchronization, and rollover](#4-writing-synchronization-and-rollover)
- [5. Status and SUID-range retrieval](#5-status-and-suid-range-retrieval)
- [6. SU durability and reclamation progress](#6-su-durability-and-reclamation-progress)
- [7. Physical-file lifecycle](#7-physical-file-lifecycle)
- [8. Startup recovery](#8-startup-recovery)
- [9. Configuration, dependencies, and work register](#9-configuration-dependencies-and-work-register)
- [Appendix A. Exact binary encoding](#appendix-a-exact-binary-encoding)
- [Appendix B. Invariant review checklist](#appendix-b-invariant-review-checklist)

## 1. Purpose and subsystem overview

This specification defines the WAL implementation beyond the database-wide guarantees in the core specification. It follows entries from atomic admission through writing, retrieval, reclamation, and physical-file reuse, then applies that model to startup recovery. Exact encoding is collected in [Appendix A](#appendix-a-exact-binary-encoding).

### 1.1. Units and vocabulary

Each database has one WAL. It accepts changes from every storage unit (SU) in a single WSID order. Each ordinary record carries the ID of its target storage unit (SUID).

A **queue block** is an array of slots in the linked volatile staging queue. A **physical WAL file** belongs to the ordered on-disk file sequence. An **EOF seal** (EOF marker) is the closing record of a physical file. The writer maintains separate reserves of queue blocks and prepared files.

### 1.2. Work and progress overview

Atomic admission assigns a WSID and publishes the immutable entry to staging. Dispatch assigns byte ranges and sends buffers to file executors. Write completion establishes readable physical coverage; synchronization and ordered completion establish the durable prefix. SU durability reports then establish the contiguous eligible prefix for reclamation. Persisted coverage separately permits replay exclusion and physical disposal.

| Progress | Meaning in this document | Full account |
|---|---|---|
| Admission (A) | Latest WSID admitted to the WAL | [Section 2.1](#21-wsid-allocation-and-admission-frontier) and [Section 2.6](#26-atomic-wal-admission) |
| Durability (D) | Latest WSID covered by established WAL durability | [Section 4.4](#44-ordered-completion-and-durable-publication) |
| Reclaimability (Q) | Last WSID of the contiguous SU-read-durable eligible prefix | [Section 6.1](#61-su-coverage-and-the-contiguous-eligible-prefix) |
| Runtime reclamation (R) | In-memory reclamation progress; governs queue release and reclaimed status | [Section 6.2](#62-runtime-and-persisted-frontiers) and [Section 6.3](#63-reclamation-publication-popping-and-recycling) |
| Persisted reclamation (P) | Durable coverage; governs startup replay exclusion and physical disposal | [Section 6.2](#62-runtime-and-persisted-frontiers) and [Section 7.4](#74-normal-retirement-gate-and-reserve-policy) |

Each value is a database-wide WSID frontier. Their full relationship appears with reclamation in [Section 6.2](#62-runtime-and-persisted-frontiers). Assigned byte position, completed-write coverage, and established durability are separate; [Section 4.1](#41-workers-buffer-ownership-and-file-progress) explains the file state supporting those distinctions.

## 2. Admission and volatile staging

Admission atomically assigns a WSID and appends the entry to the staging queue. The queue retains the information needed to write, retrieve, and reclaim each entry.

### 2.1. WSID allocation and admission frontier

The **admission frontier** is the WSID most recently assigned by the WAL. It is both allocation state and lifecycle progress through admitted WAL work. A separate `next_wsid` value is unnecessary for this representation.

For new history the frontier starts at `0`. Each successful submission assigns a strictly greater WSID. For example, an implementation that assigns consecutive WSIDs computes the prospective WSID without advancing the frontier

```text
candidate = admission_frontier + 1
```

Advance the frontier only as part of successful submission under [Section 2.6](#26-atomic-wal-admission). Allocation is implementation-defined. WSIDs MUST increase in submission order, remain unique across durable database history, and never wrap. Exhaustion leaves no valid WSID for further submission.

At startup, initialize the admission frontier to recovered WAL durability under [Section 8.4](#84-recovered-state-and-startup-completion-barrier). A consecutive allocator can resume from that value. If the allocator requires additional persistent state, it MUST restore that state before accepting submissions. Its persistent representation belongs to the metadata specification.

### 2.2. Queue representation and retained bookkeeping

The WAL owns one volatile staging queue for all storage units.

The queue retains bookkeeping for all admitted, unreclaimed WAL entries, including entries already durable in physical WAL. An entry's in-memory payload MAY be released after WAL durability under [Section 2.5](#25-payload-lifetime); its queue slot remains until the in-memory reclamation frontier covers it, subject to active-reader protection. Dispatch and writing advance cursors without popping slots.

WAL admission must make appending to this queue as fast as practicable.

The queue consists of linked blocks, each containing an array of entry slots. On admission, each occupied slot contains a reference to the completed WAL entry together with its WSID. Slot bookkeeping retains the WSID, target SUID, and an SU-read-durability coverage flag even if the in-memory entry payload is subsequently released. Payload-reference and coverage bookkeeping are mutable; the submitted WAL entry itself is immutable after successful submission. Making WSIDs structurally implicit may be revisited later; the current representation stores the WSID explicitly in each occupied slot.

### 2.3. Capacity and reserve blocks

Queue capacity is measured in entry slots, not payload bytes. Whether the queue is bounded, and its capacity when bounded, are implementation-defined.

The implementation maintains preallocated reserve blocks while the queue is below its defined capacity, with at least one reserve block available as the normal operating target. Ordinary pushes use existing slots rather than allocating blocks on the push path. Reserve replenishment occurs separately from publication of an entry.

If reserve blocks are exhausted before the capacity is reached, push waits for replenishment. If a bounded queue has reached its entry-slot capacity, submission MAY return an ordinary capacity rejection, with the no-effect guarantees in [Section 2.6](#26-atomic-wal-admission). Waiting for a reserve slot does not itself establish an entry or assign a WSID.

### 2.4. Queue positions and dispatch cursor

The queue has the following positions:

| Position | Representation and meaning |
|---|---|
| Pop position | Start field of the initial / head block; identifies the first unreclaimed entry |
| Writer cursor | Reference to the block and the slot within it that holds the earliest undispatched entry |
| Submission position | Queue-held reference to the active submission queue block plus write position; identifies the next submission slot |

The active submission queue block may precede terminal empty reserve blocks. The dispatch worker holds and advances its queue cursor when work is dispatched to an executor; it does not remove entries after dispatch, writing, or WAL synchronization. Completion progress is tracked separately from this cursor as specified in [Section 4.1](#41-workers-buffer-ownership-and-file-progress).

### 2.5. Payload lifetime

Once an entry has reached WAL durability, its in-memory payload MAY be released independently of queue-slot reclamation. Release MUST wait until outstanding users, including executor I/O, no longer require that memory. The queue retains the ordering and SU-durability bookkeeping needed to identify a reclaimable prefix; payload release does not itself advance reclamation or pop a slot.

[Section 5.2](#52-range-selection-and-payload-sources) describes the physical-file fallback; [Section 5.3](#53-active-retrieval-protection) states protection for active retrieval, and [Section 6.3](#63-reclamation-publication-popping-and-recycling) governs popping and recycling.

### 2.6. Atomic WAL admission

The submitting storage unit validates the operation and prepares its inputs before submission. An illustrative interface is `Submit(suid SUID, build func(WSID) []byte) (WSID, error)`. The behavior below is required regardless of the interface.

1. The WAL chooses a prospective WSID in submission order and passes it to the callback.
2. The callback returns the complete `content` bytes for that WSID, beginning with the operation tag. It MUST be side-effect-free. It may serialize prepared inputs or return prepared bytes. It MUST NOT perform I/O, change shared state or publish the operation.
3. The WAL checks the actual byte count against [Section 3.3](#33-ordinary-records) before encoding the length. It frames the record with the supplied SUID and prospective WSID and computes the record checksum.
4. In one atomic operation, assign that same WSID, advance the admission frontier to it and append the completed immutable entry to the staging queue. Only then return the WSID to the submitter.

The callback is used only during submission. Retrieval, writing and recovery use the completed bytes. Submission MUST NOT fail partially.

An attempt MAY reject the submission as a whole, including because a bounded queue is at capacity. Rejection MUST allocate no WSID, publish no queue entry, and leave the admission frontier unchanged. Capacity waiting occurs before successful atomic establishment. A normal submission rejection permits the storage-unit admission attempt to return `rejected(reason)`.

Successful submission remains irrevocable. Allocation failures and other exceptional runtime faults are distinct from ordinary capacity rejection, as specified in the core.

The concrete synchronization mechanism used to provide this atomicity is not yet specified.

A storage-unit change request receives its WSID handle only after its WAL admission has completed and the corresponding entry has been appended to the volatile staging queue.

The implementation does not need to prevent the incremented admission-frontier value from being observable internally before the queue append completes solely for the sake of lifecycle-status queries. A caller cannot legitimately query the status of that newly allocated WSID before WAL admission returns the WSID handle to it.

## 3. Physical WAL model

The writer uses this physical representation. This chapter defines file identity, logical record shapes, and file-state terms; [Appendix A](#appendix-a-exact-binary-encoding) supplies the exact byte encoding.

### 3.1. WAL directory, filenames, and file identity

The database keeps all of its physical WAL files directly in one dedicated WAL directory.

Those files form one sequence. File order follows the WSID order of the entries they contain.

Each physical WAL file has a `uint64` file index. The file index is distinct from entry WSIDs.

The filename consists of exactly 16 lowercase hexadecimal digits encoding the file index, padded with leading zeroes, followed by `.wal`.

For example:

```text
000000000000002a.wal
000000000000002b.wal
000000000000002c.wal
```

Successive file indices MUST be consecutive: the successor of file index `i` is `i + 1`. Indices progress monotonically within an active sequence. File-index wraparound is not supported; the design assumes the `uint64` index space is not exhausted.

The initial file index is `0`. The latest index is volatile and is resolved from the files present after restart; no persistent file-index counter is required.

Consecutive numbering describes the active logical file sequence; already reclaimed files need not remain on disk. File-index reuse across restarts follows [Section 8.6](#86-restart-file-index-selection)'s restart rules.

### 3.2. File header

Each physical WAL file begins with a fixed-size header for the applicable format version:

```text
magic | format_version | file_index | reserved_zero | previous_last_wsid | checksum
```

- `magic` is the eight-byte sequence `CVDBWAL\0`, where `\0` denotes one zero byte.
- `format_version` identifies the encoding of the header, ordinary records, and EOF seals.
- `file_index` is a `uint64` and MUST equal the index encoded in the filename.
- `reserved_zero` is a reserved `uint32`. Version 1 writers MUST store zero and version 1 readers MUST validate it.
- `previous_last_wsid` is a `uint64` containing the last WSID of the preceding physical WAL file. It is `0` for the initial file in the database’s WAL history.
- `checksum` covers every preceding header byte.

Removing a reclaimed prefix does not reset `previous_last_wsid` in the surviving files. The first remaining file is not necessarily the initial file in the database’s WAL history.

The header remains immutable while records are appended. The first WSID is obtained from the first ordinary record; the file's final WSID is recorded in its EOF seal.

A valid header alone establishes neither recoverable entries nor permission to cross into the file. Header initialization MUST be durable before any entry in the file is considered durable; the header and those entries MAY be synchronized together.

### 3.3. Ordinary records

Each ordinary WAL record has the following layout:

```text
'!' | wsid | suid | length | content | checksum
```

The leading byte is `!` (`0x21`). `wsid` and `suid` are unsigned 64-bit integers. `suid` identifies the affected unit for CREATE, DATA, and DELETE alike. `length` gives the number of bytes in `content`. The first byte, `content[0]`, is the storage-layer operation tag. It counts toward `length` and is covered by the record checksum. Their interpretation is defined by the [catalog specification](./convent-db-catalog-spec.md#4-wal-participation) and the storage type.

The checksum covers every preceding byte of the record, including the leading byte, WSID, SUID, length, and content. No separate header checksum is required for an ordinary record.

WSID and SUID can be decoded without validating the remainder of the record. They are not independently validated before the complete record checksum is checked.

The leading byte is checked at an expected record boundary. Recovery does not search for `!` to resynchronize after an invalid or incomplete record; content may contain the same byte.

`length` is a uint32 content-byte count. Valid ordinary records contain between `1` and `2^32 - 1` content bytes, inclusive. The minimum accounts for the operation tag. Admission MUST reject lengths outside this range before assigning the WSID or staging the entry. Storage types may impose further restrictions. Recovery MUST use checked arithmetic and validate length against available bytes before allocation or record traversal; a decoded length alone does not justify allocating that amount of memory.

### 3.4. EOF seals and file ranges

Each completed physical WAL file MUST end with an explicit EOF seal.

The EOF seal follows the file's final WAL entry in the ordered record sequence. No further WAL entries may be appended to that file after the EOF seal.

The EOF seal, also called the EOF marker, has the following layout:

```text
'.' | last_wsid | checksum
```

The leading byte is `.` (`0x2e`), distinct from an ordinary record's `!`. `last_wsid` is a `uint64` repeating the WSID of the file's final ordinary record. The checksum covers the leading byte and `last_wsid`, using the same checksum algorithm as ordinary records.

The marker receives no new WSID and does not itself advance a lifecycle frontier. Empty files remain unsealed until they contain an ordinary record, so `last_wsid` always refers to an actual record in the file.

For a sealed file, its header and EOF marker describe the WSID range:

```text
(header.previous_last_wsid, eof.last_wsid]
```

The interval bounds the WSIDs of the entries in the file. The allocator may leave numerical gaps between entries.

For consecutive files A and B, B's header `previous_last_wsid` MUST equal A's EOF `last_wsid`.

### 3.5. File-use states and lineage membership

Future physical WAL files MAY be prepared before receiving entries. A prepared file has no valid header, and installing its intended new header alone cannot expose stale retained records. [Section 7.1](#71-safe-preparation) gives the full preparation contract and safety reasoning.

Preparation is independent of WAL durability. File existence, allocated size, or a higher index does not establish recoverable WAL or independently extend recovered durability. Recovery continuity follows sequential record and EOF validation under [Section 8.3](#83-sequential-discovery-and-stop-rules).

**Sealing dispatched** means final writes and the EOF marker have been scheduled / dispatched, without establishing completion or durability. **Durably sealed** means the required header, ordinary records, and EOF marker are durable. Publication into a successor still requires the complete preceding durable prefix under [Section 4.4](#44-ordered-completion-and-durable-publication).

**In-lineage** files and entries are established as belonging to the current valid WAL sequence; **out-of-lineage** contents are established as not belonging. Membership is independent of durability and sealing. An in-lineage file may contain an out-of-lineage tail. During startup, contents not yet classified have **undetermined membership**, which does not authorize disposal.

### 3.6. Format-version policy

The initial format version is `1`. An otherwise valid WAL file header declaring an unsupported format version MUST cause database shutdown. It MUST NOT be decoded using another version's layout. [Section 8.1](#81-unsupported-version-preflight) specifies the startup check and its precedence over ordinary recovery stop rules.

## 4. Writing, synchronization, and rollover

The WAL has a dispatch worker, a completion worker, and byte-oriented file executors. Their progress is distinct: assigning a range does not finish the write, and finishing a write does not by itself establish durability.

### 4.1. Workers, buffer ownership, and file progress

The WAL has one dispatch worker responsible for walking the staging queue, forming batches, assigning physical-file byte ranges, handling rollover, and initiating writes. Its queue cursor identifies the earliest entry not yet dispatched. Dispatch does not establish write completion or durability.

One completion worker awaits dispatched operations in dispatch order and handles their completion in that order. Later operations MAY finish at the I/O layer before earlier ones; the completion worker still awaits and processes the earlier operation first. Durability publication advances only through the established durable prefix, including required headers and EOF markers, as specified in [Section 4.4](#44-ordered-completion-and-durable-publication).

Per-file executors perform byte writes and the required flushing / synchronization. Their interface deals in the target file, byte offset, buffer, and completion result; executors do not interpret WAL records, WSIDs, headers, or EOF markers. Logical per-file executors do not require dedicated operating-system threads. Whether actual I/O is sequential or parallel, within one file or across files, is an implementation / distribution detail depending on platform support; parallel I/O is not guaranteed.

Ownership of a dispatched byte buffer is conveyed to the executor. The buffer MUST remain valid and unchanged until the executor's use of it is complete. This ownership concerns the I/O buffer; it does not authorize removing the corresponding staging entries before reclamation.

A WAL file-state component maintains:

| State | Meaning |
|---|---|
| Current write file and position | File and next byte position for assigning new writes |
| Header status | Pending, in flight, written, or durable |
| Header WSID | Header's `previous_last_wsid`, the exclusive file-range lower bound |
| Outstanding writes | Target file, assigned byte ranges, associated WSID ranges where applicable, and operation status / result |
| Contiguous completed write position and WSID | Progress established by completed byte writes, separate from dispatch progress |
| Durability-established position and WSID | Progress established by the required synchronization; the committed position refers to this durable progress |
| EOF status | Whether the closing marker is assigned, in flight, written, or durable |
| EOF seal WSID | Final ordinary-entry WSID once sealing is assigned; with the header WSID identifies the file range |

Header and EOF operations do not allocate WSIDs but participate in the file-order and durability dependencies. The file-state component enforces these dependencies; the byte executor performs the requested I/O.

Shared access to file state by dispatch and completion workers MUST be synchronized. The concrete synchronization primitives remain implementation-defined. Write completion and durability completion MUST remain distinguishable when the I/O mechanism establishes them separately; a written header or EOF marker is not thereby durable.

The maximum number of in-flight batches is configurable. This bound is distinct from the staging queue's entry-slot capacity and from the maximum entry count per batch. Its default is implementation / distribution-defined under [Section 9.1](#91-configuration-defaults-and-constraints); the configured bound must retain the semantics and constraints specified here.

### 4.2. Bounded batch formation

Writing is bounded by a configurable maximum number of ordinary entries per batch and a configurable maximum batching delay. Delay is measured from the oldest queued entry awaiting writing. Reaching either the entry-count threshold or the time threshold triggers a batch; a batch contains no more than the configured maximum entry count.

An existing backlog is drained in successive bounded batches without an additional batching wait. These limits govern batch formation; they do not guarantee completion latency during slow or failed I/O. Defaults are implementation / distribution-defined under [Section 9.1](#91-configuration-defaults-and-constraints).

### 4.3. Rollover and successor provisioning

The soft WAL-file size target defaults to **16 MiB** (`16 * 1024 * 1024` bytes). Larger targets are configurable. The target concerns logical file bytes rather than preallocated physical capacity.

Ordinary records MUST remain whole within one physical file. When appending a record brings the logical file size to or beyond the configured target, the writer finishes that record, appends the EOF marker, and places subsequent records in the consecutive successor. The target is soft: a large record and the closing EOF marker may take the file beyond it.

Once file A's final writes and EOF seal have been dispatched for sealing, the dispatch worker MAY dispatch writes to the consecutive successor file B without waiting for A's write completion or synchronization. No further ordinary WAL-entry writes may be dispatched to A after sealing has been dispatched.

Writing the EOF seal does not by itself establish durability of that record or of the preceding entries.

When a write request would proceed past a file for which sealing has been dispatched, and the required successor is not yet provisioned / prepared, execution of writes to that successor stalls until provisioning finishes. If preparation is already in progress, the request waits for it; if it is not in progress, the request triggers it and then waits. Already-dispatched I/O and ordered completion handling continue independently.

This on-demand path applies even when the configured prepared-file reserve is zero, or when background preparation has not yet finished. A zero reserve disables advance stocking, not the ability to provision the next required write file. Background reserve replenishment and on-demand provisioning share the serialized preparation mechanism.

The prepared-file contract is introduced in [Section 3.5](#35-file-use-states-and-lineage-membership) and specified fully in [Section 7.1](#71-safe-preparation). Reserve replenishment and serialized preparation are specified in [Section 7.3](#73-prepared-file-reserve-and-serialized-preparation).

### 4.4. Ordered completion and durable publication

WAL durability advances through a single prefix, including across physical file boundaries.

The durability frontier MUST NOT advance into file B until all required preceding WAL contents, including file A's EOF seal, and the relevant contents of B have been synchronized to durable storage.

This applies across every file boundary traversed by a durability-frontier advancement. Synchronizing only the later file is insufficient when required preceding contents remain unsynchronized.

For this purpose, synchronization means establishing recoverability from durable storage, not merely draining an application buffer or copying bytes into an operating-system cache.

Writing MAY cross a file boundary before synchronization; establishing durability MUST cover the complete required preceding prefix.

After every completed durable batch, the WAL publishes the last WSID covered by its established durable prefix as the database-wide WAL durability frontier. The publication MUST include the required coverage of headers and all crossed file boundaries. A plain write completion without durability establishment MUST NOT advance that frontier.

The published WSID belongs to the completed batch's known coverage, not to later entries admitted or written while its I/O was in progress. This publication does not require a separate persistent durability-frontier record after every batch. The execution architecture and completion coordination are specified in [Section 4.1](#41-workers-buffer-ownership-and-file-progress); concrete synchronization primitives remain implementation-defined.

### 4.5. Major I/O errors

The [required persistence failure policy](./convent-db-core-spec.md#25-required-persistence-failures) applies to WAL writes and synchronization. Complete successful short writes and resume interrupted operations from known progress. A required write that cannot complete, including storage exhaustion, or a failed synchronization MUST cause the database to crash.

Do not advance durability for failed work or reject a previously admitted change. This also applies to the persistence of reclamation coverage. Ordinary rejection at WAL submission remains governed by Section 2.6.

## 5. Status and SUID-range retrieval

Status summarizes lifecycle progress. Retrieval selects actual entries for a SUID and must also respect memory lifetime, completed-write coverage, and physical-file protection. These are distinct interfaces.

### 5.1. Internal status query

The WAL layer exposes an internal query conceptually of the form:

```text
status(wsid)
```

The query returns one of:

```text
unknown
admitted
durable
reclaimed
```

The caller supplies a WSID handle obtained from WAL admission. The result gives the most advanced lifecycle stage known to cover the WAL prefix through that WSID. The query compares only frontier values and requires no entry-identity lookup.

Conceptually:

```text
status(wsid):
    if wsid <= reclamation_frontier:
        return reclaimed

    if wsid <= durability_frontier:
        return durable

    if wsid <= admission_frontier:
        return admitted

    return unknown
```

The ordering of these checks reflects the monotonic WAL lifecycle:

```text
admitted -> durable -> reclaimed
```

A `reclaimed` result therefore subsumes `durable` and `admitted`; a `durable` result subsumes `admitted`.

### 5.2. Range selection and payload sources

The WAL MUST support retrieving entries for a specified SUID within a supplied WSID range. For runtime admitted-change reconstruction, the range is `(reclamation_frontier, last_admitted_wsid_for_suid]`, selecting all record kinds targeting that SUID. The lower bound is exclusive and the upper bound inclusive. Entries at or below the in-memory reclamation frontier are outside the retrievable range. The reconstruction range may contain both WAL-durable entries and entries present only in volatile staging.

Staging supplies the ordered WSIDs / entry selection for that SUID and range. For selected entries whose payloads are still retained, retrieval MAY use those payloads. If a payload has been released after WAL durability, retrieval reads it from the physical WAL.

The file-read cursor boundary is completed-write coverage, not the dispatch cursor or next assigned byte position. File reads MUST NOT pass the current completed-write boundary. Staging supplies the remainder, including undispatched or in-flight admitted entries, so reconstruction can reach the SUID's last admitted WSID without reading unfinished physical writes.

The in-memory file state records each file's header `previous_last_wsid` and its EOF seal WSID once sealing is assigned, in addition to write-completion and durability progress. The range `(previous_last_wsid, eof_last_wsid]` locates overlapping sealed / sealing files; tracked current write progress supplies the upper bound for an unsealed file. Assigned EOF metadata does not permit reads beyond completed-write coverage. Retrieval scans records in the relevant files to select the requested SUID and WSIDs. Per-entry physical file offsets are optional, not required for correctness.

### 5.3. Active-retrieval protection

Active retrieval MUST keep its selected queue slots, payloads and physical files available for as long as it needs them. Queue popping / block recycling, payload release and physical-file lifecycle operations MUST be coordinated so an active retrieval cannot lose entries it is reading. Active physical-file reads block repurposing and deletion of that file until those reads finish. Acquisition of this protection MUST be coordinated with reclamation and cleanup; merely checking a frontier before later taking an unprotected reference is insufficient.

Concrete synchronization, indexing, scan and lifetime-management mechanisms remain implementation-defined. These WAL retrieval requirements do not define the storage-specific reconstruction algorithm.

## 6. SU durability and reclamation progress

SU read-durability reports mark entry coverage. A contiguous covered prefix establishes eligibility; runtime reclamation and persisted coverage then permit different forms of release.

### 6.1. SU coverage and the contiguous eligible prefix

The WAL implementation subscribes to storage-unit read-durability events identifying both SUID and WSID. An event `(suid, wsid)` establishes read durability through that WSID for changes of that storage unit, including confirmations covering multiple earlier changes.

An SU durability event marks queued entries for that SUID at or below the reported WSID as SU-read-durable. Duplicate or older confirmations are harmless. The coverage flag is queue bookkeeping rather than a mutation of the immutable WAL entry. A separate highest-reported-durable-WSID map per SUID is not required.

A queued entry is eligible for reclamation when its target SU's read-durability coverage flag is set. Core ordering already requires WAL durability before SU read durability; a valid SU durability event therefore implies the corresponding WAL durability. Eligibility MUST still form a contiguous queue prefix: an eligible later entry cannot bypass an earlier unmarked entry, even if both belong to the same SUID.

For example, with queue `(SUID, WSID) = (1,1), (2,2), (1,3)`, event `(1,3)` covers WSIDs 1 and 3 but permits prefix advancement only through 1. Coverage of `(2,2)` is also needed before the prefix can advance through 3. Events MUST be processed with the corresponding queue entries already published so coverage cannot be missed. Locating and marking covered slots is implementation-defined.

The WAL maintains the volatile reclaimability frontier as the last WSID through which queued entries form a contiguous SU-read-durable prefix. It MUST NOT advance this frontier past an uncovered entry, even when later entries are covered. This eligible prefix bounds the runtime reclamation R published for persistence.

### 6.2. Runtime and persisted frontiers

The admission frontier A and durability frontier D represent admitted and durable WAL progress. Q is the contiguous eligible prefix defined in [Section 6.1](#61-su-coverage-and-the-contiguous-eligible-prefix). **Reclamation frontier** R means completed in-memory reclamation progress; it governs queue release and runtime `reclaimed` status. R may lag behind D and catch up when SU recovery state is durable; it MUST NOT exceed D or Q.

**Persisted reclamation frontier** P is the most recent valid durable coverage of R. It may lag behind R. Queue release need not wait for P, but startup replay exclusion and physical disposal use it.

The five database-wide frontiers MUST satisfy

```text
persisted_reclamation_frontier <= reclamation_frontier <= reclaimability_frontier <= durability_frontier <= admission_frontier
```

Q bounds reclamation. The metadata writer persists a captured R, which cannot exceed Q. The strict whole-file comparison uses Q under [Section 7.4](#74-normal-retirement-gate-and-reserve-policy).

Lifecycle status is represented by A, D, and R rather than mutable per-entry lifecycle fields. Startup initializes R from the most recent valid P and follows the complete-span persistence barrier in [Section 8.4.1](#841-global-replay-and-completion). Frontier maintenance and metadata persistence/publication mechanisms are delegated under [Section 9.2](#92-delegated-and-unfinished-work).

### 6.3. Reclamation publication, popping, and recycling

When the contiguous prefix is eligible, the WAL publishes R through its last entry's WSID. The queue head's start field MAY then advance through that prefix, popping slots and recycling exhausted blocks without waiting for metadata persistence. Active-retrieval protection in [Section 5.3](#53-active-retrieval-protection) still applies.

An exhausted head block is detached, reset, and appended as a terminal reserve block. Detachment and reset MUST precede availability for new pushes. Writer and retrieval references and ongoing uses MUST finish before reset and reuse. Recycling and position updates MUST be synchronized with submission and writing; the locking or atomic mechanism remains implementation-defined.

If a crash occurs before P catches up, startup uses the older P and retained physical WAL. It may replay changes already represented in durable SU state. Removing queue slots does not remove those records. Physical deletion or repurposing still requires persisted coverage and the file-lifecycle conditions in [Section 7](#7-physical-file-lifecycle).

The queue-entry rule does not weaken the strict whole-file comparison in [Section 7.4](#74-normal-retirement-gate-and-reserve-policy). During startup, the entire global captured span must reach SU read durability before startup reclamation begins under [Section 8.4.1](#841-global-replay-and-completion).

Concrete event delivery, marking, scanning and synchronization mechanisms remain implementation-defined. The [metadata writer](./convent-db-metadata-spec.md#4-runtime-persistence) periodically persists advances of R and forces coverage at the startup barrier. Persistence publishes only the value covered by a successful synchronization.

## 7. Physical-file lifecycle

Preparation establishes a safe future use. Activation establishes its writable state and the dependencies for durable publication. Retirement decides when an old use can be removed or recycled. Reader protection, durable old-name retirement, and strict cleanup order apply across those operations.

### 7.1. Safe preparation

A prepared file MUST have no valid header. In addition, its retained contents MUST be such that installing the intended new valid header alone cannot make pre-existing ordinary records recoverable. Preparation therefore guarantees safe activation, not merely invalidation of the old header. It truncates the file or otherwise invalidates its retained record sequence as needed to satisfy this guarantee.

In particular, a new header MUST NOT make previously flushed entries recoverable when those entries were excluded from the recovered WAL lineage because preceding entries or file-boundary records were not fully flushed. Clearing only an ignored successor's header is insufficient if its retained records could validate under the new header. The interrupted-tail and ignored-successor requirements in [Section 8.5](#85-interrupted-tails-and-recovery-cleanup) continue to apply.

For recycling an older reclaimed file, full body truncation is not required solely to prevent stale-record recovery. Its old records have WSIDs at or below the new `previous_last_wsid`; the strict record-order validation in [Section 8.3](#83-sequential-discovery-and-stop-rules) rejects them even if their checksums remain valid. This reasoning does not authorize retaining ignored higher-WSID successor contents from an interrupted active sequence.

Space for a successor MAY be prepared before its predecessor's final WSID is known. Its complete header can only be finalized once that WSID is known, because the header contains `previous_last_wsid`.

Space reservation MAY be performed as part of preparation depending on configuration. Reserved space is not required for a file to qualify as prepared; the header and retained-content guarantees above are required regardless of space-reservation configuration.

### 7.2. Activation and persistence

A file MAY receive writes once preparation is complete and its header is assigned. Header and ordinary-record writes MAY share a synchronization operation; no separate activation flush is required.

Before any entries in the file are published as durable, the required WAL contents and the directory entry under the file's intended filename MUST be durable. Required WAL contents include the header and the complete preceding prefix under [Section 4.4](#44-ordered-completion-and-durable-publication). File creation or rename MAY occur during preparation.

Preparation's invalidation MUST survive any crash that preserves the new header. A persisted new header MUST NOT expose stale retained records because preparation's truncation or invalidation was lost. Concrete filesystem operations used to establish these guarantees remain platform-specific.

### 7.3. Prepared-file reserve and serialized preparation

The reserve count of prepared future WAL files is configurable; its default is implementation / distribution-defined under [Section 9.1](#91-configuration-defaults-and-constraints).

Whenever sealing is dispatched for a file, background replenishment is triggered if the prepared-file reserve is below its configured target.

Preparation is serialized: files are prepared oldest first, one by one, ordered by their current filename indices. Concurrent preparation workers are not required; preparation operations MUST NOT run concurrently. Repurposing eligible files and deleting surplus eligible files follow the policy in [Section 7.4](#74-normal-retirement-gate-and-reserve-policy). Section 8.5 distinguishes removal of a rejected startup suffix from reserve preparation.

Concrete allocation and filesystem persistence operations are implementation / platform-defined under [Section 7.7](#77-platform-specific-filesystem-procedures).

The write-side wait and on-demand provisioning path, including a zero reserve, is specified in [Section 4.3](#43-rollover-and-successor-provisioning).

### 7.4. Normal retirement gate and reserve policy

During normal post-startup-recovery operation, retiring a physical WAL file by deletion or repurposing requires all of the following:

- The file is **durably sealed**, including its required header, records, and EOF. Dispatching sealing alone is insufficient.
- Its entire WSID range has been surpassed by Q. For a file containing entries, `highest_wsid_in_file < reclaimability_frontier`.
- Required persisted reclamation coverage has been established, and required durable WSID history/high-water information remains recoverable under the core specification.
- Per-file exclusive access and active-reader protection in [Section 7.5](#75-exclusive-access-and-startup-exception) are satisfied.
- The strictly oldest-first processing rule in [Section 7.8](#78-cleanup-triggers-and-strict-processing-order) permits the operation to start.

Equality with Q is insufficient. R records runtime reclamation; it does not replace P's physical-disposal dependency. The startup exception for contents established out-of-lineage is defined in [Section 7.5](#75-exclusive-access-and-startup-exception).

Once all applicable conditions hold, repurpose the file if the prepared-file reserve is below target; otherwise delete it. Preparation and repurposing remain serialized under [Section 7.3](#73-prepared-file-reserve-and-serialized-preparation). The reserve policy does not bypass any retirement condition.

Repurposing reuses the physical file, not its former index or contents. It follows [Section 7.6](#76-recycling-through-a-temporary-filename) and gives the new use a fresh header with its new file index and predecessor WSID before ordinary entries are written. Restart index selection follows [Section 8.6](#86-restart-file-index-selection).

### 7.5. Exclusive access and startup exception

Repurposing / whole-file reclamation and deletion are exclusive operations for a given physical file. They MUST NOT overlap each other or ongoing I/O against that file, including ordinary writes, sealing writes, flushes and active physical-file retrieval reads. A durably sealed file's remaining lifecycle actions are repurposing / reclamation or deletion; ordinary record appending cannot resume under its sealed use. Repurposing establishes preparation for a new use.

During startup recovery, files determined to be **out-of-lineage** MAY be repurposed / reclaimed or deleted regardless of their sealing state. This exception does not require the discarded contents to meet the normal in-lineage reclamation-frontier condition; those contents have been determined not to belong to the recovered lineage. Per-file exclusivity still applies, and undetermined membership does not authorize disposal. Eliminate rejected successors before disposing of any reclamation-covered prefix files under [Section 8.5](#85-interrupted-tails-and-recovery-cleanup).

A file containing a recovered valid prefix remains in-lineage even if its tail is out-of-lineage. The startup exception for whole out-of-lineage files does not authorize discarding that prefix. Truncation of its rejected tail follows [Section 8.5](#85-interrupted-tails-and-recovery-cleanup).

### 7.6. Recycling through a temporary filename

Recycling / repurposing a physical WAL file follows this logical sequence, after the applicable eligibility and exclusive-access requirements are satisfied:

1. Rename the file from its old WAL filename to a temporary filename.
2. Clear its contents as required to establish [Section 7.1](#71-safe-preparation)'s prepared-file guarantees.
3. Rename the prepared file to its target WAL filename in the active consecutive sequence.

The removal of the old WAL filename by the first rename MUST be durable before destructive clearing begins. A crash MUST NOT leave the old WAL filename referring to cleared or invalidated contents ahead of still-required WAL history. Merely issuing the rename before clearing, without establishing the required persistence ordering, is insufficient.

The cleared-content guarantees MUST survive any crash that exposes the file under a new valid header, as required by [Section 7.2](#72-activation-and-persistence). Durability publication for the new use still requires the target filename's directory entry and the required WAL contents to be durable.

Temporary filenames MUST be distinguishable from the canonical sixteen-lowercase-hex-digit `.wal` filenames. Their exact naming convention and the platform operations establishing these ordering guarantees remain implementation-defined. Temporary files are not members of the discovered WAL sequence and MUST be purged during startup. A temporary recycling file never contains history still required for recovery, because moving a file into recycling first requires the applicable reclamation coverage or startup out-of-lineage determination.

This sequence also applies when startup repurposes an out-of-lineage file. The startup exception does not waive exclusive access or safe preparation.

### 7.7. Platform-specific filesystem procedures

Concrete file creation, rename, truncation, space allocation / reservation, synchronization and deletion procedures are implementation / platform-defined within the logical recycling sequence in [Section 7.6](#76-recycling-through-a-temporary-filename). This specification prescribes required safety outcomes and logical ordering rather than a portable sequence of system calls.

The chosen procedures MUST preserve all applicable guarantees of this specification, including:

- no resurrection of retained stale records when installing a new header;
- preparation's invalidation surviving any crash that preserves the new header;
- durability of required WAL contents and the intended filename's directory entry before durability publication;
- required persisted reclamation coverage before normal-operation physical-file disposal; and
- per-file exclusive lifecycle operations and active-reader protection.

Platform-specific procedures do not weaken the ordered-prefix durability and recovery rules or the startup out-of-lineage exception. Choosing and verifying procedures that establish these outcomes is the implementation's responsibility, not an unresolved portable WAL-specification design decision.

### 7.8. Cleanup triggers and strict processing order

A background cleanup component MUST recheck physical-file reclamation eligibility when:

- persisted reclamation coverage advances;
- a file becomes durably sealed; or
- an active reader releases a file awaiting cleanup.

Retirement of reclamation-covered prefix files MUST proceed strictly in increasing current filename-index order, applying [Section 7.4](#74-normal-retirement-gate-and-reserve-policy)'s prepared-reserve policy: repurpose below the configured reserve target, otherwise delete. An operation on a later file MUST NOT start until the operation on the preceding file has completed. Completion for this ordering includes durable retirement of the old WAL filename, so a crash cannot leave earlier names present while intervening names have disappeared ahead of required history. A rejected successor beyond the physical discovery stop belongs to startup suffix cleanup under Section 8.5.

During prefix retirement, a reader-held or otherwise blocked earlier file MUST NOT be bypassed to delete or repurpose a later file. This preserves recovery discoverability instead of leaving a gap between an earlier retained file and newer required contents. Preparation remains serialized under [Section 7.3](#73-prepared-file-reserve-and-serialized-preparation). The rule currently serializes complete deletion / repurposing operations; relaxing it to overlap work after ordered durable temporary renames is future work, not permitted by this version.

Each trigger requests an eligibility recheck, not unconditional disposal. Required persisted frontier coverage, durable sealing during normal operation, and exclusive access / active-reader protection continue to apply. A file blocked by a reader remains protected until that reader finishes.

Concrete wake-up, notification and scheduling mechanisms remain implementation-defined. Frontier maintenance and how persisted-coverage updates are made available remain subject to the separate metadata / frontier specification.

### 7.9. Worked example: staging through file retirement

Consider the WAL starting with P = R = 0 and staged `(SUID, WSID)` entries `(1,1), (2,2), (1,3)`. Suppose WSIDs 1–2 are assigned to one physical file and WSID 3 to its consecutive successor, with sealing dispatched after each file's last entry. The following are possible snapshots after the indicated work has completed, not a required scheduling policy.

| Observation | Frontier snapshot | Consequence |
|---|---|---|
| All three entries admitted | A = 3; D = Q = R = P = 0 | Staging retains all three entries. |
| Dispatch has passed WSID 3, but only a durable batch ending at WSID 1 has completed and been published | A = 3, D = 1; Q = R = P = 0 | Completed physical coverage and durability do not follow the dispatch cursor. |
| The complete prefix through WSID 3 is durable, including required file boundaries | A = D = 3; Q = R = P = 0 | Durable payloads may be released once outstanding uses finish; slots remain. |
| SU 1 reports `(1,3)` and the WAL publishes the resulting runtime prefix | A = D = 3; Q = R = 1, P = 0 | Entries 1 and 3 are covered, but uncovered entry 2 blocks advancement past 1. |
| SU 2 reports `(2,2)` and the WAL publishes R | A = D = Q = R = 3, P = 0 | The queue prefix may be popped with lifetime protection; physical WAL is still required by P. |
| Persisted coverage catches up | A = D = Q = R = P = 3 | The first durably sealed file has highest WSID 2 < Q and may be retired once exclusivity, reader protection, history preservation, and processing order permit it. |

At the second snapshot, assuming WAL admission has completed for all three entries, reconstructing SU 1 through its last admitted WSID 3 selects WSIDs 1 and 3 from staging bookkeeping. If entry 1's payload has been released, its completed physical representation supplies it; entry 3 still comes from staging. Retrieval cannot read entry 3 merely because dispatch has passed it. Active protection applies to both sources.

After the last snapshot, the second file's highest WSID equals Q. It still fails the strict whole-file comparison even if durably sealed and covered by P. A reader holding the first file also blocks its retirement. If a crash occurred at the preceding snapshot with P = 0, startup would replay retained WAL beyond that older persisted boundary despite runtime queue release.

## 8. Startup recovery

Startup validates surviving physical history, derives the logical replay span, and restores append/allocation state. The complete-span barrier governs database access; file cleanup separately follows the membership and lifetime conditions below.

### 8.1. Unsupported-version preflight

If any WAL file has an otherwise valid header declaring a format version the implementation does not support, the database MUST shut down. Version support is checked separately from the header's other validity checks; decoding ordinary records is not required to trigger this rule.

At startup, this check MUST cover all canonically named WAL files in the database’s WAL directory, including files beyond an ordinary discovery stop or outside the recovered lineage. It MUST complete before any recovery truncation, repurposing, or deletion of WAL files. The unsupported version MUST NOT be treated as an ordinary invalid tail or an invalid first header permitting empty-lineage recovery and cleanup. Recycling temporary files remain excluded under [Section 7.6](#76-recycling-through-a-temporary-filename).

### 8.2. Physical discovery and logical replay coverage

Recovery first discovers a continuous valid physical sequence, then filters its prefix at or below the most recent valid P. The remainder is the established recovered in-lineage WAL used to determine the startup span. Persisted reclamation neither selects the physical scan starting point nor permits bypassing an invalid older prefix.

Stop rules apply even to retained contents covered by P. An older invalid or incomplete record may terminate discovery before newer files, although that record would not have required replay. Only after discovery/filtering establishes exclusion are rejected files and tail contents out-of-lineage; undetermined membership is not permission to discard them. Membership terms are defined in [Section 3.5](#35-file-use-states-and-lineage-membership).

### 8.3. Sequential discovery and stop rules

Discovery orders the files in the WAL directory by the uint64 indices encoded in their filenames and starts at the earliest existing file by index. Recycling temporary files are excluded from WAL-file discovery and purged during startup under [Section 7.6](#76-recycling-through-a-temporary-filename). That first file MUST have a valid header; otherwise the discovered lineage is empty. With no existing WAL files it is also empty. Recovery MUST NOT skip an invalid first header to search later files for another starting point. The first valid header supplies the initial predecessor-WSID bound; no preceding physical file or persisted starting-file identifier is required.

Files included in the discovered lineage MUST form a consecutive sequence: every subsequent file's index MUST equal the preceding file's index plus one. A missing index terminates discovery. Recovery MUST NOT skip a gap or resume discovery at a later file.

Before reading ordinary records, recovery validates the file-header checksum and supported format, checks that the file index matches the filename, and, for version 1, verifies `reserved_zero = 0`.

Within each physical WAL file, recovery validates records sequentially in WAL order. It initializes the record-order lower bound from `header.previous_last_wsid` and requires each ordinary record's WSID to be strictly greater than the preceding validated WSID, advancing the bound after every accepted record. A non-increasing WSID makes the record invalid. An ordinary record with `length = 0` is structurally invalid even if its checksum matches. Discovery MUST stop before that record, excluding it and all subsequent records from the recovery span.

Recovery may continue from file A into its consecutive successor B only after validating the preceding record sequence in A and reaching A's valid EOF seal.

An EOF seal is accepted only at an expected record boundary, with a valid checksum and a `last_wsid` equal to the last sequentially validated ordinary record's WSID in that file. An incomplete marker or a WSID mismatch terminates the ordinary recovery prefix at the preceding valid WAL entry.

Before crossing into B, recovery additionally validates B's header and requires its `previous_last_wsid` to equal A's EOF `last_wsid`. A failed header or continuity check prevents the transition and leaves the recovered prefix ending in A. The first file is anchored by its own valid header under the discovery rule above; subsequent files additionally require the predecessor EOF/header continuity check.

A valid marker found independently near the end of a file is insufficient to establish the transition: recovery MUST reach it through a valid preceding sequence.

Discovery follows the continuous sequence of valid headers, ordinary records and EOF seals until the first invalid or incomplete entry, seal or header, a missing consecutive successor, or the end of a file's content without a valid EOF seal. It stops at whichever occurs first and MUST ignore subsequent files even if they contain valid entries. Valid ordinary entries before that boundary remain recoverable. A valid EOF permits transition only to the consecutive successor with a valid continuous header.

Valid entries preceding the stop remain part of the recovered prefix; absence of an EOF seal does not invalidate the whole file.

The EOF seal terminates the file's logical record sequence. File length, padding, and allocated storage beyond that sequence do not extend the recovered WAL prefix.

These rules define ordinary incomplete-tail recovery. Detection and handling of corruption affecting previously established durable WAL remains subject to the core specification's stated scope.

### 8.4. Recovered state and startup completion barrier

Startup establishes the replay bounds and the next allocation point in the following order.

1. Discover the continuous valid WAL sequence from the earliest filename index under [Section 8.3](#83-sequential-discovery-and-stop-rules), retaining its validated structural end and last ordinary-entry WSID where present.
2. Read the most recent valid persisted reclamation frontier and ignore / drop the discovered preliminary prefix at or below it. This filtering establishes the recovered in-lineage WAL; it does not select another physical starting point or authorize skipping invalid contents during discovery. Entries at or below reclamation do not require replay. The final remaining valid entry's WSID is the recovered durability frontier. If no valid entry follows reclamation, the recovered durability frontier equals the persisted reclamation frontier.
3. Initialize the admission frontier to recovered durability. Before accepting submissions, restore any additional persistent state required by the WSID allocator. Lost assignments that never became durable need only be restored if the allocator requires it.

Before startup cleanup, validate the operation tag of every ordinary record in the required replay span. If an otherwise valid record in that span carries an unrecognized tag, stop recovery and report its WSID, SUID, and tag byte. The record remains part of the validated WAL lineage.

Scanning yields recovered D. Together, P and the valid WAL prefix above P preserve the durable WSID high-water mark. Before the last WAL record carrying that mark is discarded, its WSID MUST be covered by persisted reclamation.

The recovered append position is immediately after the last valid structural item reached during discovery: an ordinary entry, file header, or EOF seal. Invalid or incomplete trailing bytes do not advance it. A header-only valid end therefore leaves the position immediately after the header. A valid EOF leaves that file closed; further ordinary appends require the consecutive successor and its new header.

The resolved last WSID and recovered append position MUST be retained before cleanup changes physical files. If the established lineage is empty after reclamation filtering, the admission frontier is initialized from the persisted reclamation frontier; WSID allocation also restores any additional state required by the configured scheme. Physical file selection follows [Section 8.6](#86-restart-file-index-selection)'s restart rules. Removing or repurposing all discovered files does not reset WSIDs. A new physical use receives a new header and write position according to those rules.

#### 8.4.1. Global replay and completion

Dispatch the entries in the captured startup span in increasing WSID order. Each target storage unit recovery-applies its entries. The recovered state for **every affected storage unit MUST reach read durability before startup reclamation begins**.

Publish runtime reclamation through the captured span. Database access operations MUST remain blocked until the persisted reclamation frontier covers the whole span. For a nonempty span this means P has reached the D captured at startup.

[Metadata §5](./convent-db-metadata-spec.md#5-startup-and-forced-persistence) defines recovery of P and the forced append when P must advance to the captured D.

### 8.5. Interrupted tails and recovery cleanup

After [version preflight](#81-unsupported-version-preflight), physical discovery, validation of persisted reclamation, preservation of the resolved state and operation-tag checks under [Section 8.4](#84-recovered-state-and-startup-completion-barrier), perform startup cleanup in the following order. Require [exclusive access](#75-exclusive-access-and-startup-exception) for the affected files.

1. **Eliminate rejected successors.** Durably remove or safely invalidate every whole file rejected by physical discovery. Work from the highest rejected index back toward the discovery stop. If even the earliest header is invalid, keep that file in place until the later rejected files are durably excluded. No interruption may expose an ignored successor as the earliest valid file. Repurposing must meet [Section 7.1](#71-safe-preparation) and [Section 7.6](#76-recycling-through-a-temporary-filename). Reserve preparation remains serialized and oldest-first.
2. **Truncate the rejected tail.** If the final discovered file has invalid or incomplete trailing contents, truncate at the recovered structural end and make the truncation durable. Preserve every valid item through that end. A later append or seal MUST NOT expose rejected bytes or previously ignored successor records.
3. **Retire the excluded prefix.** Only after steps 1 and 2 are durable may startup delete or repurpose whole files excluded by persisted reclamation. Follow oldest-first retirement and preserve required WSID history. A file containing even one record in the captured span remains protected.

A durably invalidated file retained for reuse must be safely prepared before activation. Delete or repurpose every whole file outside the established lineage. Cleanup of excluded contents may precede replay. It never authorizes reclamation of the captured span before [Section 8.4.1](#841-global-replay-and-completion).

For example, file A ends with an incomplete record 41 after valid records through 40. Its successor B contains valid records starting at 42. With P equal to 40, discovery stops in A and the filtered span is empty. Removing A first could let another crash expose B as the earliest file. Durably exclude B first, truncate A's rejected tail, then retire A.

After startup recovery cleanup, all existing WAL files in the WAL directory, including prepared files, MUST form one consecutive sequence of filename indices. For every adjacent pair in index order, the later index MUST equal the earlier index plus one. Out-of-sequence files MUST be repurposed to fill gaps or deleted to eliminate gaps. Cleanup MUST preserve the established in-lineage contents; it cannot make discovery skip a gap or add excluded contents to the recovered lineage.

Startup replay and persisted reclamation coverage of the captured span still follow [Section 8.4](#84-recovered-state-and-startup-completion-barrier) and the core's global recovery barrier.

### 8.6. Restart file-index selection

After recovery, if no prepared files exist, numbering MAY restart at `0`. Otherwise numbering resumes from the last file of the contiguous valid WAL-file prefix or, if that prefix is empty, from the earliest invalid WAL file. If the last valid file is already sealed, subsequent entries use its consecutive successor.

Restart index selection does not permit overwriting WAL contents still required by startup recovery. Recovery and its required reclamation must complete before such contents are repurposed. Resetting file indices does not reset entry WSIDs or the predecessor WSID recorded in a new file header.

## 9. Configuration, dependencies, and work register

This chapter indexes configuration and scope boundaries and retains the existing work register. Requirements remain with the mechanisms that use them.

### 9.1. Configuration defaults and constraints

Defaults for the following configurable settings are implementation / distribution-defined:

| Setting | Meaning / constraints defined by this WAL spec |
|---|---|
| Maximum ordinary entries per batch | Entry-count bound and batch trigger in [Section 4.2](#42-bounded-batch-formation) |
| Maximum batching delay | Time bound measured from the oldest queued entry awaiting writing, under [Section 4.2](#42-bounded-batch-formation) |
| Prepared-file reserve count | Target number of prepared future files; preparation and replenishment under [Section 7.3](#73-prepared-file-reserve-and-serialized-preparation) |
| Maximum in-flight batches | Bound on outstanding batches, distinct from staging capacity and batch entry count, under [Section 4.1](#41-workers-buffer-ownership-and-file-progress) |

This specification defines these settings' meaning and constraints rather than prescribing their default values. Concrete configuration representation and validation mechanisms belong to the implementation / distribution and MUST preserve the specified constraints. The soft physical-file size target retains its specified default of 16 MiB and support for larger configured targets under [Section 4.3](#43-rollover-and-successor-provisioning).

### 9.2. Delegated and unfinished work

Concrete synchronization primitives and detailed filesystem persistence procedures are implementation / platform-defined, subject to the safety constraints in this specification and [Section 7.7](#77-platform-specific-filesystem-procedures). Configuration defaults other than the specified file-size default are implementation / distribution-defined as described in [Section 9.1](#91-configuration-defaults-and-constraints).

The WAL determines contiguous-prefix eligibility, advances runtime reclamation and publishes that progress in memory. The [metadata specification](./convent-db-metadata-spec.md) defines validation, periodic persistence, compaction and startup publication. Queue release uses R. Physical disposal requires the applicable durable coverage P.

| Topic | Status retained | Location |
|---|---|---|
| Required I/O failure handling | Specified | [Section 4.5](#45-major-io-errors) and [Core §2.5](./convent-db-core-spec.md#25-required-persistence-failures), WAL-T007 |
| Concrete synchronization, queue, retrieval, and filesystem procedures | Implementation-defined within specified safety constraints | [Section 2](#2-admission-and-volatile-staging), [Section 4.1](#41-workers-buffer-ownership-and-file-progress), [Section 5](#5-status-and-suid-range-retrieval), [Section 7.7](#77-platform-specific-filesystem-procedures); WAL-T008 |
| Persistent metadata and frontier maintenance | Specified in [Database Metadata](./convent-db-metadata-spec.md) | WAL-T010 |
| Previously durable WAL corruption | Deferred | WAL-T011 |

### 9.3. WAL specification backlog

This section is the persisted source of truth for remaining WAL specification work. Keep this backlog in the relevant specification rather than in a separate tracker for now.

#### 9.3.1. Maintenance rules

- Keep task IDs stable; do not renumber existing tasks when adding or completing work.
- Use **Open**, **Agreed, not yet specified**, **Specified**, **Implementation-defined**, **Deferred**, or **Separate spec** as appropriate.
- When a design is explicitly agreed but not yet incorporated, record the agreement and use **Agreed, not yet specified**.
- Mark an item **Specified** only after the agreed text is saved in the relevant specification; retain the item and add the section reference.
- Keep intentionally implementation-defined details distinct from unresolved required design decisions.
- Keep deferred items visible with their reason. Link work assigned to a dedicated specification when that specification exists.
- Update affected TODO items when recording agreed specification changes; tracking an item does not authorize making its design decision.

#### 9.3.2. Tracked items

| ID | Status | Topic | Remaining work / scope |
|---|---|---|---|
| WAL-T001 | Specified | Writer execution and synchronization | [Section 4.1](#41-workers-buffer-ownership-and-file-progress), [Section 4.2](#42-bounded-batch-formation), and [Section 4.4](#44-ordered-completion-and-durable-publication) specify dispatch and ordered-completion workers, per-file byte executors responsible for writes and flushing, synchronized file state, buffer ownership, and a configurable in-flight batch bound. Actual I/O parallelism and concrete synchronization primitives remain implementation-defined. |
| WAL-T002 | Specified | Crash-safe file lifecycle | [Section 4.3](#43-rollover-and-successor-provisioning) and [Section 7](#7-physical-file-lifecycle) specify sealing stages, safe preparation, activation persistence obligations, serial oldest-first replenishment / cleanup, reserve-based repurposing versus deletion, exclusive operations, and startup cleanup of rejected successors and tails before disposal of reclamation-covered files. [Section 7.7](#77-platform-specific-filesystem-procedures) assigns concrete system operations to the implementation / platform. [Section 7.6](#76-recycling-through-a-temporary-filename) requires old-name-to-temp rename, content clearing, and temp-to-target rename, with durable old-name retirement before clearing; startup purges temporary files. [Section 4.3](#43-rollover-and-successor-provisioning) and [Section 7.3](#73-prepared-file-reserve-and-serialized-preparation) specify on-demand provisioning and stalling when a successor is unavailable, including a zero reserve. |
| WAL-T003 | Specified | Recovery file discovery | [Section 8.3](#83-sequential-discovery-and-stop-rules), [Section 8.4](#84-recovered-state-and-startup-completion-barrier), and [Section 8.5](#85-interrupted-tails-and-recovery-cleanup) specify discovery from the earliest filename index and its valid header, strict +1 file continuity and stop rules (including within reclamation-covered retained contents), reclamation-prefix filtering, mandatory repurposing/deletion of out-of-lineage files, tail truncation, consecutive post-recovery files including reserves, and the recovered append position. Section 8.5 requires cleanup of rejected contents before prefix retirement even across a second crash. |
| WAL-T004 | Specified | Durability-event processing and cleanup | [Section 6.1](#61-su-coverage-and-the-contiguous-eligible-prefix), [Section 6.3](#63-reclamation-publication-popping-and-recycling), and [Section 7.8](#78-cleanup-triggers-and-strict-processing-order) specify SU coverage flags, contiguous-prefix tracking, in-memory frontier updates, queue release before metadata persistence with reader protection, and background cleanup rechecks on persisted reclamation advancement, durable sealing and reader release. [Section 6.1](#61-su-coverage-and-the-contiguous-eligible-prefix), [Section 6.2](#62-runtime-and-persisted-frontiers), and [Section 6.3](#63-reclamation-publication-popping-and-recycling) define the volatile reclaimability frontier from queue order and SU reports and its publication for persistence. Deletion / repurposing behind durability is strictly oldest-first, with no later operation starting before its predecessor completes and durably retires the old filename; blocked earlier files cannot be bypassed. Concrete delivery / marking, synchronization, wake-up, notification and scheduling mechanisms remain implementation-defined. Frontier maintenance and persistence / publication mechanisms belong to WAL-T010. |
| WAL-T005 | Implementation-defined | Configuration defaults and validation mechanisms | [Section 9.1](#91-configuration-defaults-and-constraints) assigns batch entry-count, batching-delay, prepared-file reserve and maximum in-flight batch defaults to the implementation / distribution. The WAL spec defines their meaning and constraints; concrete configuration representation and validation mechanisms preserve those constraints. The file-size default remains 16 MiB. |
| WAL-T006 | Specified | WAL directory and WSID allocation | [Section 3.1](#31-wal-directory-filenames-and-file-identity) defines the database’s single WAL directory and file sequence. [Section 2.1](#21-wsid-allocation-and-admission-frontier) defines increasing WSID allocation and restart requirements. Any additional allocator metadata falls under WAL-T010. |
| WAL-T007 | Specified | I/O failure handling | [Section 4.5](#45-major-io-errors) covers partial writes, interrupted operations and required persistence failures under Core §2.5. |
| WAL-T008 | Implementation-defined | Queue mechanics and capacity details | Queue-block sizing, queue-capacity defaults, reserve replenishment, admission/recycling synchronization, and the concrete capacity-rejection interface. The linked-block structure, slot contents, positions, retention and rejection guarantees are already specified in [Section 2](#2-admission-and-volatile-staging) and [Section 6.3](#63-reclamation-publication-popping-and-recycling). |
| WAL-T009 | Specified | Runtime reconstruction — WAL retrieval contract | [Section 2.5](#25-payload-lifetime), [Section 5.2](#52-range-selection-and-payload-sources), and [Section 5.3](#53-active-retrieval-protection) specify SUID-specific range retrieval, exclusive reclamation / inclusive last-admitted bounds, staging-based selection, durable payload release and file fallback, file-range lookup and completed-write read bounds, and active-reader protection. Concrete mechanisms remain implementation-defined; storage-specific reconstruction algorithms remain in the relevant storage specs. |
| WAL-T010 | Specified | Persistent metadata and frontier maintenance | [Database Metadata §§3–6](./convent-db-metadata-spec.md#3-reclamation-file) define chained entries, periodic advancement, forced startup persistence and compaction. Queue release is independent of persisted coverage. |
| WAL-T011 | Deferred | Previously durable WAL corruption | Detection and handling remain future work under the core's stated scope; not ordinary incomplete-tail recovery. |
| WAL-T012 | Specified | Unsupported WAL format versions | [Section 3.6](#36-format-version-policy) and [Section 8.1](#81-unsupported-version-preflight) require database shutdown for any otherwise valid WAL header declaring an unsupported version. Startup checks all canonical WAL files before destructive cleanup, including files outside the discovered lineage; ordinary recovery stop rules do not permit discarding them. |

No newly agreed decisions are currently awaiting transcription in this backlog.

## Appendix A. Exact binary encoding

The logical header, ordinary-record, and EOF shapes remain in [Section 3](#3-physical-wal-model). This appendix collects their exact representation; the version policy and startup enforcement remain in [Section 3.6](#36-format-version-policy) and [Section 8.1](#81-unsupported-version-preflight).

### A.1. Common encoding and checksums

All integer fields are unsigned and stored little-endian, without alignment padding. The field order is exactly the order shown in [Section 3.2](#32-file-header), [Section 3.3](#33-ordinary-records), and [Section 3.4](#34-eof-seals-and-file-ranges).

| Field | Encoding |
|---|---|
| WSID, SUID, file index, previous/final WSID | uint64, 8 bytes |
| Content length, format version, reserved header field | uint32, 4 bytes |
| Checksum | uint32, 4 bytes |
| Ordinary-record and EOF tags | One byte, `0x21` and `0x2e` respectively |
| File magic | Eight bytes: `43 56 44 42 57 41 4c 00` |

All checksums use CRC32C (Castagnoli): width 32, polynomial `0x1edc6f41` (reflected representation `0x82f63b78`), reflected input/output processing, initial register `0xffffffff`, and final XOR `0xffffffff`. The resulting uint32 is stored little-endian. Checksum coverage excludes the checksum field itself and includes all preceding bytes of the corresponding header, ordinary record, or EOF marker.

The version-1 file header is 36 bytes. An ordinary record occupies `25 + length` bytes. The EOF marker is 13 bytes.

### A.2. Version-1 offsets and sizes

The following offsets are derived from the specified version-1 field order and widths. They add no fields or padding. Offsets are measured from the start of the corresponding structure.

| File-header field | Offset | Bytes |
|---|---:|---:|
| Magic | 0 | 8 |
| Format version | 8 | 4 |
| File index | 12 | 8 |
| Reserved (zero) | 20 | 4 |
| Previous last WSID | 24 | 8 |
| CRC32C | 32 | 4 |
| **Total** | | **36** |

| Ordinary-record field | Offset | Bytes |
|---|---:|---:|
| Tag (`0x21`) | 0 | 1 |
| WSID | 1 | 8 |
| SUID | 9 | 8 |
| Content length | 17 | 4 |
| Content | 21 | length |
| CRC32C | 21 + length | 4 |
| **Total** | | **25 + length** |

| EOF field | Offset | Bytes |
|---|---:|---:|
| Tag (`0x2e`) | 0 | 1 |
| Last WSID | 1 | 8 |
| CRC32C | 9 | 4 |
| **Total** | | **13** |

## Appendix B. Invariant review checklist

The labels provide stable references to the invariants. The linked clauses give their full requirements and qualifications.

### Admission and staging

Primary clauses: [Section 2](#2-admission-and-volatile-staging), [Section 6.3](#63-reclamation-publication-popping-and-recycling).

- **W01.** The WAL has one volatile staging queue made of linked array blocks.

- **W02.** The WAL maintains an admission frontier representing its most recently assigned WSID.

- **W03.** The admission frontier begins at `0` for new history and is initialized from the recovered durability frontier on restart.

- **W04.** The next WSID is obtained by advancing the admission frontier according to the WSID allocator.

- **W05.** A separate `next_wsid` value is unnecessary for the admission-frontier representation; extra persisted allocation state is scheme-dependent and must be restored before submissions if required.

- **W06.** The WSID passed to the side-effect-free content callback is the WSID assigned on success. Its assignment and the append of the completed entry to the volatile staging queue form one atomic WAL-admission operation.

- **W07.** The submitter receives the assigned WSID as a status handle only after WAL admission completes. The callback’s prospective WSID is not a status handle.

- **W11.** The WAL implementation need not hide an in-progress advancement of the admission frontier merely to protect status lookup, because the corresponding WSID handle is not available to a legitimate caller until WAL admission returns it.

- **W36.** Staging retains bookkeeping until the in-memory reclamation frontier covers it; queue popping does not wait for metadata persistence and remains subject to active-reader protection. WAL writing alone does not pop entries.

- **W37.** Queue capacity counts entry slots; admission stores an immutable entry reference, while retained slot bookkeeping includes WSID, SUID and SU-durability coverage. Payloads may be released after WAL durability and completion of outstanding uses.

- **W38.** Queue pop, writer, and submission positions are maintained separately as specified in [Section 2.4](#24-queue-positions-and-dispatch-cursor).

- **W39.** Exhausted head blocks are reset and recycled into the terminal reserve only after prior writer uses are finished.

- **W40.** Submission either establishes both the WSID and queue entry atomically or rejects with neither effect and no admission-frontier change.

- **W66.** The WSID allocator preserves database-wide submission order and durable-history uniqueness across restarts. Allocation never wraps. Any additional allocator state required for restart is restored before submissions resume.

### Status, retrieval, and reclamation progress

Primary clauses: [Section 2.5](#25-payload-lifetime), [Section 5](#5-status-and-suid-range-retrieval), [Section 6](#6-su-durability-and-reclamation-progress).

- **W08.** Lifecycle status is represented by admission, durability, and reclamation frontiers rather than per-entry lifecycle state.

- **W09.** The internal `status(wsid)` query compares the supplied WSID to the WAL reclamation, durability, and admission frontiers, in that order.

- **W10.** Status lookup does not require retention or lookup of individual change identity in the WAL layer.

- **W41.** Storage-unit durability events identify SUID and WSID; the WAL publishes an in-memory reclamation-frontier update for a contiguous eligible queue prefix, which may then be popped before metadata persistence.

- **W57.** SUID-specific range retrieval uses staging to select entries above reclamation through the requested upper bound, using retained payloads or WAL-file reads bounded by completed-write coverage.

- **W58.** Header and EOF WSIDs in file state locate candidate files; scanning selects records, so per-entry file offsets are optional.

- **W59.** Active retrieval retains safe access to its slots, payloads and files until finished; lifecycle synchronization mechanisms remain implementation-defined.

- **W60.** SU durability flags establish coverage per entry; the WAL maintains and publishes a volatile reclaimability frontier for the contiguous covered prefix, supplying in-memory progress for persistence through the separate metadata subsystem. SU read durability already implies WAL durability.

- **W61.** Frontier maintenance, metadata persistence scheduling / batching and publication mechanisms belong to the separate metadata / frontier specification; physical WAL disposal still requires the applicable persisted coverage.

### Physical representation and encoding

Primary clauses: [Section 3](#3-physical-wal-model), [Section 4.3](#43-rollover-and-successor-provisioning), [Section 8.6](#86-restart-file-index-selection), [Appendix A](#appendix-a-exact-binary-encoding).

- **W12.** Physical WAL filenames encode a `uint64` file index as 16 zero-padded lowercase hexadecimal digits followed by `.wal`.

- **W13.** Successive physical WAL files have consecutive, monotonically advancing indices within an active sequence, without wraparound; restart selection may reset numbering as specified in [Section 8.6](#86-restart-file-index-selection).

- **W14.** A completed physical WAL file ends with an explicit EOF seal and accepts no further WAL entries.

- **W22.** Every physical WAL file begins with a checksummed header identifying its format, file index and predecessor's last WSID.

- **W35.** All physical WAL files reside in one WAL directory and form one ordered file sequence.

- **W23.** Ordinary records are encoded as `'!' | wsid | suid | length | content | checksum`, with the checksum covering the header and content.

- **W24.** EOF markers are encoded as `'.' | last_wsid | checksum`; the repeated WSID must match the file's last validated ordinary record.

- **W25.** A sealed file's WSID range is `(header.previous_last_wsid, eof.last_wsid]`; consecutive files agree on the boundary WSID.

- **W27.** Binary integers are little-endian without padding; all checksums use the specified CRC32C encoding.

- **W28.** The soft file-size target defaults to 16 MiB, permits larger configured targets, and never splits ordinary records across files.

- **W32.** Initial file index is zero; restart file-index allocation state is volatile and resolved as specified in [Section 8.6](#86-restart-file-index-selection).

### Writing and durable publication

Primary clauses: [Section 4](#4-writing-synchronization-and-rollover).

- **W15.** Successor writes may be dispatched once predecessor sealing is dispatched, without waiting for its completion or synchronization; no further ordinary-entry writes may then be dispatched to the predecessor.

- **W16.** Advancing durability across a boundary requires durability of the required preceding prefix, including its EOF seal.

- **W29.** Batch formation is bounded by entry count and time; every durable batch publishes its covered durability frontier.

- **W42.** One dispatch worker and one completion worker serve the database WAL; completion is awaited and processed in dispatch order.

- **W43.** Per-file executors operate on bytes, own dispatched I/O buffers, and perform writing and required synchronization; actual I/O parallelism is not guaranteed.

- **W44.** Synchronized file state distinguishes dispatch, contiguous write completion, and established durability, and tracks header, outstanding-write, and EOF state.

- **W45.** The maximum number of in-flight batches is configurable independently of staging capacity and batch entry count.

- **W46.** Complete successful partial writes and resume interruptions with known progress. Failure of required WAL persistence causes a database crash.

### Preparation and physical retirement

Primary clauses: [Section 4.3](#43-rollover-and-successor-provisioning), [Section 7](#7-physical-file-lifecycle).

- **W19.** File existence, allocated size, and filename number do not establish recoverable WAL contents.

- **W20.** Normal-operation whole-file reclamation, removal or repurposing requires durable sealing, the strict reclaimability-frontier range condition, and the core reclamation-persistence requirements; startup disposal of files determined out-of-lineage has the exception in [Section 7.5](#75-exclusive-access-and-startup-exception).

- **W21.** Repurposing renames the old WAL file to a temporary filename, clears its contents under the preparation guarantees, and renames it to its target WAL filename; the old filename is durably retired before clearing. Startup purges recycling temporary files.

- **W26.** A prepared successor's complete header is finalized only once its predecessor's final WSID is known.

- **W31.** The prepared-file reserve count is configurable. A prepared file has no valid header, and installing its intended new header alone cannot make retained pre-existing records recoverable. Header clearing alone is sufficient only where retained records cannot pass validation against the new header's predecessor WSID; preparation includes space reservation only as configured.

- **W47.** Activation permits writes after completed preparation and header assignment; durability publication additionally requires durable required contents and the intended filename's directory entry, without mandating a separate activation flush.

- **W48.** Preparation's invalidation must survive any crash that preserves the new header.

- **W49.** Sealing dispatch triggers background reserve replenishment when below target. If a required successor is unavailable, writes to it stall until preparation finishes and trigger on-demand provisioning if none is ongoing, including with a zero reserve; outstanding I/O and completion handling continue independently.

- **W50.** Repurposing / whole-file reclamation and deletion are mutually exclusive per file and cannot overlap its ongoing writes, flushes or active physical-file retrieval reads.

- **W62.** Eligible files are repurposed while the prepared-file reserve is below its configured target, and otherwise deleted.

- **W63.** Preparation is oldest first by current filename index, one file at a time; no concurrent preparation is used.

- **W67.** Background physical-file cleanup rechecks eligibility on persisted reclamation advancement, durable sealing, and reader release of a file awaiting cleanup; eligible files are processed oldest-first under the reserve-based repurpose/delete policy. Wake-up and notification mechanisms are implementation-defined.

- **W68.** Concrete filesystem lifecycle procedures are implementation / platform-defined within the logical recycling sequence and must establish the specified crash-safety, durability-publication, reclamation-coverage and exclusive-access guarantees.

- **W69.** Deletion and repurposing of reclamation-covered prefix files proceed strictly oldest-first without overlapping complete operations or bypassing blocked earlier files; old-name retirement is durable before the next operation starts.

### Startup recovery

Primary clauses: [Section 8](#8-startup-recovery).

- **W17.** Recovery crosses a file boundary only after sequential validation reaches a valid EOF seal.

- **W18.** An incomplete or invalid tail terminates the ordinary recovery prefix; subsequent files cannot independently extend it.

- **W30.** Recovery validates strictly increasing record WSIDs, beginning above the header's predecessor WSID.

- **W33.** Startup consumes persisted reclamation and produces recovered durability, which initializes the admission frontier; alternative allocation schemes also restore any required additional persistent state before submissions.

- **W34.** Startup completes only after the complete captured span reaches SU read durability and persisted reclamation coverage; in-memory frontier progress alone is insufficient.

- **W51.** In-lineage and out-of-lineage denote established membership in the current valid WAL sequence, independently of durability or sealing; unexamined recovery contents have undetermined membership.

- **W52.** Recovery discovers from the earliest filename index and requires its valid header; an invalid first header yields an empty discovered lineage without searching later files.

- **W53.** Discovered in-lineage files have strictly consecutive indices, each successor equal to predecessor plus one; discovery never skips gaps.

- **W54.** Persisted reclamation filters the preliminary discovered prefix; it does not select a different scan starting point.

- **W55.** Durably eliminate excluded successors and truncate rejected tails before retiring any reclamation-covered prefix. Interrupted cleanup cannot expose rejected history. Remaining files, including reserves, form one consecutive sequence.

- **W56.** The recovered append position follows the last valid header, ordinary entry or EOF; a file ending in EOF remains closed. WSID continuity is retained independently of physical-file cleanup.

- **W70.** Any otherwise valid WAL file header declaring an unsupported format version causes database shutdown; startup checks all canonical WAL files before destructive recovery cleanup, regardless of recovered-lineage membership.

### Configuration defaults

Primary clauses: [Section 9.1](#91-configuration-defaults-and-constraints).

- **W64.** Batch entry-count, batching-delay, prepared-file reserve and in-flight batch defaults are implementation / distribution-defined; their WAL semantics and constraints remain normative. The file-size target defaults to 16 MiB.
