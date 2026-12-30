# convent-db Core Specification

## Last update

`2026-12-19T19:39:22+01:00`

Companion specification: [convent-db-wal-implementation-spec.md](./convent-db-wal-implementation-spec.md).

## Contents

- [1. Purpose and scope](#1-purpose-and-scope)
- [2. Basic model](#2-basic-model)
- [3. Ordinary change lifecycle and confirmations](#3-ordinary-change-lifecycle-and-confirmations)
- [4. Ordering and permitted overlap](#4-ordering-and-permitted-overlap)
- [5. Frontiers, durability, and retention](#5-frontiers-durability-and-retention)
- [6. WSID generation](#6-wsid-generation)
- [7. Recovery paths](#7-recovery-paths)
- [8. Scope limits and specification dependencies](#8-scope-limits-and-specification-dependencies)
- [Appendix A. Invariant review checklist](#appendix-a-invariant-review-checklist)

## 1. Purpose and scope

`convent-db` is a simple database for the Convent chat platform.

This document specifies the database-wide mutation protocol: admission, WAL submission and ordering, WAL durability, read availability, read durability, reclamation, startup recovery, and runtime admitted-change reconstruction. It also defines database directory ownership and the bootstrap procedure for creation and opening.

Storage types are abstract here. Their state, admission, recovery-application, and reconstruction rules belong to their storage-specific specifications. The ordinary protocol comes first; progress boundaries and identifier continuity then provide the context for recovery.

## 2. Basic model

The protocol distinguishes the logical storage unit, its readable and admitted state, and the WAL representations that retain its changes.

### 2.1. Storage units, changes, and readable state

**Storage unit (SU)** — an individual logical unit of database state and the unit targeted by changes and reads. A storage unit may be backed by one or more physical persistence units, such as multiple files. For example, a sequence storage unit may use both a data file and an index file. The storage unit, rather than any individual backing file, is the unit whose logical state participates in the storage-unit change lifecycle.

**Storage unit ID (SUID)** — a 64-bit unsigned integer identifying a storage unit within a database. Every WAL entry identifies its target storage unit by SUID. For CREATE and DELETE this is the unit being created or deleted. The [storage catalog](./convent-db-catalog-spec.md#4-wal-participation) maintains its descriptor under that same change.

**Change** — a WAL-managed modification of the state of a storage unit. A change participates in the storage-unit change lifecycle, while its corresponding WAL entry participates in the WAL change lifecycle.

**Admitted-change state** — the volatile storage-unit state representing changes that have completed admission but have not yet reached read availability.

**Read** — an operation that observes the state of a storage unit without changing it.

**Durability** — a property of information that guarantees it can be recovered after loss of volatile process state. Depending on the lifecycle stage, the durable information may be represented by the WAL or by the durable state of a storage unit.

### 2.2. WAL entries and WSIDs

**Write-ahead log (WAL)** — the database-wide log that manages submitted changes through WAL submission, WAL durability, and WAL reclamation. A successfully submitted change has a corresponding WAL entry in the volatile WAL staging area; once that entry reaches WAL durability, it is represented by the durable WAL. Each WAL entry contains the information necessary for recovery.

**Volatile WAL staging area** — volatile state owned by the WAL subsystem containing successfully submitted WAL entries that have not necessarily reached WAL durability.

**Durable WAL** — persistent WAL state containing WAL entries that have reached WAL durability.

A WAL sequence ID (`wsid`) is a 64-bit unsigned integer. The lowest valid WSID is `1`.

All storage units submit to the same WAL. Increasing WSIDs give the submission order of entries across the database.

### 2.3. Database directory ownership

On a local filesystem, `create_database` and `open_database` MUST open or create the persistent `db.lock` file at the database root and acquire an exclusive, nonblocking operating-system lock on it before examining the bootstrap file, inspecting directory contents, or accessing any other database state. `create_database` may create a missing root directory to reach the lock file. If another owner holds the lock, the operation returns `DatabaseInUse`.

The owner writes its PID to `db.lock` after acquiring the lock. The PID is diagnostic and may be stale or absent after a crash. A later process establishes ownership by acquiring the same operating-system lock.

The owner MUST hold the lock until all of its work on that database has stopped. For an open database, this includes recovery, ordinary operation, and shutdown. The operating system releases the lock when the last handle holding it closes, including on process exit. `db.lock` MUST stay in place across executions so that every contender locks the same file.

### 2.4. Database creation and opening

A valid `bootstrap.dat` at the database root marks completed creation. This immutable file contains the database format version, identity and checksum. The mutable WAL reclamation frontier lives in `reclamation.dat` at the same root. The [metadata specification](./convent-db-metadata-spec.md) defines both encodings and the reclamation protocol.

The database version determines the bootstrap layout, catalog pages and descriptors, and the common CREATE and DELETE encodings. The catalog stores no separate version. The WAL file header independently identifies the format of the WAL header, record envelopes and seals. An implementation patch that preserves the format requires no format version change.

For ordinary storage units, the catalog’s `(type_id, type_version)` selects the logical contract, physical representation, CREATE payload encoding, DATA body encoding and recovery behavior. The storage type defines how its CREATE payload initializes the unit. DELETE carries only the [catalog change](./convent-db-catalog-spec.md#4-wal-participation) after the operation tag. There is no generic component version or storage variant field. A type that needs a representation choice within a version defines its own attribute. [Cell](./convent-db-cell-spec.md) and [Sequence](./convent-db-sequence-spec.md) v1 define none.

While holding `db.lock`, the caller applies the following rules.

| State at the database root | `create_database` | `open_database` |
|---|---|---|
| Only `db.lock` is present | Begin creation. | Return an error. |
| A valid bootstrap file is present | Report that the database already exists, including on retry after a lost success response. | Read the database identity and proceed to [startup recovery](#71-startup-discovery-and-captured-recovery-span). |
| The directory contains other entries and the bootstrap file is missing or invalid | Return an error and preserve those entries. | Return an error before recovery and preserve those entries. |

`create_database` MUST make the initial catalog, zero reclamation frontier and WAL state durable, including the directory entries needed to reach it. It then writes and synchronizes the complete bootstrap file, atomically installs it at its final path, and synchronizes its parent directory before returning success.

### 2.5. Required persistence failures

For required WAL, metadata, catalog and storage-unit persistence, complete a successful short write by writing the remaining bytes. After an interruption, resume from the known position if progress is unambiguous. Never report completion for an incomplete operation.

If required persistence cannot complete or its outcome cannot be established, the database MUST terminate the execution. This includes storage exhaustion during a required write, an unrecoverable write error, and failed file or directory synchronization. Do not advance coverage based on the failed operation or convert an admitted change to a rejection. Restart uses ordinary recovery. This rule also applies during creation and recovery.

## 3. Ordinary change lifecycle and confirmations

The following account relates the two lifecycles. Its subsection order adds no happens-before edge; confirmation ordering follows the explicit guarantees in [Section 4](#4-ordering-and-permitted-overlap).

### 3.1. Two related lifecycles

A WAL-managed change participates in two related lifecycles:

- the **storage-unit change lifecycle**, which describes progression of the change through its target storage unit; and
- the **WAL change lifecycle**, which describes progression of the corresponding WAL entry.

The storage-unit change lifecycle consists of:

1. **admission**;
2. **read availability**;
3. **read durability**.

The WAL change lifecycle consists of:

1. **WAL submission**;
2. **WAL durability**;
3. **WAL reclamation**.

WAL submission, WAL durability, and WAL reclamation each proceed in increasing WSID order across the database.

The normal lifecycles are related by the following required ordering:

```text
WAL submission
happens-before
WAL durability
happens-before
read availability
happens-before
read durability
```

WAL submission occurs within admission rather than before or after admission as a separate storage-unit stage.

Failure recovery is part of lifecycle progression. Storage-unit admitted-change reconstruction and startup recovery are the recovery paths defined by this specification and are specified in [Section 7](#7-recovery-paths).

Confirmations are emitted by the component that owns the corresponding state transition.

### 3.2. Admission

Admission prepares a change to become part of its target storage unit's state.

Admission is evaluated against the storage unit's current readable state together with all preceding admitted changes to that storage unit that are not yet represented by its readable state. The state obtained by incorporating an admitted change on top of that state MUST preserve the declared invariants of the storage unit.

Admission validates the change and prepares its inputs before submitting the target SUID and a side-effect-free callback to the WAL. The callback takes a prospective WSID and returns the complete record content, including the operation tag. It may ignore the WSID when the content is independent of it.

Recovery processing of the WAL entry MUST produce the same logical storage-unit outcome required by the admitted change, including when the change has already become fully or partially durable.

Admission has exactly one ordinary terminal result: `admitted(wsid)` or `rejected(reason)`.

An operation may be rejected only before successful WAL submission, including when a WAL submission attempt is rejected atomically. A rejected operation MUST NOT leave admitted state that affects subsequent changes, does not receive a WSID, and does not enter the volatile WAL staging area or durable WAL.

`admitted(wsid)` MUST NOT be established before WAL submission succeeds.

If an admitted change affects admission of subsequent changes, the state established by that change MUST remain available to all subsequent admission processing until the change is represented by the readable state of the storage unit.

An earlier admitted change need not reach WAL durability or read availability before admission of a later change, provided the ordering guarantees in [Section 4](#4-ordering-and-permitted-overlap) are preserved.

Admission establishes all storage-specific state required to preserve the storage unit's ordering semantics.

#### 3.2.1. Atomic WAL submission within admission

WAL submission is atomic. The WAL supplies the prospective WSID to the callback during submission. Invoking the callback neither assigns a WSID nor establishes admitted state.

Successful WAL submission establishes the completed, immutable WAL entry in the volatile WAL staging area, assigns it the same database-wide unique WSID supplied to the callback, and returns that WSID to the submitting storage unit. WSID assignment and establishment of the staged WAL entry are part of the same successful WAL submission.

The completed entry MUST contain the information required to recover the change.

WAL submission MUST NOT fail partially. In ordinary operation, an attempt either succeeds as the atomic establishment described above or rejects the submission as a whole. Rejection MUST establish no WAL entry, allocate no WSID, and leave WSID-allocation state unchanged. A bounded volatile staging area MAY reject a submission because capacity is unavailable. Such a rejection permits the storage-unit admission attempt to return `rejected(reason)` and does not trigger storage-unit admitted-change reconstruction.

Allocation failures and other exceptional runtime faults remain distinct from ordinary submission rejection. An unsuccessful atomic submission establishes no entry or assigned WSID; handling of a resulting crash or degraded database state remains outside this specification. An exception after successful submission does not undo submission or permit ordinary rejection.

WAL submission MUST preserve the order defined in [Section 4.1](#41-ordering-scopes). Storage units may perform admission work concurrently. The implementation determines how their submissions enter WAL order.

Successful WAL submission makes the corresponding admission irrevocable. WAL submission MUST happen-before WAL durability of the submitted entry.

#### 3.2.2. `admitted(wsid)`

Emitted by the target storage unit when the operation has been validated, accepted, and its admission stage has completed.

#### 3.2.3. `rejected(reason)`

Emitted by the target storage unit when the operation cannot be accepted before successful WAL submission, including when the WAL rejects the submission attempt atomically.

A rejected operation is not registered in the volatile WAL staging area, does not receive a WSID, and does not enter the durable WAL.

### 3.3. WAL durability

A submitted WAL entry reaches WAL durability when it has been persisted such that the entry is recoverable after loss of volatile process state.

Only submitted WAL entries may reach WAL durability.

The transition to WAL durability MUST be atomic from the perspective of recovery. If persistence of a WAL entry is interrupted, recovery MUST observe the entry either as a complete, valid durable entry or as detectably incomplete or invalid. An incomplete or invalid entry MUST NOT be treated as durable.

It MUST be possible to validate the integrity of every durable WAL entry. The WAL representation MUST allow recovery to determine the WSID and target storage-unit ID of a durable WAL entry independently of validating the remainder of the entry.

Durability is established in WSID order under [Section 4.1](#41-ordering-scopes).

The WAL durability frontier advances to the WSID of the last entry in the durable prefix.

A durable WAL entry remains recoverable for a future startup recovery span until the persisted WAL reclamation frontier covers it. In-memory reclamation and volatile queue release alone do not remove the physical WAL recovery obligation.

Failure after successful WAL submission but before WAL durability is a database/runtime failure and MUST NOT cause the change to be treated as rejected.

#### 3.3.1. `wal-durable(wsid)`

Established by the WAL when the corresponding submitted record is durable. Confirmations MUST respect WAL durability order in [Section 4.1](#41-ordering-scopes).

Rejected operations have no WSID or WAL record and do not participate in WAL durability ordering.

### 3.4. Read availability

Read availability for a change is established when the complete logical state of the affected storage unit containing that change, or a newer state that subsumes it, is available in memory for reads.

A storage unit is a logical unit even when represented by multiple in-memory components or backed by multiple physical persistence units. Read availability MUST NOT be established until all in-memory components required to represent the corresponding logical state are ready. Reads MUST NOT observe a partially established storage-unit state.

A change MUST NOT reach read availability before its corresponding WAL entry is durable:

```text
WAL durability happens-before read availability
```

For changes affecting the same storage unit, read availability MUST be ordered by WSID as defined in [Section 4](#4-ordering-and-permitted-overlap).

Read availability is the point at which the changed logical state, or a newer state subsuming it, may be observed by reads initiated after that point.

### 3.5. Read durability

Read durability for a change is established when the complete logical state of the affected storage unit containing that change is durable.

A storage unit is the logical unit of read durability even when backed by multiple physical persistence units. Read durability MUST NOT be established until all physical persistence units required to represent the corresponding logical storage-unit state are durable.

Read availability of a change MUST happen-before its read durability.

Read durability therefore describes durability of the storage unit's logical state, not persistence of an individual change in isolation.

#### 3.5.1. `read-durable(wsid)`

Emitted by a storage unit when the change has reached read durability.

WAL durability of the change MUST happen-before `read-durable(wsid)`.

Read availability of the change MUST happen-before `read-durable(wsid)`.

For changes affecting the same storage unit, `read-durable(wsid)` confirmations MUST respect the read-durability ordering defined in [Section 4](#4-ordering-and-permitted-overlap), even when one physical persistence operation establishes durability for multiple changes.

### 3.6. Runtime WAL reclamation

A WAL entry is reclaimable only when the durable recovery state of the affected storage unit establishes that the entry is no longer required for recovery.

A WAL entry reaches runtime WAL reclamation when the in-memory WAL reclamation frontier advances through that entry, after storage-unit read durability covers the corresponding contiguous prefix. This permits volatile queue release and runtime `reclaimed` status, subject to active-user lifetime protection, without waiting for metadata persistence.

Exclusion from future startup replay and permission for physical WAL disposal use the persisted WAL reclamation frontier. Physical removal or repurposing MUST NOT discard WAL still required by that persisted boundary. Concrete frontier maintenance, persistence scheduling and publication mechanisms belong to their dedicated specification.

WAL reclamation MUST preserve WSID order under [Section 4.1](#41-ordering-scopes).

The in-memory reclamation frontier advances to the WSID of the last entry in the reclaimed prefix.

The persistence and retention consequences of reclamation are collected in [Section 5.4](#54-replay-exclusion-and-physical-retention).

## 4. Ordering and permitted overlap

Ordering constrains lifecycle progression and dispatch. It permits physical work and changes to overlap within the limits below.

### 4.1. Ordering scopes

For any two WAL entries `A` and `B` with `A.wsid < B.wsid`, the following order applies across the database.

- **WAL submission** — WAL submission of `A` MUST happen-before WAL submission of `B`;
- **WAL durability** — WAL durability of `A` MUST happen-before WAL durability of `B`;
- **WAL reclamation** — WAL reclamation of `A` MUST happen-before WAL reclamation of `B`.

Storage-unit lifecycle ordering is defined by WSID within each storage unit. For changes `A` and `B` affecting the same storage unit, where:

```text
A.wsid < B.wsid
```

the following storage-unit lifecycle stages are ordered by WSID:

- **admission** — admission of `A` MUST happen-before admission of `B`;
- **read availability** — read availability of `A` MUST happen-before read availability of `B`;
- **read durability** — read durability of `A` MUST happen-before read durability of `B`.

### 4.2. Physical work and recovery dispatch

The physical work used to establish a lifecycle stage need not itself execute or complete in WSID order except insofar as necessary to satisfy the corresponding happens-before guarantee. The mechanisms that maintain these relationships are implementation details.

Persistent storage-unit application of a change MUST NOT begin before the corresponding WAL entry has reached WAL durability. This applies to any persistent modification that could leave durable storage-unit state reflecting any part of the change.

Startup recovery and storage-unit admitted-change reconstruction MUST dispatch the entries selected for replay in increasing WSID order. For two entries `A` and `B` in that replay with `A.wsid < B.wsid`, dispatch satisfies the following relation.

```text
dispatch(A) happens-before dispatch(B)
```

This requirement orders dispatch only. Serialization and processing of dispatched changes are the responsibility of the target storage units and remain subject to the storage-unit lifecycle ordering guarantees above.

### 4.3. Permitted overlap

The protocol permits lifecycle progression for changes to overlap subject to the ordering guarantees defined in [Section 4](#4-ordering-and-permitted-overlap) and the cross-lifecycle ordering defined in [Section 3](#3-ordinary-change-lifecycle-and-confirmations).

An earlier admitted change need not reach WAL durability, read availability, or read durability before admission of a later change to the same storage unit. Each ordered lifecycle stage MUST nevertheless preserve the applicable per-storage-unit WSID ordering.

Changes affecting different storage units may reach read availability and read durability independently. Their WAL entries still follow the database-wide submission, durability, and reclamation order.

No additional protocol-visible storage-unit stage is defined between admission and read availability, and no additional protocol-visible WAL stage is defined between WAL submission and WAL durability.

## 5. Frontiers, durability, and retention

The WAL tracks a database-wide durability frontier and reclamation progress. Reclamation has an in-memory value and a persisted value.

Each frontier is a WSID. The sentinel `0` denotes the position before the first WAL entry.

### 5.1. Boundary meanings and consumers

| Boundary | Meaning and principal consumer |
|---|---|
| Durability frontier (D) | Established durable WAL prefix; its advancement is defined in [Section 5.2](#52-durability-frontier) |
| In-memory reclamation frontier (R) | Runtime reclaimed prefix; permits queue release with active-user protection |
| Persisted reclamation frontier (P) | Durable coverage of R; governs startup replay exclusion and physical disposal |

R/P advancement and persistence are defined in [Section 5.3](#53-reclamation-progress-and-persisted-coverage); startup resolution is defined in [Section 7.1](#71-startup-discovery-and-captured-recovery-span).

### 5.2. Durability frontier

The WAL durability frontier is the WSID of the last WAL entry that has reached WAL durability, or `0` if no entry has reached WAL durability.

Because WAL durability is ordered by WSID, a durability frontier of `N` establishes that every submitted WAL entry with a WSID less than or equal to `N` has reached WAL durability. The frontier MUST advance monotonically and MUST NOT advance beyond established WAL durability.

### 5.3. Reclamation progress and persisted coverage

The WAL reclamation frontier is the current in-memory WSID through which the contiguous WAL prefix has reached storage-unit read durability and runtime reclamation, or `0` if no entry is covered. It governs queue release and runtime `reclaimed` status; its publication does not itself establish metadata durability.

Because WAL reclamation is ordered by WSID, a reclamation frontier of `N` establishes that every WAL entry with a WSID less than or equal to `N` has been reclaimed. The frontier MUST advance monotonically and MUST NOT advance beyond completed WAL reclamation.

The persisted WAL reclamation frontier records durable coverage of the in-memory reclamation frontier and MAY lag behind it. Persisted coverage MUST advance monotonically, MUST NOT exceed established in-memory reclamation progress, and MUST be stored in independently validatable form without overwriting previously persisted frontier values. The [metadata specification](./convent-db-metadata-spec.md) defines periodic append, publication after synchronization and compaction by replacement. Queue release does not wait for each update to reach disk.

Required persisted reclamation-frontier coverage MUST be established before physical WAL storage made reclaimable by that coverage may be discarded. In-memory progress alone does not authorize physical disposal.

The WAL frontiers MUST satisfy

```text
persisted_reclamation_frontier <= reclamation_frontier <= durability_frontier
```

Queue release may follow the in-memory frontier; startup replay exclusion and physical disposal use persisted coverage.

### 5.4. Replay exclusion and physical retention

Once the persisted WAL reclamation frontier covers an entry, that entry no longer participates in a future startup recovery span. A runtime-reclaimed entry whose metadata coverage has not yet persisted may still be replayed after a crash. During startup recovery, the additional reclamation and persistence rules in [Section 7.2](#72-startup-application-and-completion-barrier) apply to the captured span.

Physical WAL disposal MUST preserve the WSID high-water requirements defined in [Section 6.2](#62-durable-history-and-restart-state). If disposing of an entry would remove the only durable representation of the greatest durable WSID, equivalent persistent WAL metadata MUST first preserve that information. Popping a volatile queue slot does not remove its retained durable WAL representation.

The companion WAL specification defines physical-file eligibility, reader protection, and cleanup order in its file-lifecycle chapter.

## 6. WSID generation

WSID generation preserves submission order across all storage units and the identity of durable entries across restarts.

### 6.1. Allocation constraints

WSID allocation MUST NOT wrap. Exhaustion of the representable WSID space leaves no valid WSID available for further WAL submission.

A WSID is assigned when WAL submission establishes a WAL entry. Every assigned WSID MUST be unique within the database. Two distinct durable changes MUST NOT have the same WSID, including across separate executions of the database.

WSIDs MUST increase in WAL submission order under [Section 4.1](#41-ordering-scopes).

The allocation mechanism is implementation-defined. A database-wide counter is one valid implementation.

Storage-unit admission MUST preserve the per-SU WSID order in [Section 4.1](#41-ordering-scopes). Its serialization mechanism is an implementation detail.

An operation rejected before successful WAL submission, including an atomically rejected submission attempt, does not receive a WSID and does not produce a WAL entry.

### 6.2. Durable history and restart state

At startup, the database MUST resolve sufficient WSID-generation state from durable WAL entries and persistent WAL metadata to ensure that no subsequently assigned WSID can collide with a WSID represented by durable database history.

At all times, the greatest durable WSID MUST be recoverable either from the WAL or from persistent WAL metadata. A WSID-generation scheme MAY require additional persistent metadata beyond this high-water mark.

When the WAL contains durable entries, its greatest valid durable WSID provides the current durable WSID high-water mark. If physical WAL disposal removes the final WAL entry carrying that information, equivalent metadata recording the greatest durable WSID represented by that history MUST first be persisted.

A WSID that existed only in volatile state and was lost in a crash MAY therefore be reused after restart if the configured WSID-generation scheme permits it. A WSID represented by durable database history MUST NOT be reused.

## 7. Recovery paths

Recovery has two scopes: database-wide startup recovery over durable WAL, and per-storage-unit admitted-state reconstruction at runtime. Runtime reconstruction may also use entries that have never reached WAL durability.

### 7.1. Startup discovery and captured recovery span

Startup recovery restores durable database state behind a database-wide barrier: database access operations are not accepted until it completes.

At startup, the database MUST use the most recent valid persisted reclamation frontier and initialize in-memory reclamation progress from it. Lost volatile progress may cause replay of changes already reflected in durable SU state.

The WAL implementation first discovers and validates the physical WAL lineage. Its discovery order and stop rules apply before reclamation filtering. Persisted reclamation is a logical replay-exclusion boundary; it MUST NOT be used to skip invalid older physical contents or select a different physical scan starting point.

The discovered valid sequence is then filtered to exclude entries at or below persisted reclamation. The final remaining entry's WSID is the recovered durability frontier. If none remains, recovered durability equals persisted reclamation.

Before retiring any reclamation-covered prefix files, complete the [WAL startup cleanup of rejected contents](./convent-db-wal-implementation-spec.md#85-interrupted-tails-and-recovery-cleanup). Another crash during cleanup must leave those contents excluded.

The **startup recovery span** consists of the discovered entries with WSIDs in `(P, D]`, where `P` is the persisted reclamation frontier and `D` is the recovered durability frontier. The span is empty when `P = D`. Physical discovery can begin before the first entry in the span.

WAL state following recovered durability is outside the ordinary startup recovery span and MAY represent incomplete durability establishment. Detection and handling of corruption affecting previously durable WAL is outside this specification.

### 7.2. Startup application and completion barrier

The startup recovery lifecycle applies to the captured startup recovery span as a whole:

```text
startup recovery span
    -> WAL dispatch
    -> storage-unit recovery application
    -> recovered state representing the complete span reaches read durability
    -> in-memory WAL reclamation of the complete span
    -> persisted reclamation coverage of the complete span
    -> startup recovery complete
```

Individual WAL entries in the startup recovery span are dispatched and recovery-applied as inputs to this span-level lifecycle. They do not individually traverse the ordinary read-availability and read-durability stages as part of startup recovery.

Every WAL entry in the startup recovery span MUST be dispatched to its target storage unit. Dispatch MUST preserve the ordering guarantees defined in [Section 4](#4-ordering-and-permitted-overlap).

A storage unit's recovery application is not ordinary admission and MUST NOT require the durable storage-unit state to satisfy the preconditions expected during ordinary change processing. Recovery application MUST be capable of restoring valid storage-unit state when a crash has left durable state partially updated or otherwise inconsistent with those ordinary preconditions. The storage-specific mechanics required to do so are defined by each storage specification.

Startup recovery does not repeat admission as a validity decision and MUST NOT re-reject a change represented by the startup recovery span for ordinary validation reasons.

The complete startup recovery span MUST be recovery-applied before startup recovery can complete. The recovered database state representing the complete startup recovery span MUST then reach read durability for every affected storage unit.

No entry in the startup recovery span may be reclaimed as part of startup recovery until the recovered database state representing the complete startup recovery span has reached read durability for every affected storage unit. After that point, WAL reclamation proceeds in WSID order until every entry in the startup recovery span has been reclaimed.

Startup recovery completes only when every entry in the captured startup recovery span has been recovery-applied, the recovered database state has reached read durability for every affected storage unit, and the persisted WAL reclamation frontier covers the captured span. An in-memory frontier update or queue release alone is insufficient to complete startup recovery. Database access operations remain blocked until that point.

If the startup recovery span is empty, these recovery-span requirements are satisfied trivially.

### 7.3. Runtime admitted-change reconstruction

Storage-unit admitted-change reconstruction restores volatile admitted-change state during an active database execution. After successful WAL submission, loss or unusability of that state when required for continued processing requires reconstruction before further writes or admission processing for that storage unit.

Reconstruction uses WAL entries targeting the storage unit, including entries present only in volatile staging whether or not they have reached WAL durability. Entries MUST be dispatched in WSID order under [Section 4.2](#42-physical-work-and-recovery-dispatch).

A storage unit MUST NOT accept writes or continue admission processing while reconstruction is incomplete. Reads MAY continue against already read-available state, subject to the ordinary read-availability guarantees; reconstruction MUST NOT expose partially reconstructed state to reads.

After reconstruction completes, subsequent admission processing MUST observe the reconstructed state as it would have observed it without the interruption.

The companion WAL specification defines range retrieval and lifetime protection. Storage-specific reconstruction and recovery-application rules belong to each storage specification.

## 8. Scope limits and specification dependencies

Companion responsibilities and scope limits are:

| Topic | Owner or present status | Core obligation retained here |
|---|---|---|
| Physical WAL representation, discovery, writing, and file lifecycle | WAL implementation specification | Recoverable entries, ordered durability, retained history, and startup span semantics |
| Storage-specific admission, recovery application, and reconstruction | Relevant storage specification | Preserve SU invariants and restore complete logical state, including partially updated durable state |
| Persistent metadata and frontier procedures | [Metadata specification](./convent-db-metadata-spec.md) | Validated bootstrap, monotonic persisted reclamation, durable coverage and WSID continuity |
| Previously durable WAL corruption | Outside the present core scope | Ordinary incomplete-tail recovery must not be presented as a complete corruption protocol |
| Required persistence failures | [Section 2.5](#25-required-persistence-failures) | Terminate on failed required persistence. Other exceptional runtime faults remain outside this scope. Successful submission remains irrevocable. |

## Appendix A. Invariant review checklist

The labels provide stable references to the invariants. The linked primary clauses give their full requirements and qualifications.

### Identity and ordering

Primary clauses: [Section 2.2](#22-wal-entries-and-wsids), [Section 4.1](#41-ordering-scopes), [Section 6](#6-wsid-generation).

- **C01.** Every submitted WAL entry has a database-wide unique WSID.

- **C02.** WAL submission is ordered by WSID.

- **C03.** WAL durability is ordered by WSID.

- **C04.** WAL reclamation is ordered by WSID.

- **C09.** All storage units in a database use one WAL.

- **C12.** WSIDs increase in database-wide submission order. Allocation MUST NOT wrap or reuse a WSID represented by durable history.

- **C14.** For changes affecting the same storage unit, admission is ordered by WSID.

### Admission and ordinary progression

Primary clauses: [Section 3](#3-ordinary-change-lifecycle-and-confirmations), [Section 4.2](#42-physical-work-and-recovery-dispatch).

- **C13.** Each storage-unit admission attempt terminates as either admitted or rejected in ordinary operation.

- **C15.** For changes affecting the same storage unit, read availability is ordered by WSID and is established only when the complete logical storage-unit state is available in memory; reads never observe a partially established storage-unit state.

- **C16.** For changes affecting the same storage unit, read durability is ordered by WSID and is established only when all physical persistence units required for the complete logical storage-unit state are durable.

- **C17.** Admission establishes all storage-specific state required to preserve the storage unit's ordering semantics.

- **C18.** WAL submission cannot fail partially: success atomically establishes the staged entry and assigns its WSID; ordinary rejection establishes neither and leaves WSID-allocation state unchanged. Bounded staging capacity may cause ordinary submission rejection; exceptional runtime faults remain distinct.

- **C19.** Successful WAL submission makes admission irrevocable and admission cannot thereafter terminate as rejected.

- **C21.** Rejected operations do not receive a WSID, do not enter the in-memory or durable WAL, and leave no admitted storage state.

- **C22.** For every submitted WAL entry, WAL submission happens-before WAL durability.

- **C23.** For every change in ordinary processing, WAL durability happens-before read availability.

- **C24.** For every change in ordinary processing, read availability happens-before read durability.

- **C25.** Persistent storage-unit application of a change does not begin before the corresponding WAL entry has reached WAL durability.

### Frontiers and retained history

Primary clauses: [Section 5](#5-frontiers-durability-and-retention), [Section 6.2](#62-durable-history-and-restart-state), [Section 7.1](#71-startup-discovery-and-captured-recovery-span).

- **C05.** The WAL maintains a monotonically advancing WAL durability frontier equal to the WSID of its last durable WAL entry, or `0` if none exists. At startup it is the final discovered valid WAL entry above persisted reclamation, or the persisted reclamation frontier if none remains. Physical discovery precedes reclamation filtering under the WAL implementation specification.

- **C06.** The WAL maintains monotonically advancing in-memory reclamation progress and persisted reclamation coverage. In-memory progress governs queue release and runtime status; persisted coverage governs startup replay exclusion and physical WAL disposal and is independently validatable without overwriting prior persisted values.

- **C07.** At startup, the database uses its most recent valid persisted WAL reclamation frontier.

- **C08.** Persisted reclamation coverage never exceeds in-memory reclamation progress, which never exceeds WAL durability.

- **C33.** WAL entries remain recoverable until the affected storage unit's durable recovery state no longer depends on them.

- **C34.** At all times, the greatest durable WSID is recoverable either from the WAL or from persistent WAL metadata.

- **C35.** A WSID represented by durable database history is never reused.

### Recovery and reconstruction

Primary clauses: [Section 4.2](#42-physical-work-and-recovery-dispatch), [Section 7](#7-recovery-paths).

- **C20.** After successful WAL submission, loss or unusability of volatile admitted-change state required for continued processing requires storage-unit admitted-change reconstruction before further writes or admission processing for that storage unit.

- **C26.** Recovery and reconstruction dispatch the selected entries in WSID order. The target storage units serialize and process the dispatched changes.

- **C27.** The startup recovery lifecycle applies to the startup recovery span as a whole.

- **C28.** The startup recovery span contains the discovered WAL entries with WSIDs above persisted reclamation through recovered WAL durability, inclusive of the upper bound.

- **C29.** Every entry in the startup recovery span is recovery-applied, the complete span reaches SU read durability, and persisted reclamation coverage reaches the complete span before startup recovery completes; in-memory progress alone is insufficient.

- **C30.** Database access operations remain blocked until startup recovery completes.

- **C31.** Recovery application does not repeat ordinary admission and must tolerate durable storage-unit states that may have been left partially updated or otherwise inconsistent by failure.

- **C32.** Storage-unit admitted-change reconstruction restores volatile admitted-change state from the current WAL state, including applicable entries in the volatile WAL staging area, and blocks writes and further admission processing until reconstruction completes.
