# convent-db Storage Catalog Specification

## Last update

`2026-12-19T19:39:22+01:00`

## 1. Scope

The **storage unit catalog** is the built-in store of descriptors for the database’s persistent storage units. The core locates the catalog directly at bootstrap. The catalog has no SUID and no entry in its own map.

The catalog implements creation, deletion, and discovery. Each lifecycle change belongs to the affected storage unit and follows the mutation, WAL, durability, and recovery protocol of the [core specification](./convent-db-core-spec.md).

---

## 2. Bootstrap role

Every database contains exactly one storage catalog.

The core MUST be able to locate and open the catalog without consulting another storage. Its existence therefore does not depend on the contents of the catalog itself.

At startup the core uses the catalog to bind the captured records to their storage implementations.

1. Open the catalog at its bootstrap location and dispatch the captured WAL span in increasing WSID order.
2. Recover the catalog effects of CREATE and DELETE. Enumerate active descriptors and retained tombstones.
3. Use active descriptors and retained tombstones to bind the required storage implementations. Finish each unit’s creation or deletion work and apply its retained DATA in WSID order. A deleted unit can receive DATA in recovery. A tombstone may still occupy its slot after durable physical removal. When its DELETE is covered by persisted reclamation and no retained records target that unit, startup need not open its former files.

If the running database loses the catalog’s in-memory admission state, it MUST terminate that execution. On restart, the database recovers the catalog through ordinary startup WAL replay.

---

## 3. Catalog contents

Each occupied slot identifies a storage unit by SUID, type ID, type version and creation WSID. A tombstone also identifies its DELETE. The descriptor selects the storage implementation and locates the unit. It holds no CREATE payload.

Each type owns its files under `su/` relative to the database root. The type defines a single CREATE payload and how to initialize the unit from it. The catalog treats those bytes as opaque. If the type requires immutable opening configuration, it stores that configuration in its own header. A type must be able to apply its redo without first reading bytes that the redo replaces.

### 3.1. Storage types

The following `uint32` assignments are permanent. Type ID zero is reserved. Each type starts at version 1. Version zero is reserved.

| type_id | Type | Initial type_version (uint32) |
|---:|---|---:|
| 1 | [Cell](./convent-db-cell-spec.md) | 1 |
| 2 | Sequence | 1 |

CREATE and the resulting descriptor carry the same pair. Tombstones preserve it for replay. Creation and opening MUST reject unknown types and unsupported versions. Recovery uses the exact pair from the recovered descriptor or tombstone to decode the CREATE payload and DATA body. The catalog itself has no type ID or type version.

Checkpoint state for ordinary storages is not maintained centrally by the catalog. Each storage owns and persists the recovery/checkpoint state required by its storage specification.

### 3.2. Physical representation

Database version 1 stores the paged map in `catalog/catalog.dat` relative to the database root. Page IDs start at zero. Page `p` begins at byte offset `p × 4096`.

Page 0 is dedicated to metadata (META). Only META carries the eight-byte catalog signature. META stores the allocated page count, including META. The database identity remains in bootstrap metadata and MUST NOT be stored in the catalog. A new catalog contains two pages, META and one empty descriptor page. The recovered count determines the allocated extent. Readers MUST ignore any trailing bytes beyond that extent.

All other allocated pages hold descriptors. Each 4,096-byte descriptor page contains a 64-byte header and 63 fixed 64-byte slots. Every catalog page, including metadata, MUST carry a CRC32C checksum using the parameters in [WAL Appendix A.1](./convent-db-wal-implementation-spec.md). Compute each catalog checksum from that page’s bytes alone, excluding the checksum field. Validate the checksum before trusting stored page contents. Catalog and storage unit v1 binary fields use unsigned little-endian integers without implicit padding.

META occupies page 0 and has its own layout.

| Offset | Field | Bytes |
|---:|---|---:|
| 0 | ASCII `CVDB-CAT` without a terminator | 8 |
| 8 | Allocated page count, including META | 8 |
| 16 | Reserved, zero | 4,076 |
| 4,092 | CRC32C over bytes 0–4091 | 4 |

Each descriptor page begins with this header.

| Offset | Field | Bytes |
|---:|---|---:|
| 0 | Page ID | 8 |
| 8 | Reserved, zero | 52 |
| 60 | CRC32C over bytes 0–59 followed by bytes 64–4095 | 4 |

The page ID MUST match the page’s position in the file. Neither page layout stores a page WSID.

### 3.3. Descriptor slots

Slot `i` (0 through 62) starts at byte `64 + 64 × i` within its page. Field offsets below are relative to the slot.

| Offset | Field | Bytes |
|---:|---|---:|
| 0 | SUID | 8 |
| 8 | Storage type ID | 4 |
| 12 | Storage type version | 4 |
| 16 | `creation_wsid` (CREATE for this SUID) | 8 |
| 24 | `deletion_wsid` | 8 |
| 32 | State (`FREE = 0`, `ACTIVE = 1`, `TOMBSTONE = 2`) | 1 |
| 33 | Reserved, zero | 31 |

A FREE slot MUST consist of 64 zero bytes. An ACTIVE slot stores its `creation_wsid` and a zero `deletion_wsid`. A TOMBSTONE retains the original identity, type and `creation_wsid` and records the `deletion_wsid`. Writers MUST zero all reserved bytes in catalog pages and descriptors. Readers MUST check these bytes and reject nonzero values during validation.

### 3.4. Allocation and reuse

At startup, rebuild the in-memory free-slot bitmap from the recovered descriptor pages. The bitmap tracks FREE slots. A tombstone stays occupied until a CREATE replaces it under Section 6. During the same scan, rebuild the in-memory SUID index for ACTIVE entries and tombstones. Keep the packed catalog pages resident. A descriptor can be looked up without opening the unit's files.

Use an available slot on an existing page before extending the catalog. If no FREE slot or eligible tombstone is available, append one descriptor page at the current page count and increment the count in META. Version 1 neither shrinks nor compacts the catalog.

### 3.5. Lookup and enumeration

Lookup by SUID and enumeration read coherent snapshots of the catalog. Enumeration returns ACTIVE descriptors in SUID order. A lookup can open the unit lazily. Validate stored identity, type and opening metadata against the catalog and bootstrap before using the stored state. Coordinate access with the unit's lifecycle gate, including when a reference was obtained earlier.

Successful DELETE admission immediately makes lookup report absence under Section 6. Enumeration can still include the descriptor until publication of the tombstone. A snapshot grants no right to bypass the gate. Publish readable catalog changes in lifecycle-record WSID order after their WAL durability and the required unit state is ready.

---

## 4. WAL participation

The database version determines the common operation tags and the layout of catalog changes. Each storage type version defines the encoding of its CREATE payload and DATA body. None carries a separate payload format version.

Each ordinary WAL record carries the affected unit’s SUID in its outer header. The first byte of `content` identifies the kind of change. `0x00` is unassigned. Recovery can recognize lifecycle records before opening the unit’s storage type.

| `content[0]` | Kind | Target in the WAL header | Effect |
|---|---|---|---|
| `0x01` | `CREATE` | The new unit’s SUID | Install its descriptor in the selected slot and initialize the unit. The assigned WSID becomes `creation_wsid`. |
| `0x02` | `DELETE` | The deleted unit’s SUID | Replace its descriptor with a tombstone carrying the `deletion_wsid`. |
| `0x03` | `DATA` | The existing unit’s SUID | Apply the operation defined by its storage type. |

The catalog supplies the target slot and resulting descriptor page for CREATE and DELETE. On growth, the resulting META page is also part of the catalog’s CREATE change. The common storage encoding combines these fields with the operation tag and, for CREATE, a length and the storage type’s payload. DELETE has no storage-specific payload. DATA consists of the tag followed by the storage type’s change bytes.

Admission submits one WAL entry for each change. CREATE, DATA, and DELETE for a unit follow its WSID order. A lifecycle change reaches read durability only after its required catalog and unit state are durable. When different SUIDs change the same catalog page, its persisted contents MUST preserve those changes in WAL order.

### 4.1. Lifecycle record content

CREATE and DELETE start with the following fields in `content`. The outer WAL header supplies the target SUID and WSID.

| Offset | Field | Bytes |
|---:|---|---:|
| 0 | `kind` | 1 |
| 1 | `target_slot` (0–62) | 1 |
| 2 | Complete descriptor page after the change | 4,096 |

DELETE ends here. Its content length is exactly 4,098 bytes. CREATE continues at offset 4,098.

| Offset | Field | Bytes |
|---:|---|---:|
| 4,098 | `payload_length` (N), unsigned little-endian uint32 | 4 |
| 4,102 | `payload_bytes` defined by the storage type | N |
| 4,102 + N | Complete META page after growth, only when allocating a new descriptor page | 0 or 4,096 |

CREATE content occupies `4102 + N` bytes, plus 4,096 on growth. Use checked arithmetic and bound N by the remaining content before reading the payload. Pass exactly N bytes to the storage type for decoding. A zero-length payload is valid if the type permits it. The internal structure of those N bytes belongs entirely to the storage type.

After the payload, zero bytes indicate an existing page and exactly 4,096 bytes indicate growth. Reject any other remainder. On growth the new descriptor page ID MUST equal the allocated page count in the included META image minus one.

Read the page ID from the descriptor page header and the unit’s identity, type, type version and lifecycle WSIDs from the selected slot. The slot’s SUID MUST equal the outer SUID. CREATE installs an ACTIVE descriptor with `creation_wsid` equal to the record WSID and `deletion_wsid = 0`. DELETE installs a TOMBSTONE preserving the original SUID, type, type version and `creation_wsid`, with `deletion_wsid` equal to the record WSID.

**Implementation hint (Haskell).** The catalog defines `CatalogCreate` and `CatalogDelete`. Only `CatalogCreate` can include a META image. The common codec encodes that image after the bounded payload, keeping it outside the storage type’s decoder. Here `Codec a` pairs an encoder and decoder for values of type `a`.

```haskell
data CatalogCreate = CatalogCreate Slot DescriptorPage (Maybe MetaPage)
data CatalogDelete = CatalogDelete Slot DescriptorPage

data Content create change
    = Create CatalogCreate create
    | Delete CatalogDelete
    | Data change

data StorageCodecs create change = StorageCodecs
    { createCodec :: Codec create
    , changeCodec :: Codec change
    }
```

### 4.2. Constructing the page images

Select the slot and prepare the inputs from the latest admitted catalog state. Each affected page MUST include all preceding admitted changes to that page, including changes for other SUIDs that are still awaiting WAL durability.

The side-effect-free callback uses the prospective WSID to set the selected slot’s `creation_wsid` or `deletion_wsid`, computes the checksums of the resulting pages and returns the complete content above. The WAL computes its own checksum over the framed record. The embedded pages are ready to write byte for byte. No fields are patched after admission.

Only successful submission installs the change in the admitted map. Rejection leaves the slot, page count, index and access gate unchanged.

### 4.3. Catalog persistence

Persist CREATE and DELETE individually in increasing WSID order. Once the record is WAL-durable, perform the following steps for its catalog effects.

1. Write the record’s complete descriptor page at byte offset `page_id × 4096`.
2. If the record includes META, write that complete page at offset zero.
3. Synchronize the catalog file, including any required file-size metadata, before starting the next lifecycle record.

A growing CREATE writes both pages before the same synchronization. Never combine records or substitute a newer image of a shared page. Catalog synchronization covers only the catalog effects of the change. The unit’s other read-durability obligations still apply. WAL writing retains its own batching rules.

### 4.4. Startup replay

At startup the database dispatches the captured span in WSID order. The catalog uses lifecycle records to recover descriptors before ordinary storages are opened. The catalog can locate the page images and retain the CREATE payload bytes before binding a storage implementation.

Apply every captured CREATE and DELETE in increasing WSID order, including successive records for the same page. Validate the embedded page checksums and layout, then use those exact bytes independently of the old contents at the destination. Validate pages untouched by the captured span from disk. Persist each lifecycle record using the same ordered writes and synchronization as during normal operation. Process every logical creation and deletion even when a later record replaces the same page.

The recovered map determines the implementation for each SUID. Apply the records for that identity in WSID order. Retain the CREATE payload through recovery even if a later record replaces the entire descriptor page. When CREATE and later DATA are both present, the resulting state MUST include the later changes. Never reinstall the initial state over the result of DATA replay. For [Cell recovery](./convent-db-cell-spec.md#91-startup), a captured CREATE or DATA supplies the complete state without consulting the prior file contents.

The database-wide [startup barrier](./convent-db-core-spec.md#72-startup-application-and-completion-barrier) applies across the entire captured span. Catalog page synchronization cannot release the corresponding WAL while required unit effects are outstanding.

---

## 5. Creation

Database creation initializes the empty catalog described in Section 3.2. The SUID allocation policy is unspecified.

The [core specification](./convent-db-core-spec.md#23-database-directory-ownership) defines database directory ownership, bootstrap publication, and retry behavior.

### 5.1. Admission

Validate the requested type and version. The selected storage implementation MUST validate its creation input before WAL submission. Obtain a fresh SUID and choose a slot in the latest admitted map. Submit one CREATE under that SUID as described in Section 4. Publish the admitted reservation and index change before the next competing selection. A repeated CREATE is a separate operation. Rejection leaves the previous slot intact.

### 5.2. Visibility and durability

After CREATE reaches WAL durability, make the descriptor and complete initial readable unit state available together. A lookup MUST NOT expose a descriptor before the unit is ready to read. Ordinary updates may then be admitted, even if physical initialization is still in progress.

Serialize initialization with later persistence for this identity. CREATE reaches read durability only when the catalog changes, unit identity, initial state or a complete later state that subsumes it, and required filesystem namespace are all durable. An initialization retry MUST NOT replace a later installed state with the initial value.

### 5.3. Internal operation results

A successful CREATE identifies the new SUID and creation WSID. A successful DELETE identifies the deletion WSID. Both allow the caller to observe WAL durability, read availability and read durability. A rejected operation has no assigned WSID. An admitted result alone does not establish visibility or durability. Signatures, handles, progress receipts and error names are implementation choices.

---

## 6. Deletion, retained tombstones, and slot reuse

Serialize DELETE admission with reads and update admission for the target unit. Successful DELETE admission blocks new reads and write admissions immediately. An operation queued before the cutoff but still awaiting admission has no reservation. Rejection leaves access unchanged. Earlier protected reads may finish. Earlier admitted changes continue through WAL processing, application and persistence.

Once DELETE is WAL-durable and the unit's preceding changes have reached read availability, publish the tombstone in the readable catalog. DELETE reaches read durability only after the earlier unit changes are read-durable and the catalog has synchronized the tombstone. Physical removal is a separate step.

From successful DELETE admission, ordinary lookup by SUID MUST report the same absence as for an unknown SUID. A repeated delete by SUID MUST be rejected for that same reason. These results apply even while a readable snapshot still contains the descriptor and continue after physical cleanup and slot reuse.

If the implementation supplies reusable references, new reads and updates through a reference obtained before DELETE admission MUST report that the referenced unit was deleted. Such a reference stays bound to its original unit for its lifetime within that database execution.

**Implementation hint.** An internal API could return `NotFound` from `lookup(suid)`, `Rejected(NotFound)` from `delete(suid)`, `UnitDeleted` from `read(handle)` and `Rejected(UnitDeleted)` from `update(handle, …)`. Implementations may choose their own signatures, reference representations and error names.

Logical deletion MUST retain an internal catalog tombstone while the deleted identity can still be a target of startup replay. The tombstone MUST retain the deleted SUID, its `deletion_wsid`, its type ID, type version and creation WSID so recovery can bind the original implementation. Ordinary catalog lookup does not expose the deleted storage, but recovery target lookup MUST include retained tombstones.

Retained preceding updates MUST be dispatched to that recovery-only implementation and recovery-applied without failing merely because the storage is logically deleted. The ordinary deletion access gate MUST NOT reject recovery application, and applying those updates MUST NOT reactivate the catalog entry.

Let `deletion_wsid` be the WSID assigned to DELETE and `P` the database’s persisted WAL reclamation frontier. Physical removal and slot reuse both require

```text
P >= deletion_wsid
```

At equality, DELETE and every earlier change for that SUID are excluded from future startup replay. A runtime reclamation frontier ahead of `P` cannot authorize physical removal or slot reuse.

For example, suppose the durable WAL contains an update to unit U at WSID 40, a change to unit V at 41, and DELETE(U) at 42. With `P = 39` and `D = 42`, recovery dispatches all three in order and uses the tombstone to identify U for its update. With `P = 41`, only DELETE remains in the span. At `P = 42`, all three are excluded from replay. If cleanup then completes and CREATE(W) at WSID 43 takes U’s old slot, that record targets W. Replay from `P = 42` through `D = 43` installs W in the recorded slot.

Physical removal requires a durable tombstone and exclusive access to the old unit’s files. Removal of the files and the required directory changes MUST be durable before its slot can be reused. Until a later CREATE claims the slot, the tombstone stays in the catalog.

CREATE for a fresh SUID may replace the eligible tombstone directly. Selection and reservation use the latest admitted slot state, so competing creations cannot both acquire it. Rejection leaves the tombstone in place. The successful CREATE is the sole WAL mutation that reuses the slot. If a crash loses that CREATE before WAL durability, the old tombstone remains. If the CREATE is in the recovery span, redo installs its descriptor at the recorded slot without selecting a slot or checking eligibility again.

---

## 7. Invariants

1. Every database has exactly one built-in storage catalog. It has no SUID.
2. The catalog can be located and opened without consulting another storage.
3. Ordinary persistent storages are discoverable from catalog state.
4. The catalog is recovered before its contents are used to discover ordinary storages.
5. CREATE, DATA, and DELETE target the affected storage unit’s SUID.
6. The catalog does not serve as the authoritative checkpoint store for ordinary storages.
7. A durable DELETE covers a WAL prefix containing all earlier changes to the deleted storage unit.
8. Retained tombstones provide recovery targets for deleted storages without making them available to ordinary access.
9. A CREATE may overwrite a tombstone only with a fresh SUID, after persisted WAL reclamation covers its DELETE and exclusive physical cleanup is durable.
