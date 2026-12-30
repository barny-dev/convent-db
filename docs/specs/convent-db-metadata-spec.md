# convent-db Database Metadata Specification

## Last update

`2026-12-13T19:45:19+01:00`

## 1. Scope

Two files at the database root serve different startup needs. `bootstrap.dat` identifies a completed database. `reclamation.dat` records how much WAL history recovery may exclude. Only the latter changes during normal operation.

The [Core specification](./convent-db-core-spec.md#23-database-directory-ownership) defines directory ownership and creation. The [WAL specification](./convent-db-wal-implementation-spec.md#62-runtime-and-persisted-frontiers) defines the frontiers. This document defines their persistent representation for database version 1. All integers use unsigned little-endian encoding without padding. Checksums use [CRC32C as defined by WAL Appendix A.1](./convent-db-wal-implementation-spec.md#a1-common-encoding-and-checksums). ASCII signatures occupy exactly eight bytes without a terminator.

## 2. Creating and opening a database

With `db.lock` held, generate a random 128-bit database identity once. Initialize the catalog, WAL and reclamation file, including the directory entries required to reach them. Make that state durable before publishing the bootstrap file by the [Core creation procedure](./convent-db-core-spec.md#24-database-creation-and-opening).

### 2.1. Immutable bootstrap

`bootstrap.dat` is exactly 32 bytes.

| Offset | Bytes | Field |
|---:|---:|---|
| 0 | 8 | ASCII `CVDBROOT` |
| 8 | 4 | Database format version, 1 |
| 12 | 16 | Opaque database identity, copied byte for byte |
| 28 | 4 | CRC32C of bytes 0–27 |

Check the signature, version, exact size and checksum before using the identity. An unsupported version prevents opening. Follow Core §2.4 for missing or invalid bootstrap state. Never regenerate the identity on open. The [Cell header](./convent-db-cell-spec.md#62-byte-encoding) carries these same identity bytes.

### 2.2. Initial reclamation state

Create `reclamation.dat` with a checksummed header whose base is zero and no entries. A valid header alone establishes its base as the persisted frontier. On an existing database, a missing or invalid header MUST fail startup. Never substitute zero or infer coverage from the oldest surviving WAL file.

## 3. Reclamation file

### 3.1. Header

| Offset | Bytes | Field |
|---:|---:|---|
| 0 | 8 | ASCII `CVDBRECL` |
| 8 | 8 | Base reclamation WSID |
| 16 | 4 | CRC32C of bytes 0–15 |

The base is zero at creation and the last persisted frontier at compaction. There is no separate generation field.

### 3.2. Appended entries

Entry `i` starts at `20 + 12 × i`, counting from zero.

| Relative offset | Bytes | Field |
|---:|---:|---|
| 0 | 8 | Reclamation WSID |
| 8 | 4 | Chained CRC32C |

Compute each checksum over exactly 20 bytes in this order.

```text
LE64(previous_wsid) || LE32(previous_crc) || LE64(current_wsid)
```

For entry zero use the header's base and stored header checksum. Thereafter use the immediately preceding entry's WSID and stored checksum. Each WSID MUST strictly exceed its predecessor. Values may skip intermediate frontiers.

## 4. Runtime persistence

The WAL establishes the contiguous eligible prefix `Q` from storage-unit read-durability reports. In-memory reclamation advances `R` only through that prefix. This file records completed reclamation. It never advances from eligibility alone. The ordering is `P ≤ R ≤ Q ≤ D ≤ A`, where `P` is persisted reclamation, `D` is WAL durability and `A` is admission.

Serialize appends and compaction. At each configured interval (one second by default for the proof of concept), perform the following steps.

1. Capture the current `R`. If it equals `P`, skip the write.
2. Append one entry for the captured value. A single append may cover several advances.
3. Synchronize the file, including the length needed to recover the entry.
4. Only after success publish that captured value as `P` and trigger the WAL cleanup eligibility recheck. An advance of `R` during the write waits for a later publication.

Queue release uses `R`. Physical WAL retirement, storage-unit removal and tombstone reuse depend on `P` and their other respective conditions. When the allocator resumes from recovered durability, the persisted frontier and retained WAL together preserve WSID continuity. No extra counter is needed for that allocator.

The proof of concept assumes an interrupted append leaves previously synchronized bytes intact. The checksum chain detects an invalid continuation. It cannot restore a damaged durable prefix. Required persistence failures follow [Core §2.5](./convent-db-core-spec.md#25-required-persistence-failures).

## 5. Startup and forced persistence

1. Follow [WAL discovery](./convent-db-wal-implementation-spec.md#83-sequential-discovery-and-stop-rules) before applying reclamation exclusion. Read and validate the reclamation header and scan entries in order. Stop at the first incomplete entry, checksum mismatch or non-increasing WSID. Never skip forward to find another valid entry.
2. The last accepted WSID, or the base if none was accepted, supplies `P`. Initialize runtime reclamation from it. Establish the filtered span `(P, D]` and perform the WAL pre-cleanup checks. An I/O error while reading required metadata is a startup failure.
3. During startup cleanup truncate any rejected reclamation suffix at the end of the validated prefix. Ensure the recovered prefix and required file length are durable before using that coverage to dispose of history. Apply the [WAL cleanup order](./convent-db-wal-implementation-spec.md#85-interrupted-tails-and-recovery-cleanup) to WAL files.
4. Apply the captured span and make the complete recovered state read-durable for every affected unit. Only then reclaim through the captured `D`. If `P < D`, force the append and synchronization immediately, without waiting for the timer. Database access remains blocked until persisted coverage reaches `D`. An empty span requires no duplicate entry.

For example, with base 40, valid entries 47 and 52 and an incomplete entry for 60, recovery uses 52. If recovered WAL durability is 65, replay covers the discovered entries in `(52, 65]`. After the global barrier permits reclamation, append 65 using 52 and its checksum as the predecessor.

## 6. Periodic compaction

Compaction bounds the length of the startup scan. Its trigger is implementation-defined. With appends excluded, capture `P` and write a new 20-byte header using that value as the base. Synchronize the temporary file, atomically replace `reclamation.dat` in the same directory and synchronize the directory before resuming appends.

The old file and the completed replacement represent the same frontier. Only the canonical path supplies recovery state. A leftover temporary file cannot authorize reclamation. The first subsequent append chains from the replacement header, including its newly computed checksum. Compaction never advances `P` or overwrites the active file in place.
