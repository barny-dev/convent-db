# convent-db Sequence Storage Specification

## Last update

`2026-12-12T11:38:32+01:00`

## 1. Scope

This document specifies the `sequence` storage type for `convent-db`. The [catalog](./convent-db-catalog-spec.md) assigns Sequence `type_id = 2`. Its initial `type_version = 1` governs both persisted state and DATA encoding.

The sequence implements the storage mutation protocol defined by the convent-db core specification. In particular, its WSID-fenced `seqh` handling is a sequence-specific implementation of storage admission ordering; it is not part of the generic WAL mechanism.

---

## 2. Sequence model

A sequence is an append-only, offset-indexed sequence of entries.

The sequence head (`seqh`) starts at `0`.

An append increments `seqh` and uses the resulting value as the appended entry's offset. Therefore:

```text
initial seqh = 0
first append  -> offset 1, seqh = 1
second append -> offset 2, seqh = 2
```

Offset `0` is not assigned to an entry.

The generally visible `seqh` represents the highest generally visible sequence offset and, equivalently, the visible entry count.

---

## 3. Append admission

Admission of a sequence append validates whether the append can be accepted and establishes the next WSID-fenced sequence head.

For an admitted append at WSID `N`, the sequence establishes a fenced `seqh` derived from the latest preceding admitted sequence state before emitting:

```text
admitted(N)
```

For example:

```text
visible seqh = 100

wsid 41 admitted -> fenced seqh = 101
wsid 42 admitted -> fenced seqh = 102
wsid 43 admitted -> fenced seqh = 103
```

The admission barrier therefore establishes the happens-before relationship between consecutive sequence-head values:

```text
admitted(N) happens-before admission-attempt(N+1)
```

The append at `N+1` derives its sequence position from the state established by the admitted append at `N`, even if append `N` has not yet logically completed.

A rejected append MUST NOT consume a sequence offset or leave a fenced sequence-head value that affects later appends.

Once admitted, an append MUST NOT later fail application because the append itself is invalid. Any validation capable of rejecting the append belongs to admission.

---

## 4. Fenced sequence state

The sequence may contain multiple admitted but not yet generally visible states concurrently.

For example:

```text
generally visible:  seqh = 100
fenced @ wsid 41:   seqh = 101
fenced @ wsid 42:   seqh = 102
fenced @ wsid 43:   seqh = 103
```

These states preserve sequence ordering while allowing append processing to overlap.

The complete in-memory work for a later append may finish before an earlier append, but visibility and logical completion remain ordered by the core protocol.

---

## 5. In-memory application

After admission, the sequence performs the remaining in-memory work required by the append.

When that work is complete, the sequence emits:

```text
apply-complete(wsid)
```

Until logical completion, the resulting state remains fenced from ordinary sequence visibility.

Once the append is logically complete, its state may be unfenced in sequence order and the generally visible `seqh` may advance accordingly.

---

## 6. Backing storage

The sequence is backed by:

1. an ordered paged data file; and
2. a paged sparse index.

Pages are loaded into memory on demand.

### 6.1 Data pages

A data page contains a table of entry pointers growing from the beginning of the page and entry data growing backward from the end of the page.

The first entry on a page ends at the end of the page. Each subsequent entry is stored immediately before the preceding entry.

Conceptually:

```text
+-----------------------------------+
| page metadata                     |
| pointer[0]                        |
| pointer[1]                        |
| pointer[2]                        |
| ...                               |
|                                   |
|            free space             |
|                                   |
| entry 2                           |
| entry 1                           |
| entry 0                           |
+-----------------------------------+
```

### 6.2 Sparse index

The sparse index records the first sequence offset represented by each data page and is itself paged.

A sequence append may therefore modify both data-page state and sparse-index state.

---

## 7. Sequence durability

Sequence backing state associated with an append may become durable only after the append's WAL record is durable.

An append is `storage-durable(wsid)` only when all sequence backing state required to represent that append durably has been flushed.

The sequence persists a checkpoint WSID indicating the WAL position through which relevant sequence state is known to be durably represented by sequence backing storage.

The checkpoint must not advance beyond storage-durable state.

---

## 8. Recovery

Recovery replays durable sequence WAL records newer than the sequence's durable checkpoint state.

A replayed append represents an append that was already admitted before its WAL record became durable. Recovery therefore does not repeat ordinary append validation as a new admission decision.

The exact replay identity and idempotence mechanism are not yet specified.

### TODO

Define:

- WAL representation of an admitted sequence append;
- replay identity for sequence entries;
- idempotence when sequence backing state reached disk before the checkpoint WSID;
- page and sparse-index recovery details;
- checkpoint metadata format and atomicity.
