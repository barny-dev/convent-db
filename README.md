# ConventDB

## Last update

`2026-12-31T20:54:52+01:00`

ConventDB is a simple, specification-driven database built as a personal exploration of database internals and agentic software development.

The project follows a [specification-first approach](docs/README.md), defining the database's behavior, invariants and persistence protocols independently of any particular implementation language.

Its primary goal is to explore the techniques and trade-offs involved in building a database from scratch, including concurrency control, write-ahead logging, durable storage, crash recovery and data organization.

The implementation is agent-driven. Architectural decisions and specifications remain under human direction, while AI agents carry out implementation, testing and independent code review. The project also explores how to structure this collaboration to produce reliable, maintainable software with complex correctness requirements.

A longer-term ambition is for ConventDB to serve as the storage backend for **Convent**, an envisioned messaging and chat platform.

The first implementation is being developed in [**Haskell**](haskell/README.md).

## Architecture

A storage unit is an individual piece of database state; its storage type defines its data and behavior. The catalog has a special role: it tracks unit descriptors and lifecycle changes. Different storage types share the database's ordering and durability contracts while providing their own state and recovery rules.

A change is admitted by staging an immutable record with a database-wide **WAL sequence ID** (WSID). The **write-ahead log** (WAL) makes a contiguous global prefix of records durable. Admission, WAL durability, read availability and read durability are separate milestones. A change becomes available to reads only after its WAL is durable and its unit is ready in the required order. Ordinary processing makes the complete logical unit state durable after it becomes visible. Units can progress independently, while WAL ordering and reclamation are global.

For example, a crash may occur after a change is durable in the WAL but before its unit's state is durably installed. Startup uses retained log records and type-specific recovery rules to restore the state. It persists the reclamation frontier only after the whole recovered span is durable; physical log removal also depends on the applicable reclamation permits. See the [core specification](docs/specs/convent-db-core-spec.md) and [WAL guide](docs/specs/convent-db-wal-implementation-spec.md).

## Development methodology

The human directs architecture, chooses trade-offs and approves specification decisions. Agents can question assumptions and help draft specifications. A scoped implementation assignment translates agreed contracts into code and tests; a separate reviewer checks the current pull request against specifications, code, tests and CI. Findings lead to targeted corrections and re-review, and unresolved design questions return to the human. This process explores how to coordinate agent-driven work on software with demanding correctness requirements.

## Implementation status

The Haskell implementation provides filesystem, metadata, WAL, catalog and storage components, integrated startup recovery, and a supervised in-process session. The startup-only API returns a recovery summary after releasing ownership; the session API holds the lock until its workers stop and close completes. Ordinary database requests, scheduling, external request handling, a server and a CLI remain unimplemented. Components and the session lifecycle can be exercised programmatically or through their tests.

User storage types currently include:

- [Cell](docs/specs/convent-db-cell-spec.md): component implemented; ordinary live runtime is not.
- [Sequence](docs/specs/convent-db-sequence-spec.md): partially specified and planned, not implemented; recovery and persistence design remains open.

## Exploring the repository

- Start with the [design reading order](docs/README.md) for the specifications.
- [Build and test the Haskell implementation](haskell/README.md), including a cross-component startup recovery tour.
- Follow [Startup.recover](haskell/src/ConventDB/Startup/Internal.hs) through [WAL recovery](haskell/src/ConventDB/WAL/Recovery.hs) and its whole-span barrier for a common protocol example.
