# ConventDB

## Last update

`2026-12-30T07:24:02+01:00`

ConventDB is a database designed for the Convent chat platform. Its Haskell
implementation is an experimental storage engine, exploring how to recover
independent pieces of state consistently after a crash.

A **Cell** holds one opaque byte string. A change is admitted by staging an
immutable record with a database-wide **WAL sequence ID** (WSID). The
**write-ahead log** (WAL) makes a contiguous global prefix of those records
durable. Admission, WAL durability, read availability and read durability are
separate milestones: a change becomes available to reads only after its WAL is
durable and its unit is ready in the required order. Ordinary processing makes
the complete logical state durable after it becomes visible. Different storage
units can advance independently, while WAL ordering and reclamation are global.

If a crash occurs after WAL durability but before durable Cell state installation,
startup can replay the retained record and reinstall the value. It persists the
reclamation frontier only after the whole recovered span is durable; physical log
removal also depends on the applicable reclamation permits.

The repository implements filesystem, metadata, WAL, catalog and Cell
components, and a startup recovery coordinator. It does **not** yet expose a
running database API: create and open return a recovery summary and release the
lock. The broader runtime and scheduling described in the design remain work
in progress.

- [Design and specification reading order](docs/README.md)
- [Build and test the Haskell implementation](haskell/README.md)
- Follow [Startup.recover](haskell/src/ConventDB/Startup.hs) through
  [WAL recovery](haskell/src/ConventDB/WAL/Recovery.hs),
  [catalog persistence](haskell/src/ConventDB/Catalog/Store.hs) and
  [Cell recovery](haskell/src/ConventDB/Cell/Recovery.hs). The
  [testDataAlone test](haskell/test/startup/Main.hs) checks that a durable DATA
  record restores a missing or corrupt Cell state file on reopen.
