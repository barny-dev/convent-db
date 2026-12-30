# ConventDB

## Last update

`2026-12-30T06:32:05+01:00`

ConventDB is a database designed for the Convent chat platform. Its Haskell
implementation is an experimental storage engine, exploring how to recover
independent pieces of state consistently after a crash.

A **Cell** holds one opaque byte string. A change receives a write sequence ID
(WSID) when admitted, and its record is appended to a **write-ahead log** (WAL).
In the intended protocol, admission, log durability, visibility to reads and
read durability are distinct milestones: a write is not visible merely because
it was admitted, and a durable log record need not yet have been installed in
the Cell's state file. If a crash happens between those last two events,
recovery can replay the retained record and install the value. The log must be
retained until the corresponding state is safely durable and reclamation permits
its removal.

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
