# WAL integration and platform follow-ups

This file records work outside the WAL proof-of-concept scope. The canonical
specifications remain the design authority.

## Database integration

- Connect WAL workers to the database supervisor and exclusive ownership
  protocol. The caller must start and join all workers before releasing the
  database lock; the WAL service itself does not acquire that lock.
- Connect the replay callbacks and read-durability reports to real catalog and
  storage-unit implementations. The PoC does not implement those units, their
  scheduler, SUID allocation, or a complete database runtime.
- Add type-specific reconstruction and persisted tombstone cleanup when the
  corresponding storage units and catalog become available.

## Native persistence validation

- The simulated filesystem injects faults at operation boundaries. It does
  not model torn writes, partial persistence, spontaneous persistence, or a
  namespace mutation separated from its directory synchronization. A passing
  simulation therefore does not prove behavior for those physical outcomes.
  Use a crashable filesystem and native syscall fault seam when available.
- The PoC prepares empty files without optional physical-space reservation.
  Add and validate platform-specific reservation when capacity guarantees are
  required; until then a later WAL write can fail for lack of space.
- Previously durable WAL corruption is outside the current recovery scope.
  Add detection and repair policy only when the project specifies that work.
