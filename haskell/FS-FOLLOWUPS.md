# Filesystem implementation follow-ups

This is implementation maintenance guidance, not a normative specification.

## Accepted PoC limitations

Each simplification limits the failures represented by `ConventDB.FS.Simulated`; it is acceptable for exercising higher-level call ordering in the PoC, but does not establish real storage behavior.

| Limitation | Consequence and trigger for revisiting |
|---|---|
| `call` injects faults at call boundaries, not at individual syscalls. | Internal partial progress and syscall errors are not modeled; add finer controls when testing recovery from failures inside a filesystem operation. |
| No torn writes, partial persistence or spontaneous persistence (`crash`, `sync`). | Some real persistence outcomes are absent; extend the model or use a crashable filesystem when validating physical recovery assumptions. |
| Namespace mutation and synchronization are atomic (`open`, `rename`, `remove`, `mkdir`, `rmdir`). | A mutation followed by a failed directory sync cannot be simulated; revisit when recovery must test that intermediate state. |
| `injectFault` selects a global operation name and occurrence. | It cannot target a specific file reliably under concurrency; add selectors when concurrent tests require deterministic per-file faults. |
| File nodes use dense `ByteString` storage and unreachable nodes are retained (`nodes`, `writeFileAt`, `remove`). | Large sparse files consume memory and repeated churn retains nodes; revisit when simulation workloads require large offsets or long-running churn. |

## Deferred correctness and integration work

| Item | Limitation, consequence, reason and trigger |
|---|---|
| Crash isolation (`Simulated.call`, `restart`) | Old workers holding the same FS record can issue path operations after restart, contaminating the new execution. The intended harness must cancel and join all workers and finish cleanup before restart; cleanup exceptions can also obscure `SimCrash` during unwinding. Execution supervision is outside this FS change; revisit epoch-bound records and exception preservation if the harness cannot enforce isolation or reliably report the crash. |
| Database root creation (`Linux.newLinuxFS`) | The metadata layer implements bootstrap encoding, validation and installation. The future database creation coordinator must provision the root and synchronize its parent directory; database ownership and complete creation orchestration remain deferred. |
| Handle diagnostics (`Simulated.getHandle`) | Handle-based `FSException`s lack the original path, making failures harder to diagnose. The PoC does not require that metadata; add it when debugging or consumers require path-specific diagnostics. |

## Deferred test coverage

### Native filesystem tests

Simulator call-level faults cannot exercise failures inside native operations. The following cases remain unverified; incorrect handling could lose data or falsely report success. A native syscall test seam is outside this change. Add focused native tests when that seam or an equivalent controlled environment is available.

| Missing coverage | Relevant code and specific risk |
|---|---|
| Positive short transfers | `Linux.readFileAt`, `Linux.writeFileAt`: buffer and offset advancement could skip or duplicate bytes. |
| EINTR and retry positioning | `Native.readAt`, `Native.writeAt`, `cbits/fs.c`: retry could use the wrong position. |
| Zero-progress writes | `Linux.writeFileAt`: an unhandled zero could loop or report success. |
| Read errors versus EOF | `Linux.readFileAt`: an error could be mistaken for a valid end of file. |
| Partial write followed by space exhaustion | `Linux.writeFileAt`: a written prefix and failure must be reported correctly. |
| File synchronization failure | `Linux.sync`: callers must see failure instead of assuming durability. |
| Directory synchronization failure after mutation | `Linux.syncParent`, `move`, `open`, `mkdir`, `remove`: a visible mutation must not be reported durable after sync fails. |
| Synchronization after retry of completed removal | `Linux.remove`: an already absent entry still needs its parent synchronized before success. |

### Database acceptance tests

These behaviors cannot be validated by filesystem tests alone. Their components are not implemented here; add each test with the relevant component or integration milestone.

| Missing coverage | Consequence and trigger |
|---|---|
| Full ownership and PID protocol | Contention, owner death and PID handling remain unverified; test when database ownership/bootstrap is implemented. |
| WAL durability publication and ordering | WAL tests exercise ordered completion and a Linux end-to-end write. Native fault injection and controlled cross-file sync ordering remain to be tested when a native syscall seam is available. |
| Cell truncation and persistence | A shorter persisted value might retain a stale suffix; test when the Cell writer exists. |
| Reclamation file compaction | The metadata suite covers ordinary replacement and later append on Linux and the simulator, plus simulator call-boundary crashes during replacement. Native power-loss behavior and simulator limitations remain outside this test. |
| WAL recycling and retirement | Simulator tests exercise retirement gates and an interrupted recycle. Native power-loss outcomes remain unverified; test with a crashable filesystem. |
| Repeated crashes during recovery | WAL simulator tests exercise selected interrupted cleanup and restart cases. Extend these to native power-loss outcomes when a crashable filesystem is available. |
| Cross-language interoperability | Implementations might disagree on ownership, bytes or recovery; test when a second implementation is available. |
