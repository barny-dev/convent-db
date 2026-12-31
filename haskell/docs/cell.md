# Cell — Haskell implementation notes

## Last update

`2026-12-31T20:54:52+01:00`

The [Cell specification](../../docs/specs/convent-db-cell-spec.md) defines the language-independent design. These notes describe obligations of callers of the Haskell implementation. Shared startup, filesystem and runtime obligations are in the [engineering notes](engineering.md).

[Cell.Codec](../src/ConventDB/Cell/Codec.hs) binds a validated Cell descriptor to the database identity
and owns the v1 CREATE, DATA and state-file encodings. [Cell.State](../src/ConventDB/Cell/State.hs) models the
admission and publication turn; [Cell.Store](../src/ConventDB/Cell/Store.hs) performs complete-file I/O; and
[Cell.Recovery](../src/ConventDB/Cell/Recovery.hs) provides separate startup redo and runtime reconstruction.

The caller serializes each Cell's admission, deletion, publication and file jobs.
Prepare a write before WAL submission, discard it if submission is rejected or
must wait, and commit its assigned WSID before releasing that admission turn. `planContent`
returns complete common DATA content, ready for the WAL builder.
Protect a successful submission and state installation from asynchronous
cancellation. The supplied publication boundary must include WAL durability and
catalog CREATE readiness. Keep the deletion gate shared with the catalog: closing
it prevents new access but does not discard earlier pending or file work. Preserve
owned read snapshots held before deletion.

File installation is serialized by the caller using `selectInstall` and
`completeInstall`. On required persistence failure or an uncertain outcome, the
supervisor must stop database execution: do not report progress, accept new
ordinary work, or turn admitted work into a rejection. `failInstall` only clears
bookkeeping for safely aborted jobs or isolated test/recovery bookkeeping; it
does not authorize live retry. Namespace retries remain available after restart.
A selected WSID is not reportable until the caller confirms catalog CREATE
persistence. Startup recovery instead folds every captured input, installs the
final state without ordinary receipts, and participates in the whole-span
barrier. Before runtime reconstruction the caller pauses admission and obtains
protected decoded inputs through the retained last admission handle. Finish or
abort any in-flight file job before restoring the state, and retain the last
completed file WSID and catalog CREATE completion for `restore`. A
`WAL.Entry.entryFrame` contains framed bytes, not a Cell DATA body: decode the
frame using `WAL.entryContent`, then decode common content and the Cell body.
Keep reads blocked during lost-state restoration until required eligible
publication has caught up through the previously available state. Preserve any
admitted deletion cutoff across reconstruction. Runtime reclamation, exclusive removal, lifecycle routing and worker scheduling remain the caller's responsibilities. Startup recovery and eligible tombstone cleanup are wired as described in the [startup notes](engineering.md#startup-and-recovery).

## Evidence

[Cell tests](../test/cell/Main.hs) exercise the component, including exact reopen after installing a shorter snapshot on simulated and Linux filesystems. The private [runtime fixture](../test/runtime/Main.hs) installs a Cell after its CREATE is WAL-durable and reports read durability only after both Cell and catalog synchronization; ordinary live Cell requests are not yet implemented. In [startup testDataAlone](../test/startup/Main.hs), a deliberately missing or corrupt state file is restored on reopen from a durable DATA record. This test manipulates the file; it is not an injected-crash test.

From the repository root, run the focused suite with:

```sh
cd haskell
cabal test cell-tests --test-show-details=direct
```
