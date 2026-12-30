# convent-db Future Work

## Last update

`2026-12-01T19:19:11+01:00`

## Purpose

This document records design areas intentionally deferred from the current canonical `convent-db` specifications. Items in this document are not current system guarantees and do not modify the behavior specified by the core or storage specifications.

## Per-Storage-Unit Startup Recovery

The current core specification deliberately uses a global startup recovery barrier: the complete startup recovery span is recovery-applied, the recovered database state reaches read durability for every affected storage unit, and the complete span is WAL-reclaimed before database access operations are unblocked.

Future work should revisit whether startup recovery can instead progress and complete independently per storage unit, allowing database access to storage units whose required recovery has completed while other storage units are still recovering.

A possible model to investigate is a per-storage-unit recovery floor, ceiling, and span. A storage unit could then finish recovery while an earlier WAL entry for another unit still prevents the database-wide reclamation frontier from advancing. A future design must specify when such a unit can accept access.

Any future design must preserve WSID-ordered WAL dispatch and the storage-unit lifecycle ordering guarantees.

## External Requests and Operation Results

The interaction between external requests and the database mutation protocol is intentionally deferred from the current core specification.

Future work should define how external requests initiate changes and how admission rejection, successful WAL submission, later lifecycle failures, and database-level exceptional states are represented to the requester.

The design should also address changes that produce storage-specific operation results during processing, such as an allocated offset. It should define where such results are established, how they are carried or retained, and when they may be returned to the requester.

Response timing relative to WAL durability, read availability, and any desired read-after-write guarantees should be specified as part of this work rather than assumed by the core mutation protocol.
## Post-Durability WAL Corruption

The current core specification defines ordinary startup recovery by recovering the most recent valid persisted WAL reclamation frontier and reconstructing the WAL durability frontier from individually validated WAL entries following that frontier. WAL state after the most recent valid entry may be treated by ordinary crash recovery as an incomplete durability tail.

Future work must define a separate corruption protocol for WAL state that had previously reached WAL durability and subsequently becomes corrupt. This case is materially different from an incomplete durability tail, especially when a storage-unit change may already have been partially persisted and its WAL entry is required to repair that state during recovery.

The future design should address how post-durability WAL corruption is detected or distinguished from incomplete durability establishment, what recovery or degraded-operation behavior follows, and whether redundancy or another source of recovery information is required.

Post-durability WAL corruption recovery is not a guarantee of the current core specification.


