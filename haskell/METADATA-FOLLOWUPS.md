# Metadata integration follow-ups

These checks require components outside the independently testable metadata
layer. Simulator limitations are tracked separately in [FS-FOLLOWUPS.md](FS-FOLLOWUPS.md).

| Missing component / milestone | Consequence and required verification |
|---|---|
| Database ownership and creation coordinator | Verify contenders preserve the PID, incomplete creation remains, and a lost acknowledgment after bootstrap installation reports already-created. |
| WAL preflight and discovery | Verify unsupported valid WAL headers and unknown replay tags fail before destructive repair; P does not choose the physical discovery start. |
| WAL recovery, empty span | Verify D equals P, high-water state survives, and no duplicate startup entry is written. |
| WAL recovery cleanup | Verify stabilization precedes disposal, rejected successors are excluded highest first, final rejected tail is truncated, and excluded prefix is retired oldest first. |
| WAL queue reclamation | Verify release follows R independently of metadata persistence. |
| Cleanup consumers | Verify initial and later checks reach both consumers without missed wakeups. |
| SU recovery and database access gate | Verify no partial startup reclamation, wait for every affected SU, and block access through forced persistence. |
| Database recovery coordinator | Verify repeated application across crashes before and after metadata persistence. |
| WAL retirement | Verify H = P = Q blocks normal retirement; Q advancing past H permits recheck, subject to all other prerequisites. |
| Catalog cleanup | Verify durable tombstones at or below P become eligible subject to exclusive access, durable removal and slot-reuse gates. |
| Database supervision | Verify persistence failure stops access, signals failure to waiters and joins workers before ownership release. |

Publication may set a coalescing pending flag; consumers clear it before
checking eligibility. Other prerequisite changes independently trigger checks.
A full notification queue must never block publication.
