------------------------------ MODULE JournalFencing ------------------------------
\* Rule: A batch whose commit was acknowledged by Writer A survives single and chained takeovers (A -> B -> C)
\* including predecessor deletion, and a fenced Writer A never acknowledges another batch. An unacknowledged or torn
\* write remains ambiguous without corrupting recovery.
\* Source: test/experiments/journal-fencing.ts (openJournal, verifyFence, commitRecords)
\* Tests: test/journal-restart-fencing.test.ts
\* Mapping: The package does not export test/experiments/journal-fencing.ts. AWrite and ASync model commitRecords
\* writing and fdatasyncing batch 2 onto generation G (g1). APreSyncCheck models the pre-fix pre-sync-check fault.
\* AVerifyAfterSync models verifyFence running after fdatasync and before acknowledging batch 2; under nextOnlyCheck it
\* checks only g2Exists, while under strict fencing it checks ~g1Exists \/ g2Exists \/ g3Exists. ACrash models SIGKILL
\* before acknowledgement. BFence/BRead/BPublish model Writer B creating g2 with O_CREAT|O_EXCL + fsync(dir), reading
\* g1, publishing g2, and unlinking g1. BReadBeforeFence models the pre-fix read-before-fence fault.
\* CFence/CRead/CPublish model Writer C creating g3, reading g2, publishing g3, and unlinking g2.
\* Not modeled: Simultaneous opener races beyond O_CREAT|O_EXCL exclusion, random initial generation (harness starts at
\* generation 1), SessionLease/client integration, segment compaction, SegmentOwner PID/uptime liveness heuristics,
\* non-local filesystems (NFS), Windows directory/unlink semantics, macOS F_FULLFSYNC, and OS reboot or power loss.
EXTENDS Integers
CONSTANT Fault
VARIABLES g1Exists, g2Exists, g3Exists, diskG1, diskG1Torn, aState, aAcked, bState, bSnapshot, cState, cSnapshot
vars == <<g1Exists, g2Exists, g3Exists, diskG1, diskG1Torn, aState, aAcked, bState, bSnapshot, cState, cSnapshot>>

Init ==
  /\ g1Exists = TRUE
  /\ g2Exists = FALSE
  /\ g3Exists = FALSE
  /\ diskG1 = 1
  /\ diskG1Torn = FALSE
  /\ aState = "idle"
  /\ aAcked = 1
  /\ bState = "idle"
  /\ bSnapshot = 0
  /\ cState = "idle"
  /\ cSnapshot = 0

AIsFenced ==
  IF Fault = "nextOnlyCheck"
  THEN g2Exists
  ELSE (~g1Exists) \/ g2Exists \/ g3Exists

\* Pre-fix fault: Writer A checks for fencing before writing and syncing g1, then acknowledges without re-checking.
APreSyncCheck ==
  /\ Fault = "preSyncCheck"
  /\ aState = "idle"
  /\ ~AIsFenced
  /\ aState' = "checkedPre"
  /\ UNCHANGED <<g1Exists, g2Exists, g3Exists, diskG1, diskG1Torn, aAcked, bState, bSnapshot, cState, cSnapshot>>

AWrite ==
  /\ ((Fault = "preSyncCheck" /\ aState = "checkedPre") \/ (Fault # "preSyncCheck" /\ aState = "idle"))
  /\ aState' = "writing"
  /\ diskG1Torn' = TRUE
  /\ UNCHANGED <<g1Exists, g2Exists, g3Exists, diskG1, aAcked, bState, bSnapshot, cState, cSnapshot>>

ASync ==
  /\ aState = "writing"
  /\ diskG1' = 2
  /\ diskG1Torn' = FALSE
  /\ aState' = IF Fault = "preSyncCheck" THEN "acked" ELSE "synced"
  /\ aAcked' = IF Fault = "preSyncCheck" THEN 2 ELSE aAcked
  /\ UNCHANGED <<g1Exists, g2Exists, g3Exists, bState, bSnapshot, cState, cSnapshot>>

AVerifyAfterSync ==
  /\ Fault # "preSyncCheck"
  /\ aState = "synced"
  /\ IF ~AIsFenced
     THEN /\ aState' = "acked"
          /\ aAcked' = 2
     ELSE /\ aState' = "fenced"
          /\ aAcked' = aAcked
  /\ UNCHANGED <<g1Exists, g2Exists, g3Exists, diskG1, diskG1Torn, bState, bSnapshot, cState, cSnapshot>>

\* SIGKILL before commit acknowledgement leaves batch 2 unconfirmed (dropped if torn, or present on g1 if written).
ACrash ==
  /\ aState \in {"checkedPre", "writing", "synced"}
  /\ aState' = "crashed"
  /\ UNCHANGED <<g1Exists, g2Exists, g3Exists, diskG1, diskG1Torn, aAcked, bState, bSnapshot, cState, cSnapshot>>

\* Corrected takeover B: creates empty g2 (O_CREAT|O_EXCL + fsync dir) BEFORE reading g1, then publishes g2 and unlinks g1.
BFence ==
  /\ Fault # "readBeforeFence"
  /\ bState = "idle"
  /\ ~g2Exists
  /\ g2Exists' = TRUE
  /\ bState' = "fenced"
  /\ UNCHANGED <<g1Exists, g3Exists, diskG1, diskG1Torn, aState, aAcked, bSnapshot, cState, cSnapshot>>

BRead ==
  /\ Fault # "readBeforeFence"
  /\ bState = "fenced"
  /\ bSnapshot' = diskG1
  /\ bState' = "read"
  /\ UNCHANGED <<g1Exists, g2Exists, g3Exists, diskG1, diskG1Torn, aState, aAcked, cState, cSnapshot>>

\* Pre-fix fault: Writer B reads g1 BEFORE creating g2.
BReadBeforeFence ==
  /\ Fault = "readBeforeFence"
  /\ bState = "idle"
  /\ bSnapshot' = diskG1
  /\ bState' = "read"
  /\ UNCHANGED <<g1Exists, g2Exists, g3Exists, diskG1, diskG1Torn, aState, aAcked, cState, cSnapshot>>

BPublish ==
  /\ bState = "read"
  /\ g2Exists' = TRUE
  /\ g1Exists' = FALSE
  /\ bState' = "published"
  /\ UNCHANGED <<g3Exists, diskG1, diskG1Torn, aState, aAcked, bSnapshot, cState, cSnapshot>>

\* Second takeover C: creates g3, reads g2, publishes g3, and unlinks g2 (Writer A's immediate successor).
CFence ==
  /\ bState = "published"
  /\ cState = "idle"
  /\ ~g3Exists
  /\ g3Exists' = TRUE
  /\ cState' = "fenced"
  /\ UNCHANGED <<g1Exists, g2Exists, diskG1, diskG1Torn, aState, aAcked, bState, bSnapshot, cSnapshot>>

CRead ==
  /\ cState = "fenced"
  /\ cSnapshot' = bSnapshot
  /\ cState' = "read"
  /\ UNCHANGED <<g1Exists, g2Exists, g3Exists, diskG1, diskG1Torn, aState, aAcked, bState, bSnapshot>>

CPublish ==
  /\ cState = "read"
  /\ g2Exists' = FALSE
  /\ cState' = "published"
  /\ UNCHANGED <<g1Exists, g3Exists, diskG1, diskG1Torn, aState, aAcked, bState, bSnapshot, cSnapshot>>

Next ==
  \/ APreSyncCheck
  \/ AWrite
  \/ ASync
  \/ AVerifyAfterSync
  \/ ACrash
  \/ BFence
  \/ BRead
  \/ BReadBeforeFence
  \/ BPublish
  \/ CFence
  \/ CRead
  \/ CPublish

Spec == Init /\ [][Next]_vars

AcknowledgedSurvivesTakeover ==
  /\ (bState = "published") => (bSnapshot >= aAcked)
  /\ (cState = "published") => (cSnapshot >= aAcked)
FencedNeverAcknowledges == (aState = "fenced") => (aAcked = 1)
RecoveryNeverRegresses ==
  /\ (bState \in {"read", "published"}) => (bSnapshot \in {1, 2} /\ bSnapshot >= 1)
  /\ (cState \in {"read", "published"}) => (cSnapshot \in {1, 2} /\ cSnapshot >= 1)
===================================================================================
